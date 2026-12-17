//! mongo-stream CLI: High-Performance Verifiable CDC, WiredTiger Slicing & Checkpoint Resumption.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use mongo_stream_core::{
    CdcConfig, CheckpointManager, ChunkStatus, Coordinator, CoordinatorConfig, MigrationVerifier,
    SnapshotAnchor, plan_chunks, read_checkpoint, run_cdc, transfer_backup,
};
use mongodb::Client;
use mongodb::options::ClientOptions;
use std::path::{Path, PathBuf};
use tracing::{Level, error, info};
use tracing_subscriber::FmtSubscriber;

#[cfg(feature = "relay-chaos")]
mod relay_chaos;
mod restore;

#[derive(Parser, Debug)]
#[command(name = "mongo-stream")]
#[command(
    about = "Verifiable Change Data Capture, WiredTiger Slicing & Checkpoint Resumption for TB/PB MongoDB clusters"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Verbose logging level (trace, debug, info, warn, error)
    #[arg(short, long, default_value = "info")]
    log_level: String,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Inspect WiredTiger B-tree internals and chunk partition plan without migrating
    Plan {
        /// Source MongoDB connection URI
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
        )]
        source: String,

        /// Database name
        #[arg(short, long, default_value = "test")]
        db: String,

        /// Collection name
        #[arg(short, long, default_value = "benchmark")]
        collection: String,

        /// Target chunk size in megabytes (e.g. 32, 64, 128, 512)
        #[arg(long, default_value = "32")]
        chunk_size_mb: u64,
    },

    /// Run snapshot-consistent parallel migration with WiredTiger chunk slicing and checkpoint resumption
    Migrate {
        /// Source MongoDB connection URI
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
        )]
        source: String,

        /// Target MongoDB connection URI (optional; omit for read-only benchmark)
        #[arg(short, long)]
        target: Option<String>,

        /// Database name
        #[arg(short, long, default_value = "test")]
        db: String,

        /// Collection name
        #[arg(short, long, default_value = "benchmark")]
        collection: String,

        /// Number of concurrent parallel chunk workers
        #[arg(long, default_value = "4")]
        concurrency: usize,

        /// Target chunk size in megabytes
        #[arg(long, default_value = "32")]
        chunk_size_mb: u64,

        /// Batch size per cursor read/write
        #[arg(long, default_value = "1000")]
        batch_size: u32,

        /// Directory to store durable migration journals
        #[arg(long, default_value = ".checkpoints")]
        checkpoint_dir: PathBuf,

        /// Continue live CDC oplog streaming after snapshot migration completes
        #[arg(long)]
        stream_after: bool,
    },

    /// Stream MongoDB changes through a durable local journal.
    #[command(alias = "stream")]
    Cdc {
        /// Source MongoDB connection URI
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
        )]
        source: String,

        /// Target MongoDB connection URI (optional; mutations will be applied to target if supplied)
        #[arg(short, long)]
        target: Option<String>,

        /// Database name
        #[arg(short, long, default_value = "test")]
        db: String,

        /// Collection name
        #[arg(short, long, default_value = "benchmark")]
        collection: String,

        /// Directory for this stream's WAL (defaults to a job-specific directory)
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: Option<PathBuf>,

        /// Maximum events to stream before stopping (optional)
        #[arg(long)]
        max_events: Option<u64>,
    },

    /// Cryptographically verify document counts and BLAKE3 Merkle tree integrity
    Verify {
        /// Source MongoDB connection URI
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
        )]
        source: String,

        /// Target MongoDB connection URI
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27018/?directConnection=true"
        )]
        target: String,

        /// Database name
        #[arg(short, long, default_value = "test")]
        db: String,

        /// Collection name
        #[arg(short, long, default_value = "benchmark")]
        collection: String,

        /// Optional checkpoint WAL directory or legacy JSON file with expected source Merkle root
        #[arg(long)]
        checkpoint_file: Option<PathBuf>,
    },

    /// Transfer a completed physical MongoDB snapshot archive in archive or bounded relay mode.
    /// Use `--output -` in relay mode to stream verified bytes from `RestoreReader` (`io::Read`) to stdout.
    #[command(alias = "backup-transfer")]
    Transfer {
        /// Immutable archive from a consistent storage snapshot or cleanly stopped MongoDB instance
        #[arg(long)]
        source: PathBuf,

        /// Local WAL spool directory for archive bytes and offsets
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,

        /// Destination file (`-` in relay mode streams via `RestoreReader` to stdout).
        #[arg(long)]
        output: PathBuf,
        /// Archive keeps the full transfer journal. Relay bounds both spools.
        #[arg(long, value_enum, default_value = "archive")]
        mode: BackupTransferMode,
        /// State directory for the destination spool in relay mode
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir", required_if_eq("mode", "relay"))]
        destination_state_dir: Option<PathBuf>,
        /// Chunk payload size in bytes for bounded relay mode
        #[arg(long, requires = "destination_state_dir")]
        chunk_bytes: Option<u32>,
        /// Encoded byte limit for the source-side WAL spool
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes", requires = "destination_state_dir")]
        relay_max_bytes: Option<u64>,
        /// Encoded byte limit for the destination spool
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes", requires = "destination_state_dir")]
        destination_max_bytes: Option<u64>,
        /// Minimum free filesystem space to reserve at each spool
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes", requires = "destination_state_dir")]
        minimum_free_bytes: Option<u64>,
    },
    /// Restore a physical MongoDB archive into a new private data directory.
    Restore {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        target_dir: PathBuf,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir")]
        destination_state_dir: PathBuf,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
    },

    /// Inspect existing checkpoint and display resumption state
    Resume {
        /// Checkpoint WAL directory or legacy JSON file
        #[arg(short, long)]
        checkpoint_file: PathBuf,
    },

    /// Seed the embedded deterministic chaotic ledger dataset using parallel batch workers.
    Seed {
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
        )]
        target: String,
        #[arg(short, long, default_value = "test")]
        db: String,
        #[arg(short, long, default_value = "resplix_orders")]
        collection: String,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        #[arg(long, default_value_t = 500)]
        rows: usize,
        #[arg(
            long,
            help = "Target dataset size (e.g. 16MB, 1GiB, 20GB); overrides --rows"
        )]
        size: Option<String>,
        #[arg(long, default_value = "ledger", help = "Shape profile: ledger|wide|skewed")]
        profile: String,
        #[arg(long, default_value_t = 4, help = "Concurrent insert_many worker tasks")]
        workers: usize,
        #[arg(long)]
        reset: bool,
    },

    /// Simulate live insert/update/replace/delete mutations to exercise MongoDB CDC.
    ChaosCdc {
        #[arg(
            short,
            long,
            default_value = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
        )]
        source: String,
        #[arg(short, long, default_value = "test")]
        db: String,
        #[arg(short, long, default_value = "resplix_orders")]
        collection: String,
        #[arg(long, default_value_t = 7)]
        seed: u64,
        #[arg(long, default_value_t = 60)]
        rounds: usize,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum BackupTransferMode {
    Archive,
    Relay,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let level = match cli.log_level.to_lowercase().as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    };

    let subscriber = FmtSubscriber::builder()
        .with_max_level(level)
        .with_target(false)
        .finish();
    let _ = tracing::subscriber::set_global_default(subscriber);

    match cli.command {
        Commands::Plan {
            source,
            db,
            collection,
            chunk_size_mb,
        } => {
            handle_plan(&source, &db, &collection, chunk_size_mb).await?;
        }
        Commands::Migrate {
            source,
            target,
            db,
            collection,
            concurrency,
            chunk_size_mb,
            batch_size,
            checkpoint_dir,
            stream_after,
        } => {
            handle_migrate(
                &source,
                target.as_deref(),
                &db,
                &collection,
                concurrency,
                chunk_size_mb,
                batch_size,
                &checkpoint_dir,
                stream_after,
            )
            .await?;
        }
        Commands::Cdc {
            source,
            target,
            db,
            collection,
            max_events,
            state_dir,
        } => {
            handle_stream(
                &source,
                target.as_deref(),
                &db,
                &collection,
                max_events,
                state_dir,
            )
            .await?;
        }
        Commands::Verify {
            source,
            target,
            db,
            collection,
            checkpoint_file,
        } => {
            handle_verify(
                &source,
                &target,
                &db,
                &collection,
                checkpoint_file.as_deref(),
            )
            .await?;
        }
        Commands::Transfer {
            source,
            state_dir,
            output,
            mode,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => match mode {
            BackupTransferMode::Archive => {
                anyhow::ensure!(
                    destination_state_dir.is_none(),
                    "--dest-spool-dir is available in relay mode"
                );
                tokio::task::spawn_blocking(move || transfer_backup(&source, &state_dir, &output))
                    .await??;
            }
            BackupTransferMode::Relay => {
                let destination =
                    destination_state_dir.context("relay mode requires --dest-spool-dir")?;
                let defaults = resplix_backup_relay::Config::default();
                let config = resplix_backup_relay::Config {
                    chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
                    relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                    destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
                    minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
                };
                let is_stdout = output.as_os_str() == "-";
                let result = tokio::task::spawn_blocking(move || {
                    if is_stdout {
                        stream_to_stdout(&source, &state_dir, &destination, config)
                    } else {
                        let sink = resplix_backup_relay::RestoreFile::open(&output)?;
                        #[cfg(feature = "relay-chaos")]
                        let mut sink = relay_chaos::CrashSink(sink);
                        #[cfg(not(feature = "relay-chaos"))]
                        let mut sink = sink;
                        resplix_backup_relay::relay_backup(
                            &source,
                            &state_dir,
                            &destination,
                            config,
                            &mut sink,
                        )
                    }
                })
                .await??;
                if !is_stdout {
                    info!(bytes = result.bytes, "Relay restore file verified");
                }
            }
        },
        Commands::Restore {
            source,
            target_dir,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let defaults = resplix_backup_relay::Config::default();
            let config = resplix_backup_relay::Config {
                chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
                relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
                minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
            };
            let identity = tokio::task::spawn_blocking(move || {
                restore::restore_archive(
                    &source,
                    &target_dir,
                    &state_dir,
                    &destination_state_dir,
                    config,
                )
            })
            .await??;
            info!(
                bytes = identity.bytes,
                blake3 = %hex::encode(identity.blake3),
                "Verified MongoDB restore files; start mongod with the restored dbPath when ready"
            );
        }
        Commands::Resume { checkpoint_file } => {
            handle_resume_info(&checkpoint_file).await?;
        }
        Commands::Seed {
            target,
            db,
            collection,
            seed,
            rows,
            size,
            profile,
            workers,
            reset,
        } => {
            let profile: mongo_stream_core::seeder::DatasetProfile = profile.parse()?;
            let seed_target = match size {
                Some(ref raw) => mongo_stream_core::seeder::SeedTarget::Bytes(
                    mongo_stream_core::seeder::parse_byte_size(raw)?,
                ),
                None => mongo_stream_core::seeder::SeedTarget::Rows(rows),
            };
            let client = create_client(&target).await?;
            let stats = mongo_stream_core::seeder::seed_orders_batched(
                &client,
                &db,
                &collection,
                seed,
                seed_target,
                workers,
                reset,
                profile,
            )
            .await?;
            let mb_s = if stats.elapsed_secs > 0.0 {
                (stats.approx_bytes as f64 / 1_000_000.0) / stats.elapsed_secs
            } else {
                0.0
            };
            println!(
                "seeded_docs={} approx_bytes={} elapsed_secs={:.2} throughput_mb_s={:.2}",
                stats.docs_inserted, stats.approx_bytes, stats.elapsed_secs, mb_s
            );
        }
        Commands::ChaosCdc {
            source,
            db,
            collection,
            seed,
            rounds,
        } => {
            let client = create_client(&source).await?;
            let (ins, upd, rep, del) = mongo_stream_core::dataset::run_cdc_mutations(
                &client,
                &db,
                &collection,
                seed,
                rounds,
            )
            .await?;
            println!("cdc_mutations inserts={ins} updates={upd} replaces={rep} deletes={del}");
        }
    }

    Ok(())
}

async fn handle_plan(
    source_uri: &str,
    db: &str,
    collection: &str,
    chunk_size_mb: u64,
) -> Result<()> {
    let client = create_client(source_uri).await?;
    let plan = plan_chunks(&client, db, collection, chunk_size_mb).await?;

    println!("\n=== WiredTiger Slicing & Partition Plan ===");
    println!("Database:           {}", plan.db);
    println!("Collection:         {}", plan.collection);
    println!("Total Documents:    {}", plan.total_docs);
    println!(
        "Total Data Size:    {} MB",
        plan.total_size_bytes / (1024 * 1024)
    );
    println!(
        "Chunk Size Target:  {} MB",
        plan.chunk_size_bytes / (1024 * 1024)
    );
    println!("Generated Chunks:   {}", plan.chunks.len());

    if let Some(wt) = &plan.wt_stats {
        println!("\n--- WiredTiger Storage Engine Metrics ---");
        println!("B-tree Depth:       {:?}", wt.btree_depth);
        println!("Leaf Pages:         {:?}", wt.leaf_pages);
        println!("Internal Pages:     {:?}", wt.internal_pages);
        println!("Max Page Size:      {:?} bytes", wt.max_page_size_bytes);
        println!("Bytes Allocated:    {:?} bytes", wt.file_bytes_allocated);
    }

    println!("\n--- Chunk Partitions ---");
    for (i, c) in plan.chunks.iter().enumerate() {
        let lower = c
            .lower_bound
            .as_ref()
            .map(|b| b.to_string())
            .unwrap_or_else(|| "-inf".to_string());
        let upper = c
            .upper_bound
            .as_ref()
            .map(|b| b.to_string())
            .unwrap_or_else(|| "+inf".to_string());
        println!("  [{:>4}] {} => [{} .. {})", i, c.id, lower, upper);
    }
    println!();

    Ok(())
}

async fn handle_migrate(
    source_uri: &str,
    target_uri: Option<&str>,
    db: &str,
    collection: &str,
    concurrency: usize,
    chunk_size_mb: u64,
    batch_size: u32,
    checkpoint_dir: &Path,
    stream_after: bool,
) -> Result<()> {
    anyhow::ensure!(
        concurrency > 0 && batch_size > 0,
        "concurrency and batch size must be positive"
    );
    let identity = job_identity(source_uri, target_uri, db, collection)?;
    let source_client = create_client(source_uri).await?;
    let target_client = if let Some(t_uri) = target_uri {
        Some(create_client(t_uri).await?)
    } else {
        None
    };

    let checkpoint_mgr = match CheckpointManager::open_existing(checkpoint_dir, db, collection)? {
        Some(checkpoint) => checkpoint,
        None => {
            let plan = plan_chunks(&source_client, db, collection, chunk_size_mb).await?;
            let snapshot = SnapshotAnchor::acquire(&source_client)
                .await
                .context("Failed to acquire cluster snapshot anchor")?;
            CheckpointManager::load_or_create(checkpoint_dir, &plan, snapshot)?
        }
    };
    checkpoint_mgr.bind_job(identity.clone()).await?;

    let coordinator = Coordinator::new(
        source_client.clone(),
        target_client.clone(),
        checkpoint_mgr.clone(),
        CoordinatorConfig {
            concurrency,
            batch_size,
            db: db.to_string(),
            collection: collection.to_string(),
        },
    );

    let snapshot = checkpoint_mgr.read_snapshot().await.snapshot;
    let global_merkle_root = coordinator.run_migration(snapshot.clone()).await?;

    info!(
        global_merkle_root = %global_merkle_root,
        "Snapshot migration phase finished successfully"
    );

    drop(coordinator);
    if stream_after {
        info!("Beginning seamless CDC oplog catch-up from snapshot cluster time...");
        let state_dir = checkpoint_mgr
            .path()
            .with_extension(format!("{identity}.cdc"));
        run_cli_cdc(
            source_client,
            target_client,
            CdcConfig {
                db: db.to_owned(),
                collection: collection.to_owned(),
                state_dir,
                identity,
                snapshot_time: Some(snapshot.timestamp),
                max_events: None,
            },
        )
        .await?;
    }

    Ok(())
}

fn job_identity(source: &str, target: Option<&str>, db: &str, collection: &str) -> Result<String> {
    anyhow::ensure!(
        Some(source) != target,
        "source and destination must be separate deployments"
    );
    let job = serde_json::to_vec(&(source, target, db, collection))?;
    Ok(blake3::hash(&job).to_hex().to_string())
}

async fn handle_stream(
    source_uri: &str,
    target_uri: Option<&str>,
    db: &str,
    collection: &str,
    max_events: Option<u64>,
    state_dir: Option<PathBuf>,
) -> Result<()> {
    let identity = job_identity(source_uri, target_uri, db, collection)?;
    let state_dir =
        state_dir.unwrap_or_else(|| Path::new(".checkpoints").join(format!("cdc-{identity}")));
    let source = create_client(source_uri).await?;
    let target = match target_uri {
        Some(uri) => Some(create_client(uri).await?),
        None => None,
    };
    run_cli_cdc(
        source,
        target,
        CdcConfig {
            db: db.to_owned(),
            collection: collection.to_owned(),
            state_dir,
            identity,
            snapshot_time: None,
            max_events,
        },
    )
    .await?;
    Ok(())
}

async fn run_cli_cdc(source: Client, target: Option<Client>, config: CdcConfig) -> Result<()> {
    let result = run_cdc(source.clone(), target.clone(), config).await;
    // The stream and session handles have dropped. Drain their asynchronous
    // cleanup before the CLI runtime starts shutting down.
    source.shutdown().await;
    if let Some(target) = target {
        target.shutdown().await;
    }
    result.map(|_| ())
}

async fn handle_verify(
    source_uri: &str,
    target_uri: &str,
    db: &str,
    collection: &str,
    checkpoint_file: Option<&Path>,
) -> Result<()> {
    let source_client = create_client(source_uri).await?;
    let target_client = create_client(target_uri).await?;

    let mut checkpoint = None;
    if let Some(cp_path) = checkpoint_file {
        if cp_path.exists() {
            let cp = read_checkpoint(cp_path)?;
            checkpoint = Some(cp);
        }
    }

    let verifier = MigrationVerifier::new(
        source_client,
        target_client,
        db.to_string(),
        collection.to_string(),
    );

    let report = verifier.verify(checkpoint.as_ref()).await?;

    println!("\n=== Verification Report ===");
    println!("Database:           {}", report.db);
    println!("Collection:         {}", report.collection);
    println!("Source Document Count: {}", report.source_doc_count);
    println!("Target Document Count: {}", report.target_doc_count);
    println!(
        "Source Merkle Root:    {}",
        report.source_merkle_root.as_deref().unwrap_or("N/A")
    );
    println!("Target Merkle Root:    {}", report.target_merkle_root);
    println!(
        "Verified:              {}",
        if report.is_verified {
            "PASSED"
        } else {
            "FAILED"
        }
    );

    if let Some(err) = report.error_details {
        error!("Integrity error: {}", err);
        std::process::exit(1);
    }

    println!();
    Ok(())
}

async fn handle_resume_info(checkpoint_file: &Path) -> Result<()> {
    if !checkpoint_file.exists() {
        anyhow::bail!("Checkpoint file not found: {}", checkpoint_file.display());
    }

    let cp = read_checkpoint(checkpoint_file)?;

    println!("\n=== Checkpoint Resume Status ===");
    println!("Migration ID:        {}", cp.id);
    println!("Target:              {}.{}", cp.db, cp.collection);
    println!(
        "Snapshot Time:       Timestamp({}, {})",
        cp.snapshot.timestamp.time, cp.snapshot.timestamp.increment
    );
    println!("Status:              {:?}", cp.status);
    println!("Total Docs Moved:    {}", cp.total_docs_processed);
    println!("Total Bytes Moved:   {}", cp.total_bytes_processed);
    println!(
        "Global Merkle Root:  {}",
        cp.global_merkle_root.as_deref().unwrap_or("In Progress")
    );

    let mut completed = 0;
    let mut in_progress = 0;
    let mut pending = 0;

    for chunk in cp.chunks.values() {
        match chunk.status {
            ChunkStatus::Completed { .. } => completed += 1,
            ChunkStatus::InProgress { .. } => in_progress += 1,
            ChunkStatus::Pending => pending += 1,
            ChunkStatus::Failed { .. } => pending += 1,
        }
    }

    println!("\nChunk Distribution:");
    println!("  Completed:   {}", completed);
    println!("  In Progress: {}", in_progress);
    println!("  Pending:     {}", pending);
    println!("  Total:       {}", cp.chunks.len());
    println!();

    Ok(())
}

async fn create_client(uri: &str) -> Result<Client> {
    let opts = ClientOptions::parse(uri)
        .await
        .with_context(|| format!("Failed to parse MongoDB URI: {uri}"))?;
    Client::with_options(opts).context("Failed to construct MongoDB client")
}

fn stream_to_stdout(
    source: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: resplix_backup_relay::Config,
) -> std::result::Result<resplix_backup_relay::BackupIdentity, resplix_backup_relay::RelayError> {
    use std::io::{self, Read, Write};
    resplix_backup_relay::relay_with_reader(
        &resplix_backup_relay::BackupFile(source),
        relay_dir,
        destination_dir,
        config,
        b"stdout-stream",
        |reader| {
            if reader.durable_offset() != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "stdout relay cannot resume from a nonzero checkpoint; pass a file path to --output",
                ));
            }
            reader.confirm_resume()?;
            let mut stdout = io::stdout().lock();
            let mut hasher = blake3::Hasher::new();
            let mut total = 0u64;
            while let Some(chunk) = reader.next_chunk()? {
                let mut buf = vec![0u8; chunk.bytes];
                reader.read_exact(&mut buf)?;
                stdout.write_all(&buf)?;
                stdout.flush()?;
                hasher.update(&buf);
                total += buf.len() as u64;
                reader.acknowledge()?;
            }
            reader.verify(resplix_backup_relay::BackupIdentity {
                bytes: total,
                blake3: *hasher.finalize().as_bytes(),
            })
        },
    )
}
