//! Coordinator distributing shard plans to parallel workers.
//!
//! Manages parallel chunk migration, monitors throughput, handles worker failures,
//! and coordinates snapshot completion with downstream CDC oplog catch-up.

use migrate::{ChunkMigrator, MerkleTree, MigrateError};
use mongodb::Client;
use oplog::{CdcApplier, CdcStreamer};
use shard::CheckpointManager;
use snapshot::SnapshotAnchor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use thiserror::Error;
use tokio::sync::Semaphore;
use tracing::{error, info};

#[derive(Error, Debug)]
pub enum CoordinatorError {
    #[error("Migration error: {0}")]
    Migrate(#[from] MigrateError),
    #[error("Checkpoint error: {0}")]
    Checkpoint(#[from] shard::CheckpointError),
    #[error("Oplog error: {0}")]
    Oplog(#[from] oplog::OplogError),
    #[error("Worker task panicked or failed: {0}")]
    Task(String),
}

/// Execution options for the parallel migration coordinator.
#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub concurrency: usize,
    pub batch_size: u32,
    pub db: String,
    pub collection: String,
}

/// Global coordinator orchestrating chunk workers and CDC catch-up.
pub struct Coordinator {
    source_client: Client,
    target_client: Option<Client>,
    checkpoint_mgr: CheckpointManager,
    config: CoordinatorConfig,
}

impl Coordinator {
    pub fn new(
        source_client: Client,
        target_client: Option<Client>,
        checkpoint_mgr: CheckpointManager,
        config: CoordinatorConfig,
    ) -> Self {
        Self {
            source_client,
            target_client,
            checkpoint_mgr,
            config,
        }
    }

    /// Run full parallel migration across all planned chunks.
    pub async fn run_migration(
        &self,
        snapshot: SnapshotAnchor,
    ) -> Result<String, CoordinatorError> {
        let worklist = self.checkpoint_mgr.get_resumption_worklist().await;
        let total_work_items = worklist.len();

        if total_work_items == 0 {
            info!("All chunks already completed in previous run; nothing to migrate");
            let snap = self.checkpoint_mgr.read_snapshot().await;
            return Ok(snap.global_merkle_root.unwrap_or_default());
        }

        info!(
            concurrency = self.config.concurrency,
            remaining_chunks = total_work_items,
            snapshot = %snapshot,
            "Starting parallel chunk-slicing migration"
        );

        let start_time = Instant::now();
        let total_docs_counter = Arc::new(AtomicU64::new(0));
        let semaphore = Arc::new(Semaphore::new(self.config.concurrency));
        let mut join_handles = Vec::new();

        for (chunk, last_processed_id) in worklist {
            let permit = semaphore.clone().acquire_owned().await.map_err(|e| {
                CoordinatorError::Task(format!("Semaphore acquisition failed: {e}"))
            })?;

            let migrator = ChunkMigrator::new(
                self.source_client.clone(),
                self.target_client.clone(),
                self.checkpoint_mgr.clone(),
                self.config.db.clone(),
                self.config.collection.clone(),
                self.config.batch_size,
            );

            let snap_copy = snapshot.clone();
            let docs_counter = total_docs_counter.clone();

            let handle = tokio::spawn(async move {
                let _permit = permit;
                let res = migrator
                    .migrate_chunk(&chunk, last_processed_id, &snap_copy)
                    .await;
                if let Ok(ref stats) = res {
                    docs_counter.fetch_add(stats.docs_transferred, Ordering::Relaxed);
                }
                res
            });

            join_handles.push(handle);
        }

        for handle in join_handles {
            match handle.await {
                Ok(Ok(_stats)) => {}
                Ok(Err(e)) => {
                    error!(error = %e, "Chunk migration failed");
                    return Err(CoordinatorError::Migrate(e));
                }
                Err(e) => {
                    error!(error = %e, "Worker task panicked");
                    return Err(CoordinatorError::Task(e.to_string()));
                }
            }
        }

        let elapsed = start_time.elapsed().as_secs_f64().max(0.001);
        let docs_this_run = total_docs_counter.load(Ordering::Relaxed);
        let throughput = docs_this_run as f64 / elapsed;

        // Compute global collection Merkle root across ALL chunks in the checkpoint in index order
        let snap = self.checkpoint_mgr.read_snapshot().await;
        let mut all_chunks: Vec<_> = snap.chunks.values().collect();
        all_chunks.sort_by_key(|c| c.chunk.index);

        let mut all_chunk_roots = Vec::new();
        for c in &all_chunks {
            if let shard::ChunkStatus::Completed { merkle_root } = &c.status {
                all_chunk_roots.push(merkle_root.clone());
            }
        }

        let global_root = MerkleTree::compute_global_root(&all_chunk_roots);
        self.checkpoint_mgr
            .set_global_merkle_root(global_root.clone())
            .await?;

        info!(
            total_docs = snap.total_docs_processed,
            elapsed_secs = elapsed,
            docs_per_sec = format!("{:.1}", throughput),
            global_merkle_root = %global_root,
            "All chunks completed successfully with cryptographic Merkle proof"
        );

        Ok(global_root)
    }

    /// Run continuous CDC replication starting from the snapshot timestamp.
    /// Used for Point-In-Time Recovery (PITR) and live streaming.
    pub async fn run_cdc_stream(
        &self,
        start_cluster_time: Option<mongodb::bson::Timestamp>,
        max_events: Option<u64>,
    ) -> Result<u64, CoordinatorError> {
        let streamer = CdcStreamer::new(
            self.source_client.clone(),
            self.config.db.clone(),
            Some(self.config.collection.clone()),
        );

        let target_applier = self.target_client.as_ref().map(|c| CdcApplier::new(c.clone()));
        let mut change_stream = streamer.open_change_stream(start_cluster_time, None).await?;

        info!(
            db = %self.config.db,
            collection = %self.config.collection,
            "CDC streaming active; listening for live database mutations"
        );

        use futures::StreamExt;
        let mut event_count: u64 = 0;

        while let Some(event_res) = change_stream.next().await {
            let event = event_res?;
            event_count += 1;

            if let Some(applier) = &target_applier {
                applier.apply(&event).await?;
            }

            info!(
                op = ?event.op_type,
                ts = %format!("Timestamp({}, {})", event.cluster_time.time, event.cluster_time.increment),
                "Applied CDC mutation"
            );

            if let Some(max) = max_events {
                if event_count >= max {
                    info!(events = event_count, "Reached maximum event count; stopping stream");
                    break;
                }
            }
        }

        Ok(event_count)
    }
}
