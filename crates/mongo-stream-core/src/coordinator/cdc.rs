use std::path::{Path, PathBuf};

use crate::oplog::{CdcApplier, CdcEvent, CdcOpType, CdcStreamer, RECEIPT_COLLECTION};
use crate::state::Journal;
use anyhow::{Context, Result, bail, ensure};
use futures::StreamExt;
use mongodb::{Client, bson::Timestamp};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};
use wal_rs::sentinel::ShutdownSignals;

#[derive(Serialize, Deserialize)]
enum Record {
    Start {
        identity: String,
        timestamp: Timestamp,
    },
    Event(Box<CdcEvent>),
    Applied {
        sequence: u64,
    },
}

pub struct Config {
    pub db: String,
    pub collection: String,
    pub state_dir: PathBuf,
    pub identity: String,
    pub snapshot_time: Option<Timestamp>,
    pub max_events: Option<u64>,
}

struct Recovered {
    start: Option<Timestamp>,
    token: Option<mongodb::change_stream::event::ResumeToken>,
    pending: Option<(u64, Box<CdcEvent>)>,
}

fn recover(path: &Path, identity: &str) -> Result<(Journal<Record>, Recovered)> {
    let journal = Journal::open(path)?;
    let mut state = Recovered {
        start: None,
        token: None,
        pending: None,
    };
    for entry in journal.replay() {
        let (sequence, record) = entry?;
        match record {
            Record::Start {
                identity: saved,
                timestamp,
            } => {
                ensure!(
                    sequence == 0 && state.start.is_none(),
                    "unexpected CDC journal header"
                );
                ensure!(
                    saved == identity,
                    "CDC journal belongs to a different source, destination, or namespace"
                );
                state.start = Some(timestamp);
            }
            Record::Event(event) => {
                ensure!(
                    state.start.is_some() && state.pending.is_none(),
                    "unexpected CDC capture record"
                );
                state.token = Some(
                    event
                        .resume_token
                        .clone()
                        .context("missing captured resume token")?,
                );
                state.pending = Some((sequence, event));
            }
            Record::Applied { sequence } => {
                ensure!(
                    state
                        .pending
                        .take()
                        .is_some_and(|(pending, _)| pending == sequence),
                    "CDC apply checkpoint does not match its captured event"
                );
            }
        }
    }
    Ok((journal, state))
}

async fn append(mut journal: Journal<Record>, record: Record) -> Result<(Journal<Record>, u64)> {
    tokio::task::spawn_blocking(move || {
        let sequence = journal.append(&record)?;
        Ok((journal, sequence))
    })
    .await?
}

async fn acknowledge(
    journal: Journal<Record>,
    target: Option<&CdcApplier>,
    config: &Config,
    sequence: u64,
    event: &CdcEvent,
) -> Result<Journal<Record>> {
    if let Some(target) = target {
        ensure!(
            matches!(
                event.op_type,
                CdcOpType::Insert | CdcOpType::Replace | CdcOpType::Update | CdcOpType::Delete
            ),
            "unsupported change-stream operation {:?}",
            event.op_type
        );
        ensure!(
            event.db == config.db && event.collection == config.collection,
            "source event changed namespace"
        );
        target.apply_with_receipt(&config.identity, event).await?;
    }
    let (journal, _) = append(journal, Record::Applied { sequence }).await?;
    info!(sequence, operation = ?event.op_type, "CDC checkpoint persisted");
    Ok(journal)
}

pub async fn run(source: Client, target: Option<Client>, config: Config) -> Result<u64> {
    ensure!(
        config.collection != RECEIPT_COLLECTION,
        "collection name is reserved for CDC receipts"
    );
    if config.max_events == Some(0) {
        return Ok(0);
    }
    let path = config.state_dir.clone();
    let identity = config.identity.clone();
    let shutdown = match ShutdownSignals::install() {
        Ok(signals) => Some(signals),
        Err(error) => {
            warn!(error = %error, "could not install Sentinel shutdown signal handler");
            None
        }
    };
    let (mut journal, mut recovered) = tokio::task::spawn_blocking(move || {
        let (mut journal, recovered) = recover(&path, &identity)?;
        if let Some(signals) = shutdown {
            journal.watch_shutdown(signals);
        }
        Ok::<_, anyhow::Error>((journal, recovered))
    })
    .await??;
    let start = if let Some(start) = recovered.start {
        ensure!(
            config
                .snapshot_time
                .is_none_or(|expected| expected == start),
            "CDC journal snapshot anchor differs"
        );
        start
    } else {
        let start = match config.snapshot_time {
            Some(start) => start,
            None => {
                let response = source
                    .database("admin")
                    .run_command(mongodb::bson::doc! { "hello": 1 })
                    .await?;
                response
                    .get_timestamp("operationTime")
                    .or_else(|_| {
                        response
                            .get_document("$clusterTime")?
                            .get_timestamp("clusterTime")
                    })
                    .context("change streams require a replica set or sharded source")?
            }
        };
        (journal, _) = append(
            journal,
            Record::Start {
                identity: config.identity.clone(),
                timestamp: start,
            },
        )
        .await?;
        start
    };

    let target = target.map(CdcApplier::new);
    let mut count = 0;
    if let Some((sequence, event)) = recovered.pending.take() {
        journal = acknowledge(journal, target.as_ref(), &config, sequence, &event).await?;
        count += 1;
    }
    if config.max_events == Some(count) {
        return Ok(count);
    }

    let streamer = CdcStreamer::new(source, config.db.clone(), Some(config.collection.clone()));
    let mut stream = streamer.open_journal_stream(start, recovered.token).await?;
    info!(db = %config.db, collection = %config.collection, "CDC streaming active");
    while let Some(event) = stream.next().await {
        if let Some(signal) = shutdown.and_then(|signals| signals.received()) {
            info!(signal = ?signal, "Shutdown requested; stopping CDC intake cleanly");
            return Ok(count);
        }
        let event = event?;
        let _ = event
            .resume_token
            .as_ref()
            .context("source event has no resume token")?;
        // startAtOperationTime is inclusive. The job starts after its saved boundary.
        if (event.cluster_time.time, event.cluster_time.increment) <= (start.time, start.increment)
        {
            continue;
        }
        let event = Box::new(event);
        let sequence;
        (journal, sequence) = append(journal, Record::Event(event.clone())).await?;
        journal = acknowledge(journal, target.as_ref(), &config, sequence, &event).await?;
        count += 1;
        if config.max_events == Some(count) {
            return Ok(count);
        }
    }
    bail!("source change stream closed")
}
