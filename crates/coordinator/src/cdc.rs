use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use futures::StreamExt;
use mongo_stream_state::Journal;
use mongodb::{Client, bson::Timestamp};
use oplog::{CdcApplier, CdcEvent, CdcOpType, CdcStreamer, RECEIPT_COLLECTION};
use serde::{Deserialize, Serialize};
use tracing::info;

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
    identity: &str,
    sequence: u64,
    event: &CdcEvent,
) -> Result<Journal<Record>> {
    if let Some(target) = target {
        target.apply_with_receipt(identity, event).await?;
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
    let (mut journal, mut recovered) =
        tokio::task::spawn_blocking(move || recover(&path, &identity)).await??;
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
        journal = acknowledge(journal, target.as_ref(), &config.identity, sequence, &event).await?;
        count += 1;
    }
    if config.max_events == Some(count) {
        return Ok(count);
    }

    let streamer = CdcStreamer::new(source, config.db.clone(), Some(config.collection.clone()));
    let mut stream = streamer.open_journal_stream(start, recovered.token).await?;
    info!(db = %config.db, collection = %config.collection, "CDC streaming active");
    while let Some(event) = stream.next().await {
        let event = event?;
        let _ = event
            .resume_token
            .as_ref()
            .context("source event has no resume token")?;
        // The snapshot already contains all writes through its inclusive timestamp.
        if config.snapshot_time.is_some_and(|time| {
            (event.cluster_time.time, event.cluster_time.increment) <= (time.time, time.increment)
        }) {
            continue;
        }
        if target.is_some() {
            ensure!(
                event.db == config.db && event.collection == config.collection,
                "source event changed namespace"
            );
            ensure!(
                matches!(
                    event.op_type,
                    CdcOpType::Insert | CdcOpType::Replace | CdcOpType::Update | CdcOpType::Delete
                ),
                "unsupported change-stream operation {:?}",
                event.op_type
            );
        }
        let event = Box::new(event);
        let sequence;
        (journal, sequence) = append(journal, Record::Event(event.clone())).await?;
        journal = acknowledge(journal, target.as_ref(), &config.identity, sequence, &event).await?;
        count += 1;
        if config.max_events == Some(count) {
            return Ok(count);
        }
    }
    bail!("source change stream closed")
}
