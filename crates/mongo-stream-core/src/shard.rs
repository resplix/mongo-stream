//! Shard planner and atomic checkpoint manager.
//!
//! Provides crash-consistent persistence for TB/PB migrations and CDC streams.
//! Checkpoint records are committed to a durable BSON journal.
//! Completed chunks are skipped and interrupted chunks restart to rebuild their Merkle roots.

use crate::chunk::{ChunkPlan, ChunkRange};
use crate::snapshot::SnapshotAnchor;
use crate::state::Journal;
use mongodb::bson::Bson;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Error, Debug)]
pub enum CheckpointError {
    #[error("IO error during checkpoint operation: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Checkpoint journal: {0}")]
    Journal(#[from] anyhow::Error),
    #[error("Chunk not found: {0}")]
    ChunkNotFound(String),
    #[error("Checkpoint corrupted: {0}")]
    Corrupted(String),
}

/// Status of an individual chunk during migration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "details")]
pub enum ChunkStatus {
    Pending,
    InProgress { last_processed_id: Option<Bson> },
    Completed { merkle_root: String },
    Failed { error: String },
}

/// State of an individual chunk within the checkpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkCheckpoint {
    pub chunk: ChunkRange,
    pub status: ChunkStatus,
    pub docs_processed: u64,
    pub bytes_processed: u64,
    pub updated_at: u64,
}

/// Overall migration lifecycle status.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum MigrationStatus {
    Planning,
    InProgress,
    Completed,
    Failed,
}

/// Persistent checkpoint manifest for a migration run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationCheckpoint {
    pub id: String,
    pub db: String,
    pub collection: String,
    pub snapshot: SnapshotAnchor,
    pub created_at: u64,
    pub updated_at: u64,
    pub status: MigrationStatus,
    pub chunks: HashMap<String, ChunkCheckpoint>,
    pub total_docs_processed: u64,
    pub total_bytes_processed: u64,
    pub global_merkle_root: Option<String>,
    #[serde(default)]
    job_identity: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
enum Record {
    Initial(MigrationCheckpoint),
    Chunk(ChunkCheckpoint),
    Root(String),
    Bind(String),
    ResetPending,
}

fn apply(state: &mut MigrationCheckpoint, record: Record) {
    match record {
        Record::Initial(checkpoint) => *state = checkpoint,
        Record::Chunk(chunk) => {
            if let Some(old) = state.chunks.insert(chunk.chunk.id.clone(), chunk.clone()) {
                state.total_docs_processed -= old.docs_processed;
                state.total_bytes_processed -= old.bytes_processed;
            }
            state.total_docs_processed += chunk.docs_processed;
            state.total_bytes_processed += chunk.bytes_processed;
            state.updated_at = chunk.updated_at;
            if state
                .chunks
                .values()
                .all(|c| matches!(c.status, ChunkStatus::Completed { .. }))
            {
                state.status = MigrationStatus::Completed;
            }
        }
        Record::Root(root) => state.global_merkle_root = Some(root),
        Record::Bind(identity) => state.job_identity = Some(identity),
        Record::ResetPending => {
            for chunk in state.chunks.values_mut() {
                if !matches!(chunk.status, ChunkStatus::Completed { .. }) {
                    chunk.status = ChunkStatus::Pending;
                    chunk.docs_processed = 0;
                    chunk.bytes_processed = 0;
                }
            }
            state.total_docs_processed = state
                .chunks
                .values()
                .map(|chunk| chunk.docs_processed)
                .sum();
            state.total_bytes_processed = state
                .chunks
                .values()
                .map(|chunk| chunk.bytes_processed)
                .sum();
        }
    }
}

fn read_records(journal: &Journal<Record>) -> Result<Option<MigrationCheckpoint>, CheckpointError> {
    let mut records = journal.replay();
    let Some((_, first)) = records.next().transpose()? else {
        return Ok(None);
    };
    let Record::Initial(mut state) = first else {
        return Err(CheckpointError::Corrupted(
            "missing migration checkpoint header".into(),
        ));
    };
    for record in records {
        let (_, record) = record?;
        if matches!(record, Record::Initial(_)) {
            return Err(CheckpointError::Corrupted(
                "duplicate migration checkpoint header".into(),
            ));
        }
        apply(&mut state, record);
    }
    Ok(Some(state))
}

/// Reads the durable checkpoint, with read compatibility for legacy JSON.
pub fn read_checkpoint(path: &Path) -> Result<MigrationCheckpoint, CheckpointError> {
    if path.is_file() {
        return Ok(serde_json::from_slice(&fs::read(path)?)?);
    }
    wal_rs::Manifest::open(path.join("MANIFEST")).map_err(anyhow::Error::from)?;
    let journal = Journal::open(path)?;
    read_records(&journal)?
        .ok_or_else(|| CheckpointError::Corrupted("empty checkpoint journal".into()))
}

#[derive(Clone)]
pub struct CheckpointManager {
    path: PathBuf,
    inner: Arc<Mutex<(MigrationCheckpoint, Journal<Record>)>>,
}

impl CheckpointManager {
    pub fn load_or_create(
        checkpoint_dir: &Path,
        plan: &ChunkPlan,
        snapshot: SnapshotAnchor,
    ) -> Result<Self, CheckpointError> {
        Self::load(
            checkpoint_dir,
            &plan.db,
            &plan.collection,
            Some((plan, snapshot)),
        )?
        .ok_or_else(|| CheckpointError::Corrupted("could not initialize checkpoint".into()))
    }

    pub fn open_existing(
        checkpoint_dir: &Path,
        db: &str,
        collection: &str,
    ) -> Result<Option<Self>, CheckpointError> {
        Self::load(checkpoint_dir, db, collection, None)
    }

    fn load(
        checkpoint_dir: &Path,
        db: &str,
        collection: &str,
        initial: Option<(&ChunkPlan, SnapshotAnchor)>,
    ) -> Result<Option<Self>, CheckpointError> {
        let name = format!("{db}_{collection}_checkpoint");
        if name.contains(['/', '\\']) {
            return Err(CheckpointError::Corrupted(
                "namespace cannot be used as a checkpoint filename".into(),
            ));
        }
        let legacy = checkpoint_dir.join(format!("{name}.json"));
        let path = checkpoint_dir.join(format!("{name}.wal"));
        if initial.is_none() && !path.exists() && !legacy.exists() {
            return Ok(None);
        }
        let mut journal = Journal::open(&path)?;
        let validate = |checkpoint: &MigrationCheckpoint| {
            if checkpoint.db != db || checkpoint.collection != collection {
                return Err(CheckpointError::Corrupted(
                    "checkpoint namespace differs".into(),
                ));
            }
            Ok(())
        };
        let mut checkpoint = match read_records(&journal)? {
            Some(state) => state,
            None => {
                let legacy_state: Option<MigrationCheckpoint> = if legacy.is_file() {
                    let state = serde_json::from_slice(&fs::read(&legacy)?)?;
                    validate(&state)?;
                    Some(state)
                } else {
                    None
                };
                let state = match (legacy_state, initial) {
                    // Old standalone stream runs wrote a zero-chunk JSON checkpoint.
                    (Some(state), _) if !state.chunks.is_empty() => state,
                    (_, Some((plan, snapshot))) => {
                        let now = now_secs();
                        MigrationCheckpoint {
                            id: format!("mig_{db}_{now}"),
                            db: db.to_owned(),
                            collection: collection.to_owned(),
                            snapshot,
                            created_at: now,
                            updated_at: now,
                            status: MigrationStatus::InProgress,
                            chunks: plan
                                .chunks
                                .iter()
                                .map(|chunk| {
                                    (
                                        chunk.id.clone(),
                                        ChunkCheckpoint {
                                            chunk: chunk.clone(),
                                            status: ChunkStatus::Pending,
                                            docs_processed: 0,
                                            bytes_processed: 0,
                                            updated_at: now,
                                        },
                                    )
                                })
                                .collect(),
                            total_docs_processed: 0,
                            total_bytes_processed: 0,
                            global_merkle_root: None,
                            job_identity: None,
                        }
                    }
                    _ => return Ok(None),
                };
                journal.append(&Record::Initial(state.clone()))?;
                state
            }
        };
        validate(&checkpoint)?;
        if checkpoint.chunks.values().any(|chunk| {
            !matches!(
                chunk.status,
                ChunkStatus::Pending | ChunkStatus::Completed { .. }
            )
        }) {
            journal.append(&Record::ResetPending)?;
            apply(&mut checkpoint, Record::ResetPending);
        }
        Ok(Some(Self {
            path,
            inner: Arc::new(Mutex::new((checkpoint, journal))),
        }))
    }

    pub async fn bind_job(&self, identity: String) -> Result<(), CheckpointError> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.blocking_lock();
            if let Some(saved) = &guard.0.job_identity {
                if *saved != identity {
                    return Err(CheckpointError::Corrupted(
                        "migration journal belongs to a different source or destination".into(),
                    ));
                }
                return Ok(());
            }
            let record = Record::Bind(identity);
            guard.1.append(&record)?;
            apply(&mut guard.0, record);
            Ok(())
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn read_snapshot(&self) -> MigrationCheckpoint {
        self.inner.lock().await.0.clone()
    }

    pub(crate) async fn get_resumption_worklist(&self) -> Vec<(ChunkRange, Option<Bson>)> {
        let guard = self.inner.lock().await;
        let mut work: Vec<_> = guard
            .0
            .chunks
            .values()
            .filter(|chunk| !matches!(chunk.status, ChunkStatus::Completed { .. }))
            .map(|chunk| (chunk.chunk.clone(), None))
            .collect();
        work.sort_by_key(|(chunk, _)| chunk.index);
        work
    }

    async fn update(
        &self,
        create: impl FnOnce(&MigrationCheckpoint) -> Result<Record, CheckpointError> + Send + 'static,
    ) -> Result<(), CheckpointError> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.blocking_lock();
            let record = create(&guard.0)?;
            guard.1.append(&record)?;
            apply(&mut guard.0, record);
            Ok(())
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    async fn update_chunk(
        &self,
        id: &str,
        update: impl FnOnce(&mut ChunkCheckpoint) + Send + 'static,
    ) -> Result<(), CheckpointError> {
        let id = id.to_owned();
        self.update(move |state| {
            let mut chunk = state
                .chunks
                .get(&id)
                .cloned()
                .ok_or(CheckpointError::ChunkNotFound(id))?;
            update(&mut chunk);
            chunk.updated_at = now_secs();
            Ok(Record::Chunk(chunk))
        })
        .await
    }

    pub(crate) async fn update_chunk_progress(
        &self,
        id: &str,
        last_id: Option<Bson>,
        docs: u64,
        bytes: u64,
    ) -> Result<(), CheckpointError> {
        self.update_chunk(id, move |chunk| {
            chunk.status = ChunkStatus::InProgress {
                last_processed_id: last_id,
            };
            chunk.docs_processed += docs;
            chunk.bytes_processed += bytes;
        })
        .await
    }

    pub(crate) async fn mark_chunk_completed(
        &self,
        id: &str,
        merkle_root: String,
    ) -> Result<(), CheckpointError> {
        self.update_chunk(id, move |chunk| {
            chunk.status = ChunkStatus::Completed { merkle_root }
        })
        .await
    }

    pub(crate) async fn mark_chunk_failed(
        &self,
        id: &str,
        error: String,
    ) -> Result<(), CheckpointError> {
        self.update_chunk(id, move |chunk| {
            chunk.status = ChunkStatus::Failed { error }
        })
        .await
    }

    pub(crate) async fn set_global_merkle_root(&self, root: String) -> Result<(), CheckpointError> {
        self.update(move |_| Ok(Record::Root(root))).await
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::ChunkRange;
    use mongodb::bson::Timestamp;

    #[tokio::test]
    async fn test_atomic_checkpoint_persistence_and_resumption() {
        let temp = tempfile::tempdir().unwrap();
        let tmp_dir = temp.path();
        let plan = ChunkPlan {
            db: "test_db".to_string(),
            collection: "benchmark".to_string(),
            chunks: vec![
                ChunkRange::new(0, None, Some(Bson::Int64(100)), true, false),
                ChunkRange::new(1, Some(Bson::Int64(100)), None, true, false),
            ],
            total_docs: 200,
            total_size_bytes: 4096,
            chunk_size_bytes: 2048,
            wt_stats: None,
        };

        let snapshot = SnapshotAnchor::new(Timestamp {
            time: 1729900000,
            increment: 1,
        });

        // 1. Create initial checkpoint
        let mgr = CheckpointManager::load_or_create(tmp_dir, &plan, snapshot.clone()).unwrap();
        let work = mgr.get_resumption_worklist().await;
        assert_eq!(work.len(), 2);

        // 2. Mark chunk 0 as completed
        mgr.mark_chunk_completed("chunk-00000", "dummy_root_abc".to_string())
            .await
            .unwrap();

        // 3. Update chunk 1 with intra-chunk progress
        mgr.update_chunk_progress("chunk-00001", Some(Bson::Int64(150)), 50, 1024)
            .await
            .unwrap();

        let path = mgr.path().to_owned();
        drop(mgr);
        assert_eq!(read_checkpoint(&path).unwrap().total_docs_processed, 50);

        // 4. Reload from disk to simulate crash recovery
        let mgr_resumed = CheckpointManager::load_or_create(tmp_dir, &plan, snapshot).unwrap();
        let resumed_work = mgr_resumed.get_resumption_worklist().await;

        // Chunk 0 must NOT be in the worklist because it was completed!
        assert_eq!(resumed_work.len(), 1);
        let (resumed_chunk, last_id) = &resumed_work[0];
        assert_eq!(resumed_chunk.id, "chunk-00001");
        assert_eq!(last_id, &None);
    }
}
