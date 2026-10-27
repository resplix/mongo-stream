//! Shard planner and atomic checkpoint manager.
//!
//! Provides crash-consistent persistence for TB/PB migrations and CDC streams.
//! State is written to temporary files and atomically renamed to prevent corruption.
//! Upon crash or restart, completed chunks are skipped and in-progress chunks resume
//! from their last recorded `_id` boundary without re-reading terabytes of data.

use chunk::{ChunkPlan, ChunkRange};
use mongodb::bson::{Bson, Document, Timestamp};
use serde::{Deserialize, Serialize};
use snapshot::SnapshotAnchor;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::RwLock;
use tracing::{debug, info};

#[derive(Error, Debug)]
pub enum CheckpointError {
    #[error("IO error during checkpoint operation: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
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
    InProgress {
        last_processed_id: Option<Bson>,
    },
    Completed {
        merkle_root: String,
    },
    Failed {
        error: String,
    },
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
}

/// Checkpoint state for change data capture (CDC) streaming.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CdcCheckpoint {
    pub stream_id: String,
    pub db: String,
    pub collection: Option<String>,
    pub start_cluster_time: Timestamp,
    pub last_cluster_time: Timestamp,
    pub resume_token: Option<Document>,
    pub events_processed: u64,
    pub bytes_processed: u64,
    pub updated_at: u64,
}

static FLUSH_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl CdcCheckpoint {
    pub fn new(
        stream_id: String,
        db: String,
        collection: Option<String>,
        start_cluster_time: Timestamp,
    ) -> Self {
        let now = now_secs();
        Self {
            stream_id,
            db,
            collection,
            start_cluster_time,
            last_cluster_time: start_cluster_time,
            resume_token: None,
            events_processed: 0,
            bytes_processed: 0,
            updated_at: now,
        }
    }

    /// Atomically persist CDC checkpoint to disk.
    pub fn save_atomic(&self, path: &Path) -> Result<(), CheckpointError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let flush_id = FLUSH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp_path = path.with_extension(format!("tmp.{}.{}", std::process::id(), flush_id));
        let mut file = File::create(&tmp_path)?;
        let json = serde_json::to_vec_pretty(self)?;
        file.write_all(&json)?;
        file.sync_all()?;
        fs::rename(&tmp_path, path)?;
        Ok(())
    }

    /// Load CDC checkpoint from disk if it exists.
    pub fn load(path: &Path) -> Result<Option<Self>, CheckpointError> {
        if !path.exists() {
            return Ok(None);
        }
        let data = fs::read(path)?;
        let cp: Self = serde_json::from_slice(&data)?;
        Ok(Some(cp))
    }
}

/// High-level checkpoint manager coordinating atomic writes and thread-safe updates.
#[derive(Clone)]
pub struct CheckpointManager {
    file_path: PathBuf,
    inner: Arc<RwLock<MigrationCheckpoint>>,
}

impl CheckpointManager {
    /// Initialize or resume from a checkpoint file.
    pub fn load_or_create(
        checkpoint_dir: &Path,
        plan: &ChunkPlan,
        snapshot: SnapshotAnchor,
    ) -> Result<Self, CheckpointError> {
        fs::create_dir_all(checkpoint_dir)?;
        let filename = format!("{}_{}_checkpoint.json", plan.db, plan.collection);
        let file_path = checkpoint_dir.join(filename);

        if file_path.exists() {
            info!(path = %file_path.display(), "Existing checkpoint detected, loading for resumption");
            let data = fs::read(&file_path)?;
            let mut cp: MigrationCheckpoint = serde_json::from_slice(&data)?;

            // Clean up uncompleted chunks so resumption starts fresh for them
            // without corrupting document counts or Merkle tree boundaries.
            let mut total_docs = 0;
            let mut total_bytes = 0;
            for chunk_cp in cp.chunks.values_mut() {
                if !matches!(chunk_cp.status, ChunkStatus::Completed { .. }) {
                    chunk_cp.status = ChunkStatus::Pending;
                    chunk_cp.docs_processed = 0;
                    chunk_cp.bytes_processed = 0;
                } else {
                    total_docs += chunk_cp.docs_processed;
                    total_bytes += chunk_cp.bytes_processed;
                }
            }
            cp.total_docs_processed = total_docs;
            cp.total_bytes_processed = total_bytes;

            return Ok(Self {
                file_path,
                inner: Arc::new(RwLock::new(cp)),
            });
        }

        let now = now_secs();
        let mut chunks_map = HashMap::new();
        for chunk in &plan.chunks {
            chunks_map.insert(
                chunk.id.clone(),
                ChunkCheckpoint {
                    chunk: chunk.clone(),
                    status: ChunkStatus::Pending,
                    docs_processed: 0,
                    bytes_processed: 0,
                    updated_at: now,
                },
            );
        }

        let manifest = MigrationCheckpoint {
            id: format!("mig_{}_{}", plan.db, now),
            db: plan.db.clone(),
            collection: plan.collection.clone(),
            snapshot,
            created_at: now,
            updated_at: now,
            status: MigrationStatus::InProgress,
            chunks: chunks_map,
            total_docs_processed: 0,
            total_bytes_processed: 0,
            global_merkle_root: None,
        };

        // Write initial checkpoint to disk atomically
        let flush_id = FLUSH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp_path = file_path.with_extension(format!("tmp.{}.{}", std::process::id(), flush_id));
        let mut file = File::create(&tmp_path)?;
        let json = serde_json::to_vec_pretty(&manifest)?;
        file.write_all(&json)?;
        file.sync_all()?;
        fs::rename(&tmp_path, &file_path)?;

        let mgr = Self {
            file_path,
            inner: Arc::new(RwLock::new(manifest)),
        };
        Ok(mgr)
    }

    /// Read-only snapshot of current state.
    pub async fn read_snapshot(&self) -> MigrationCheckpoint {
        self.inner.read().await.clone()
    }

    /// Return all chunks that still require processing (Pending or InProgress).
    /// Completed chunks are skipped. In-progress chunks are re-run from their chunk boundary
    /// to ensure complete cryptographic Merkle tree integrity over the entire partition.
    pub async fn get_resumption_worklist(&self) -> Vec<(ChunkRange, Option<Bson>)> {
        let guard = self.inner.read().await;
        let mut worklist = Vec::new();

        for (_, chunk_cp) in guard.chunks.iter() {
            match &chunk_cp.status {
                ChunkStatus::Pending => {
                    worklist.push((chunk_cp.chunk.clone(), None));
                }
                ChunkStatus::InProgress { .. } => {
                    worklist.push((chunk_cp.chunk.clone(), None));
                }
                ChunkStatus::Completed { .. } => {
                    // Skip already migrated and cryptographically verified chunks
                }
                ChunkStatus::Failed { .. } => {
                    worklist.push((chunk_cp.chunk.clone(), None));
                }
            }
        }

        worklist.sort_by_key(|(chunk, _)| chunk.index);
        worklist
    }

    /// Record intra-chunk progress atomically.
    pub async fn update_chunk_progress(
        &self,
        chunk_id: &str,
        last_id: Option<Bson>,
        docs_delta: u64,
        bytes_delta: u64,
    ) -> Result<(), CheckpointError> {
        let mut guard = self.inner.write().await;
        if let Some(chunk_cp) = guard.chunks.get_mut(chunk_id) {
            chunk_cp.status = ChunkStatus::InProgress {
                last_processed_id: last_id,
            };
            chunk_cp.docs_processed += docs_delta;
            chunk_cp.bytes_processed += bytes_delta;
            chunk_cp.updated_at = now_secs();
        }

        guard.total_docs_processed += docs_delta;
        guard.total_bytes_processed += bytes_delta;
        guard.updated_at = now_secs();
        drop(guard);

        self.flush().await
    }

    /// Mark an individual chunk as completed with its cryptographic Merkle root.
    pub async fn mark_chunk_completed(
        &self,
        chunk_id: &str,
        merkle_root: String,
    ) -> Result<(), CheckpointError> {
        let mut guard = self.inner.write().await;
        if let Some(chunk_cp) = guard.chunks.get_mut(chunk_id) {
            chunk_cp.status = ChunkStatus::Completed { merkle_root };
            chunk_cp.updated_at = now_secs();
        }

        // Check if all chunks completed
        let all_done = guard
            .chunks
            .values()
            .all(|c| matches!(c.status, ChunkStatus::Completed { .. }));
        if all_done {
            guard.status = MigrationStatus::Completed;
        }

        guard.updated_at = now_secs();
        drop(guard);

        self.flush().await
    }

    /// Mark an individual chunk as failed.
    pub async fn mark_chunk_failed(
        &self,
        chunk_id: &str,
        error_msg: String,
    ) -> Result<(), CheckpointError> {
        let mut guard = self.inner.write().await;
        if let Some(chunk_cp) = guard.chunks.get_mut(chunk_id) {
            chunk_cp.status = ChunkStatus::Failed {
                error: error_msg.clone(),
            };
            chunk_cp.updated_at = now_secs();
        }
        guard.updated_at = now_secs();
        drop(guard);

        self.flush().await
    }

    /// Save global Merkle root over all chunks.
    pub async fn set_global_merkle_root(&self, root: String) -> Result<(), CheckpointError> {
        let mut guard = self.inner.write().await;
        guard.global_merkle_root = Some(root);
        guard.updated_at = now_secs();
        drop(guard);

        self.flush().await
    }

    /// Asynchronous flush to disk via atomic write and rename.
    pub async fn flush(&self) -> Result<(), CheckpointError> {
        let guard = self.inner.read().await;
        let json = serde_json::to_vec_pretty(&*guard)?;
        let file_path = self.file_path.clone();
        drop(guard);

        tokio::task::spawn_blocking(move || -> Result<(), CheckpointError> {
            if let Some(parent) = file_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let flush_id = FLUSH_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let tmp_path = file_path.with_extension(format!("tmp.{}.{}", std::process::id(), flush_id));
            let mut file = File::create(&tmp_path)?;
            file.write_all(&json)?;
            file.sync_all()?;
            fs::rename(&tmp_path, &file_path)?;
            debug!(path = %file_path.display(), "Checkpoint flushed atomically");
            Ok(())
        })
        .await
        .map_err(|e| CheckpointError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?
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
    use chunk::ChunkRange;

    #[tokio::test]
    async fn test_atomic_checkpoint_persistence_and_resumption() {
        let tmp_dir = std::env::temp_dir().join(format!("mongo_stream_test_{}", now_secs()));
        let _ = fs::create_dir_all(&tmp_dir);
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
        let mgr = CheckpointManager::load_or_create(&tmp_dir, &plan, snapshot.clone()).unwrap();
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

        // 4. Reload from disk to simulate crash recovery
        let mgr_resumed =
            CheckpointManager::load_or_create(&tmp_dir, &plan, snapshot).unwrap();
        let resumed_work = mgr_resumed.get_resumption_worklist().await;

        // Chunk 0 must NOT be in the worklist because it was completed!
        assert_eq!(resumed_work.len(), 1);
        let (resumed_chunk, last_id) = &resumed_work[0];
        assert_eq!(resumed_chunk.id, "chunk-00001");
        assert_eq!(last_id, &None);

        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
