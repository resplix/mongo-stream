//! High-throughput parallel migrator, cryptographic Merkle tree verifier, and batch pipeline.
//!
//! Provides verifiable, chunk-sliced data movement from MongoDB snapshot cursors
//! to a target database or backup store. Documents within each chunk are hashed
//! into a BLAKE3 Merkle tree, yielding cryptographic batch proofs. Intra-chunk
//! checkpoints persist progress and Merkle roots so completed chunks survive a restart.

use crate::chunk::ChunkRange;
use crate::shard::CheckpointManager;
use crate::snapshot::SnapshotAnchor;
use futures::StreamExt;
use mongodb::Client;
use mongodb::bson::{Bson, Document, doc};
use mongodb::error::ErrorKind;
use mongodb::options::{FindOptions, InsertManyOptions, ReadConcern, WriteConcern};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use std::collections::BTreeMap;
use tracing::info;

#[derive(Error, Debug)]
pub enum MigrateError {
    #[error("MongoDB driver error: {0}")]
    Mongo(#[from] mongodb::error::Error),
    #[error("Checkpoint error: {0}")]
    Checkpoint(#[from] crate::shard::CheckpointError),
    #[error("Verification failed: {0}")]
    VerificationFailed(String),
}

/// Cryptographic BLAKE3 Merkle tree builder for tamper-evident data transfer.
#[derive(Debug, Clone, Default)]
pub struct MerkleTree {
    leaf_hashes: Vec<[u8; 32]>,
}

impl MerkleTree {
    pub fn new() -> Self {
        Self {
            leaf_hashes: Vec::new(),
        }
    }

    /// Add precomputed 32-byte leaf hash.
    pub fn add_leaf_hash(&mut self, hash: [u8; 32]) {
        self.leaf_hashes.push(hash);
    }

    /// Hash a MongoDB BSON Document deterministically with BLAKE3 and add as a leaf.
    pub fn add_document(&mut self, doc: &Document) {
        let canonical = canonicalize_document(doc);
        let mut hasher = blake3::Hasher::new();
        // Serialize canonicalized document into deterministic BSON bytes.
        let mut buf = Vec::new();
        if canonical.to_writer(&mut buf).is_ok() {
            hasher.update(&buf);
        } else {
            // Fallback: hash the string representation
            hasher.update(canonical.to_string().as_bytes());
        }
        let hash = *hasher.finalize().as_bytes();
        self.leaf_hashes.push(hash);
    }

    /// Compute the 32-byte Merkle root of all accumulated leaves using BLAKE3.
    pub fn root(&self) -> [u8; 32] {
        if self.leaf_hashes.is_empty() {
            let mut hasher = blake3::Hasher::new();
            hasher.update(b"EMPTY_MERKLE_TREE");
            return *hasher.finalize().as_bytes();
        }

        let mut current_layer = self.leaf_hashes.clone();

        while current_layer.len() > 1 {
            let mut next_layer = Vec::new();
            let mut i = 0;
            while i < current_layer.len() {
                let left = &current_layer[i];
                let right = if i + 1 < current_layer.len() {
                    &current_layer[i + 1]
                } else {
                    // Duplicate last odd node according to standard Merkle tree rules
                    left
                };

                let mut hasher = blake3::Hasher::new();
                hasher.update(left);
                hasher.update(right);
                let parent_hash = *hasher.finalize().as_bytes();
                next_layer.push(parent_hash);

                i += 2;
            }
            current_layer = next_layer;
        }

        current_layer[0]
    }

    /// Merkle root formatted as a lowercase hexadecimal string.
    pub fn root_hex(&self) -> String {
        hex::encode(self.root())
    }

    /// Compute a global collection Merkle root by combining chunk root hashes.
    pub fn compute_global_root(chunk_roots: &[String]) -> String {
        let mut tree = MerkleTree::new();
        for root_hex in chunk_roots {
            if let Ok(bytes) = hex::decode(root_hex) {
                if bytes.len() == 32 {
                    let mut arr = [0u8; 32];
                    arr.copy_from_slice(&bytes);
                    tree.add_leaf_hash(arr);
                }
            }
        }
        tree.root_hex()
    }
}

/// Statistics reported after migrating a single chunk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkMigrateStats {
    pub chunk_id: String,
    pub docs_transferred: u64,
    pub bytes_transferred: u64,
    pub merkle_root: String,
}

/// Migrator for a single chunk partition.
pub struct ChunkMigrator {
    source_client: Client,
    target_client: Option<Client>,
    checkpoint_mgr: CheckpointManager,
    db_name: String,
    coll_name: String,
    batch_size: u32,
}

impl ChunkMigrator {
    pub fn new(
        source_client: Client,
        target_client: Option<Client>,
        checkpoint_mgr: CheckpointManager,
        db_name: String,
        coll_name: String,
        batch_size: u32,
    ) -> Self {
        Self {
            source_client,
            target_client,
            checkpoint_mgr,
            db_name,
            coll_name,
            batch_size,
        }
    }

    /// Execute migration for a specific chunk, resuming from `last_processed_id` if present.
    pub async fn migrate_chunk(
        &self,
        chunk: &ChunkRange,
        last_processed_id: Option<Bson>,
        snapshot: &SnapshotAnchor,
    ) -> Result<ChunkMigrateStats, MigrateError> {
        let source_coll = self.source_client.database(&self.db_name);

        let target_coll = self.target_client.as_ref().map(|c| {
            c.database(&self.db_name)
                .collection::<Document>(&self.coll_name)
        });

        // Determine filter based on whether resuming intra-chunk
        let filter = match &last_processed_id {
            Some(last_id) => {
                info!(
                    chunk = %chunk.id,
                    last_id = ?last_id,
                    "Resuming chunk migration from last checkpointed _id"
                );
                chunk.to_resumption_filter(last_id)
            }
            None => chunk.to_filter(),
        };

        // Snapshot read concern guarantees all chunks see the identical point in time
        let mut command = snapshot.build_find_command(
            &self.coll_name,
            filter,
            i32::try_from(self.batch_size).unwrap_or(i32::MAX),
        );
        command.insert("sort", doc! { "_id": 1 });
        let mut cursor = source_coll.run_cursor_command(command).await?;
        let mut merkle_tree = MerkleTree::new();
        let mut chunk_docs: u64 = 0;
        let mut chunk_bytes: u64 = 0;
        let mut batch_buffer: Vec<Document> = Vec::with_capacity(self.batch_size as usize);
        let mut current_last_id: Option<Bson> = last_processed_id;

        while let Some(doc_result) = cursor.next().await {
            let doc = doc_result?;
            let doc_id = doc.get("_id").cloned();
            let estimated_bytes = doc.to_string().len() as u64;

            merkle_tree.add_document(&doc);
            batch_buffer.push(doc);
            chunk_docs += 1;
            chunk_bytes += estimated_bytes;

            if batch_buffer.len() >= self.batch_size as usize {
                // Write batch to target if target is configured
                if let Some(target) = &target_coll {
                    Self::write_batch(target, &batch_buffer).await?;
                }

                if let Some(id) = doc_id {
                    current_last_id = Some(id.clone());
                }

                // Checkpoint intra-chunk progress
                let batch_bytes: u64 = batch_buffer
                    .iter()
                    .map(|d| d.to_string().len() as u64)
                    .sum();
                self.checkpoint_mgr
                    .update_chunk_progress(
                        &chunk.id,
                        current_last_id.clone(),
                        batch_buffer.len() as u64,
                        batch_bytes,
                    )
                    .await?;

                batch_buffer.clear();
            }
        }

        // Flush remaining documents in buffer
        if !batch_buffer.is_empty() {
            if let Some(target) = &target_coll {
                Self::write_batch(target, &batch_buffer).await?;
            }

            if let Some(last_doc) = batch_buffer.last() {
                if let Some(id) = last_doc.get("_id") {
                    current_last_id = Some(id.clone());
                }
            }

            let batch_bytes: u64 = batch_buffer
                .iter()
                .map(|d| d.to_string().len() as u64)
                .sum();
            self.checkpoint_mgr
                .update_chunk_progress(
                    &chunk.id,
                    current_last_id,
                    batch_buffer.len() as u64,
                    batch_bytes,
                )
                .await?;

            batch_buffer.clear();
        }

        let merkle_root = merkle_tree.root_hex();
        self.checkpoint_mgr
            .mark_chunk_completed(&chunk.id, merkle_root.clone())
            .await?;

        info!(
            chunk = %chunk.id,
            docs = chunk_docs,
            merkle_root = %merkle_root,
            "Chunk migration completed and verified"
        );

        Ok(ChunkMigrateStats {
            chunk_id: chunk.id.clone(),
            docs_transferred: chunk_docs,
            bytes_transferred: chunk_bytes,
            merkle_root,
        })
    }

    /// Confirm duplicate documents against the same snapshot before checkpointing a replay.
    async fn write_batch(
        target_coll: &mongodb::Collection<Document>,
        batch: &[Document],
    ) -> Result<(), MigrateError> {
        let result = target_coll
            .insert_many(batch.to_vec())
            .with_options(
                InsertManyOptions::builder()
                    .ordered(false)
                    .write_concern(WriteConcern::majority())
                    .build(),
            )
            .await;
        let Err(error) = result else { return Ok(()) };
        let ErrorKind::InsertMany(failure) = error.kind.as_ref() else {
            return Err(error.into());
        };
        let duplicates = failure.write_errors.as_deref().unwrap_or_default();
        if failure.write_concern_error.is_some()
            || duplicates.is_empty()
            || duplicates.iter().any(|failure| failure.code != 11000)
        {
            return Err(error.into());
        }

        for failure in duplicates {
            let expected = batch.get(failure.index).ok_or_else(|| {
                MigrateError::VerificationFailed("duplicate index outside migration batch".into())
            })?;
            let id = expected.get("_id").ok_or_else(|| {
                MigrateError::VerificationFailed("snapshot document missing _id".into())
            })?;
            let existing = target_coll
                .find_one(doc! { "_id": id })
                .read_concern(ReadConcern::majority())
                .await?;
            if existing
                .as_ref()
                .map(canonicalize_document)
                .as_ref()
                != Some(&canonicalize_document(expected))
            {
                return Err(MigrateError::VerificationFailed(format!(
                    "destination has different data for snapshot document {id}"
                )));
            }
        }
        Ok(())
    }
}

/// Verification engine for data integrity between source snapshot and target database.
pub struct MigrationVerifier {
    source_client: Client,
    target_client: Client,
    db_name: String,
    coll_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationReport {
    pub db: String,
    pub collection: String,
    pub source_doc_count: u64,
    pub target_doc_count: u64,
    pub source_merkle_root: Option<String>,
    pub target_merkle_root: String,
    pub is_verified: bool,
    pub error_details: Option<String>,
}

impl MigrationVerifier {
    pub fn new(
        source_client: Client,
        target_client: Client,
        db_name: String,
        coll_name: String,
    ) -> Self {
        Self {
            source_client,
            target_client,
            db_name,
            coll_name,
        }
    }

    /// Verify target collection document counts and Merkle root against source checkpoint.
    pub async fn verify(
        &self,
        checkpoint: Option<&crate::shard::MigrationCheckpoint>,
    ) -> Result<VerificationReport, MigrateError> {
        let source_coll = self
            .source_client
            .database(&self.db_name)
            .collection::<Document>(&self.coll_name);
        let target_coll = self
            .target_client
            .database(&self.db_name)
            .collection::<Document>(&self.coll_name);

        let (source_count, target_count) = if let Some(cp) = checkpoint {
            let source_count = cp.total_docs_processed;
            let target_count = target_coll.count_documents(doc! {}).await?;
            (source_count, target_count)
        } else {
            let source_count = source_coll.count_documents(doc! {}).await?;
            let target_count = target_coll.count_documents(doc! {}).await?;
            (source_count, target_count)
        };

        info!(
            source_docs = source_count,
            target_docs = target_count,
            "Comparing document counts"
        );

        let mut is_verified = source_count == target_count;
        let mut error_details = None;

        let (target_merkle_root, source_merkle_root) = if let Some(cp) = checkpoint {
            // Chunk-by-chunk cryptographic verification against checkpoint
            let mut chunks: Vec<_> = cp.chunks.values().collect();
            chunks.sort_by_key(|c| c.chunk.index);

            let mut target_chunk_roots = Vec::new();
            let mut chunk_errors = Vec::new();

            for c in chunks {
                let opts = FindOptions::builder().sort(doc! { "_id": 1 }).build();
                let mut cursor = target_coll
                    .find(c.chunk.to_filter())
                    .with_options(opts)
                    .await?;
                let mut chunk_tree = MerkleTree::new();
                while let Some(doc_result) = cursor.next().await {
                    let doc = doc_result?;
                    chunk_tree.add_document(&doc);
                }
                let chunk_root = chunk_tree.root_hex();
                target_chunk_roots.push(chunk_root.clone());

                if let crate::shard::ChunkStatus::Completed { merkle_root } = &c.status {
                    if *merkle_root != chunk_root {
                        chunk_errors.push(format!(
                            "Chunk {} Merkle root mismatch! Source: {}, Target: {}",
                            c.chunk.id, merkle_root, chunk_root
                        ));
                    }
                }
            }

            let computed_target_global = MerkleTree::compute_global_root(&target_chunk_roots);
            if !chunk_errors.is_empty() {
                is_verified = false;
                error_details = Some(chunk_errors.join("; "));
            } else if let Some(ref src_global) = cp.global_merkle_root {
                if *src_global != computed_target_global {
                    is_verified = false;
                    error_details = Some(format!(
                        "Global Merkle root mismatch! Source: {}, Target: {}",
                        src_global, computed_target_global
                    ));
                }
            }

            (computed_target_global, cp.global_merkle_root.clone())
        } else {
            // Flat single-collection scan
            let opts = FindOptions::builder().sort(doc! { "_id": 1 }).build();
            let mut target_cursor = target_coll.find(doc! {}).with_options(opts).await?;
            let mut target_tree = MerkleTree::new();

            while let Some(doc_result) = target_cursor.next().await {
                let doc = doc_result?;
                target_tree.add_document(&doc);
            }
            (target_tree.root_hex(), None)
        };

        if source_count != target_count {
            is_verified = false;
            let count_err = format!(
                "Document count mismatch! Source: {}, Target: {}",
                source_count, target_count
            );
            error_details = match error_details {
                Some(existing) => Some(format!("{existing}; {count_err}")),
                None => Some(count_err),
            };
        }

        Ok(VerificationReport {
            db: self.db_name.clone(),
            collection: self.coll_name.clone(),
            source_doc_count: source_count,
            target_doc_count: target_count,
            source_merkle_root,
            target_merkle_root,
            is_verified,
            error_details,
        })
    }
}

fn canonicalize_document(doc: &Document) -> Document {
    let sorted: BTreeMap<&str, Bson> = doc
        .iter()
        .map(|(k, v)| (k.as_str(), canonicalize_bson(v)))
        .collect();
    let mut out = Document::new();
    for (k, v) in sorted {
        out.insert(k, v);
    }
    out
}

fn canonicalize_bson(value: &Bson) -> Bson {
    match value {
        Bson::Document(doc) => Bson::Document(canonicalize_document(doc)),
        Bson::Array(items) => Bson::Array(items.iter().map(canonicalize_bson).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_merkle_tree_consistency() {
        let mut tree1 = MerkleTree::new();
        let mut tree2 = MerkleTree::new();

        let doc_a = doc! { "_id": 1, "name": "Alpha" };
        let doc_b = doc! { "_id": 2, "name": "Beta" };

        tree1.add_document(&doc_a);
        tree1.add_document(&doc_b);

        tree2.add_document(&doc_a);
        tree2.add_document(&doc_b);

        assert_eq!(tree1.root(), tree2.root());
        assert_eq!(tree1.root_hex(), tree2.root_hex());

        // Differing docs must produce different root
        let mut tree3 = MerkleTree::new();
        tree3.add_document(&doc_a);
        tree3.add_document(&doc! { "_id": 2, "name": "Modified" });
        assert_ne!(tree1.root(), tree3.root());

        // Key order differences (such as _id promotion on insert) must hash identically.
        let mut tree4 = MerkleTree::new();
        tree4.add_document(&doc! { "name": "Alpha", "_id": 1 });
        tree4.add_document(&doc! { "name": "Beta", "_id": 2 });
        assert_eq!(tree1.root(), tree4.root());
    }

    #[test]
    fn test_global_merkle_root() {
        let chunk1_root = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let chunk2_root = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

        let global =
            MerkleTree::compute_global_root(&[chunk1_root.to_string(), chunk2_root.to_string()]);
        assert_eq!(global.len(), 64);
    }
}
