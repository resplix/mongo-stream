//! Chunk-slicing and WiredTiger boundary helpers.
//!
//! Large-scale collections (TB/PB) bottleneck when read via a single cursor.
//! This module leverages WiredTiger B-tree internals and MongoDB's `splitVector`
//! primitive to partition collections into balanced, deterministic slices that
//! can be scanned concurrently under snapshot isolation.

use futures::TryStreamExt;
use mongodb::Client;
use mongodb::bson::{Bson, Document, doc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{debug, info, warn};

#[derive(Error, Debug)]
pub enum ChunkError {
    #[error("MongoDB driver error: {0}")]
    Mongo(#[from] mongodb::error::Error),
    #[error("Failed to parse split key: {0}")]
    InvalidSplitKey(String),
    #[error("Collection {0}.{1} not found or empty")]
    EmptyCollection(String, String),
}

/// WiredTiger storage engine statistics extracted from collection metadata.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WiredTigerStats {
    pub btree_depth: Option<u64>,
    pub leaf_pages: Option<u64>,
    pub internal_pages: Option<u64>,
    pub max_page_size_bytes: Option<u64>,
    pub file_bytes_allocated: Option<u64>,
}

/// A deterministic chunk boundary over `_id` values.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChunkRange {
    pub id: String,
    pub index: usize,
    pub lower_bound: Option<Bson>,
    pub upper_bound: Option<Bson>,
    pub inclusive_lower: bool,
    pub inclusive_upper: bool,
}

impl ChunkRange {
    pub fn new(
        index: usize,
        lower: Option<Bson>,
        upper: Option<Bson>,
        inclusive_lower: bool,
        inclusive_upper: bool,
    ) -> Self {
        Self {
            id: format!("chunk-{:05}", index),
            index,
            lower_bound: lower,
            upper_bound: upper,
            inclusive_lower,
            inclusive_upper,
        }
    }

    /// Construct query filter for the initial scan of this chunk.
    pub fn to_filter(&self) -> Document {
        match (&self.lower_bound, &self.upper_bound) {
            (Some(lower), Some(upper)) => {
                let lower_op = if self.inclusive_lower { "$gte" } else { "$gt" };
                let upper_op = if self.inclusive_upper { "$lte" } else { "$lt" };
                doc! {
                    "_id": {
                        lower_op: lower,
                        upper_op: upper
                    }
                }
            }
            (Some(lower), None) => {
                let lower_op = if self.inclusive_lower { "$gte" } else { "$gt" };
                doc! {
                    "_id": {
                        lower_op: lower
                    }
                }
            }
            (None, Some(upper)) => {
                let upper_op = if self.inclusive_upper { "$lte" } else { "$lt" };
                doc! {
                    "_id": {
                        upper_op: upper
                    }
                }
            }
            (None, None) => doc! {},
        }
    }

    /// Construct query filter for intra-chunk resumption starting strictly after `last_processed_id`.
    pub fn to_resumption_filter(&self, last_processed_id: &Bson) -> Document {
        match &self.upper_bound {
            Some(upper) => {
                let upper_op = if self.inclusive_upper { "$lte" } else { "$lt" };
                doc! {
                    "_id": {
                        "$gt": last_processed_id,
                        upper_op: upper
                    }
                }
            }
            None => {
                doc! {
                    "_id": {
                        "$gt": last_processed_id
                    }
                }
            }
        }
    }
}

/// The partitioned execution plan for migrating or reading a collection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkPlan {
    pub db: String,
    pub collection: String,
    pub chunks: Vec<ChunkRange>,
    pub total_docs: u64,
    pub total_size_bytes: u64,
    pub chunk_size_bytes: u64,
    pub wt_stats: Option<WiredTigerStats>,
}

/// Extract WiredTiger engine statistics from `$collStats`.
pub async fn fetch_wiredtiger_stats(
    client: &Client,
    db_name: &str,
    coll_name: &str,
) -> (u64, u64, Option<WiredTigerStats>) {
    let coll = client.database(db_name).collection::<Document>(coll_name);
    let pipeline = vec![doc! {
        "$collStats": {
            "storageStats": { "wiredTiger": 1 },
            "count": doc! {}
        }
    }];

    let mut cursor = match coll.aggregate(pipeline).await {
        Ok(c) => c,
        Err(e) => {
            debug!("Aggregate $collStats failed: {e}; falling back to estimated_document_count");
            let count = coll.estimated_document_count().await.unwrap_or(0);
            return (count, 0, None);
        }
    };

    if let Ok(Some(stats_doc)) = cursor.try_next().await {
        let count = stats_doc
            .get_i64("count")
            .map(|c| c as u64)
            .or_else(|_| stats_doc.get_i32("count").map(|c| c as u64))
            .unwrap_or(0);

        let storage_stats = stats_doc.get_document("storageStats").ok();
        let size = storage_stats
            .and_then(|s| s.get_i64("size").map(|v| v as u64).ok())
            .unwrap_or(0);

        let mut wt = WiredTigerStats::default();
        if let Some(s) = storage_stats {
            if let Ok(wt_doc) = s.get_document("wiredTiger") {
                if let Ok(btree) = wt_doc.get_document("btree") {
                    wt.btree_depth = btree
                        .get_i64("maximum tree depth")
                        .or_else(|_| btree.get_i32("maximum tree depth").map(|v| v as i64))
                        .ok()
                        .map(|v| v as u64);
                    wt.leaf_pages = btree
                        .get_i64("leaf page count")
                        .or_else(|_| btree.get_i32("leaf page count").map(|v| v as i64))
                        .ok()
                        .map(|v| v as u64);
                    wt.internal_pages = btree
                        .get_i64("internal page count")
                        .or_else(|_| btree.get_i32("internal page count").map(|v| v as i64))
                        .ok()
                        .map(|v| v as u64);
                    wt.max_page_size_bytes = btree
                        .get_i64("maximum page size at header")
                        .or_else(|_| {
                            btree
                                .get_i32("maximum page size at header")
                                .map(|v| v as i64)
                        })
                        .ok()
                        .map(|v| v as u64);
                }
                if let Ok(bm) = wt_doc.get_document("block-manager") {
                    wt.file_bytes_allocated = bm
                        .get_i64("file bytes allocated for paging")
                        .or_else(|_| {
                            bm.get_i32("file bytes allocated for paging")
                                .map(|v| v as i64)
                        })
                        .ok()
                        .map(|v| v as u64);
                }
            }
        }

        (count, size, Some(wt))
    } else {
        let count = coll.estimated_document_count().await.unwrap_or(0);
        (count, 0, None)
    }
}

/// Plan collection chunk slices using WiredTiger `splitVector` or sampling fallback.
pub async fn plan_chunks(
    client: &Client,
    db_name: &str,
    coll_name: &str,
    target_chunk_size_mb: u64,
) -> Result<ChunkPlan, ChunkError> {
    let (total_docs, total_size, wt_stats) =
        fetch_wiredtiger_stats(client, db_name, coll_name).await;

    let target_chunk_bytes = target_chunk_size_mb * 1024 * 1024;
    info!(
        db = db_name,
        collection = coll_name,
        total_docs = total_docs,
        total_size_mb = total_size / (1024 * 1024),
        target_chunk_size_mb = target_chunk_size_mb,
        "Analyzing collection and WiredTiger B-Tree page distribution"
    );

    // If empty or small, return single chunk covering everything
    if total_docs == 0 {
        return Ok(ChunkPlan {
            db: db_name.to_string(),
            collection: coll_name.to_string(),
            chunks: vec![ChunkRange::new(0, None, None, true, false)],
            total_docs: 0,
            total_size_bytes: 0,
            chunk_size_bytes: target_chunk_bytes,
            wt_stats,
        });
    }

    // Try MongoDB internal WiredTiger `splitVector` command
    let split_keys = match try_split_vector(client, db_name, coll_name, target_chunk_size_mb).await
    {
        Ok(keys) if !keys.is_empty() => {
            info!(
                split_points = keys.len(),
                "Successfully generated split points via WiredTiger splitVector"
            );
            keys
        }
        Ok(_) => {
            debug!("splitVector returned no split keys (collection fits in single chunk)");
            Vec::new()
        }
        Err(e) => {
            warn!(
                error = %e,
                "splitVector unavailable; attempting bucketAuto and index sampling fallback"
            );
            sample_split_keys(client, db_name, coll_name, total_docs, target_chunk_size_mb).await?
        }
    };

    let mut chunks = Vec::new();
    if split_keys.is_empty() {
        chunks.push(ChunkRange::new(0, None, None, true, false));
    } else {
        let mut prev_bound: Option<Bson> = None;
        let mut chunk_idx = 0;

        for key in split_keys {
            chunks.push(ChunkRange::new(
                chunk_idx,
                prev_bound,
                Some(key.clone()),
                true,
                false,
            ));
            prev_bound = Some(key);
            chunk_idx += 1;
        }

        // Final chunk extending to +infinity
        chunks.push(ChunkRange::new(chunk_idx, prev_bound, None, true, false));
    }

    info!(
        total_chunks = chunks.len(),
        "Chunk partition plan generated successfully"
    );

    Ok(ChunkPlan {
        db: db_name.to_string(),
        collection: coll_name.to_string(),
        chunks,
        total_docs,
        total_size_bytes: total_size,
        chunk_size_bytes: target_chunk_bytes,
        wt_stats,
    })
}

/// Call MongoDB's internal `splitVector` command to probe WiredTiger B-tree index directly.
async fn try_split_vector(
    client: &Client,
    db_name: &str,
    coll_name: &str,
    max_chunk_size_mb: u64,
) -> Result<Vec<Bson>, ChunkError> {
    let admin_db = client.database("admin");
    let ns = format!("{}.{}", db_name, coll_name);
    let cmd = doc! {
        "splitVector": &ns,
        "keyPattern": doc! { "_id": 1 },
        "maxChunkSize": max_chunk_size_mb as i64,
    };

    let res = admin_db.run_command(cmd).await?;
    let mut split_keys = Vec::new();

    if let Ok(keys_array) = res.get_array("splitKeys") {
        for item in keys_array {
            if let Some(doc) = item.as_document() {
                if let Some(id_val) = doc.get("_id") {
                    split_keys.push(id_val.clone());
                }
            }
        }
    }

    Ok(split_keys)
}

/// Fallback sampling when `splitVector` is disallowed by security roles or not supported.
/// Uses bucket sampling and index boundaries to partition keys.
async fn sample_split_keys(
    client: &Client,
    db_name: &str,
    coll_name: &str,
    total_docs: u64,
    chunk_size_mb: u64,
) -> Result<Vec<Bson>, ChunkError> {
    let coll = client.database(db_name).collection::<Document>(coll_name);
    // Estimate desired chunk count based on doc counts (assume ~1KB average doc if unknown)
    let estimated_docs_per_chunk = (chunk_size_mb * 1024 * 1024 / 1024).max(100);
    let num_buckets = ((total_docs / estimated_docs_per_chunk) as usize).clamp(2, 500);

    let pipeline = vec![doc! {
        "$bucketAuto": {
            "groupBy": "$_id",
            "buckets": num_buckets as i32,
        }
    }];

    let mut cursor = match coll.aggregate(pipeline).await {
        Ok(c) => c,
        Err(e) => {
            debug!("bucketAuto fallback failed: {e}; returning single chunk");
            return Ok(Vec::new());
        }
    };

    let mut split_keys = Vec::new();
    while let Ok(Some(bucket)) = cursor.try_next().await {
        if let Ok(id_doc) = bucket.get_document("_id") {
            if let Some(max_val) = id_doc.get("max") {
                split_keys.push(max_val.clone());
            }
        }
    }

    // Drop the last bucket max because it's the upper boundary of the dataset
    if !split_keys.is_empty() {
        split_keys.pop();
    }

    Ok(split_keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;

    #[test]
    fn test_chunk_filter_generation() {
        let chunk_unbounded = ChunkRange::new(0, None, None, true, false);
        assert_eq!(chunk_unbounded.to_filter(), doc! {});

        let id1 = Bson::ObjectId(ObjectId::new());
        let chunk_upper = ChunkRange::new(1, None, Some(id1.clone()), true, false);
        assert_eq!(
            chunk_upper.to_filter(),
            doc! { "_id": { "$lt": id1.clone() } }
        );

        let id2 = Bson::ObjectId(ObjectId::new());
        let chunk_bounded = ChunkRange::new(2, Some(id1.clone()), Some(id2.clone()), true, false);
        assert_eq!(
            chunk_bounded.to_filter(),
            doc! { "_id": { "$gte": id1.clone(), "$lt": id2.clone() } }
        );

        let resumption_filter = chunk_bounded.to_resumption_filter(&id1);
        assert_eq!(
            resumption_filter,
            doc! { "_id": { "$gt": id1, "$lt": id2 } }
        );
    }
}
