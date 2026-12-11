//! Snapshot consistency primitives for MongoDB using `atClusterTime`.
//!
//! In WiredTiger and MongoDB replica sets, snapshot isolation guarantees that
//! all parallel workers read from an identical point in time (`atClusterTime`),
//! preventing phantoms, chunk boundary skew, or inconsistent multi-collection state.

use mongodb::Client;
use mongodb::bson::{Document, Timestamp, doc};
use mongodb::options::ReadConcern;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tracing::{debug, info};

#[derive(Error, Debug)]
pub enum SnapshotError {
    #[error("MongoDB operation failed: {0}")]
    Mongo(#[from] mongodb::error::Error),
    #[error("Cluster time not available from server response: {0}")]
    ClusterTimeUnavailable(String),
}

/// Global snapshot anchor capturing the cluster time (`atClusterTime`)
/// and the host wall clock at the moment the snapshot was acquired.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotAnchor {
    /// The hybrid logical clock (HLC) cluster timestamp from MongoDB.
    pub timestamp: Timestamp,
    /// Unix wall clock time in seconds when this anchor was created.
    pub wall_time_secs: u64,
}

impl SnapshotAnchor {
    /// Create a new snapshot anchor explicitly from a timestamp.
    pub fn new(timestamp: Timestamp) -> Self {
        let wall_time_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Self {
            timestamp,
            wall_time_secs,
        }
    }

    /// Acquire a global snapshot anchor from the primary or secondary node.
    /// Queries the server's `hello` or `isMaster` command to extract `$clusterTime` or `operationTime`.
    pub async fn acquire(client: &Client) -> Result<Self, SnapshotError> {
        let admin_db = client.database("admin");
        let cmd = doc! { "hello": 1 };
        let res = admin_db.run_command(cmd).await?;

        // 1. Try $clusterTime.clusterTime (standard on replica sets and sharded clusters)
        if let Ok(cluster_time_doc) = res.get_document("$clusterTime") {
            if let Ok(ts) = cluster_time_doc.get_timestamp("clusterTime") {
                info!(
                    timestamp = %format!("Timestamp({}, {})", ts.time, ts.increment),
                    "Acquired global snapshot anchor from $clusterTime"
                );
                return Ok(Self::new(ts));
            }
        }

        // 2. Try operationTime
        if let Ok(ts) = res.get_timestamp("operationTime") {
            info!(
                timestamp = %format!("Timestamp({}, {})", ts.time, ts.increment),
                "Acquired global snapshot anchor from operationTime"
            );
            return Ok(Self::new(ts));
        }

        // 3. Fallback: try ping or serverStatus
        let ping_res = admin_db.run_command(doc! { "ping": 1 }).await?;
        if let Ok(cluster_time_doc) = ping_res.get_document("$clusterTime") {
            if let Ok(ts) = cluster_time_doc.get_timestamp("clusterTime") {
                info!(
                    timestamp = %format!("Timestamp({}, {})", ts.time, ts.increment),
                    "Acquired global snapshot anchor from ping $clusterTime"
                );
                return Ok(Self::new(ts));
            }
        }

        // If running in a standalone mongod where cluster time is not enabled,
        // use wall time as fallback timestamp (time: now, increment: 1)
        debug!(
            "Replica set cluster time not found; generating synthetic timestamp from wall clock"
        );
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as u32;
        let synthetic_ts = Timestamp {
            time: now_secs,
            increment: 1,
        };
        Ok(Self::new(synthetic_ts))
    }

    /// Build a MongoDB `ReadConcern` configured for `snapshot` level.
    pub fn to_read_concern(&self) -> ReadConcern {
        ReadConcern::snapshot()
    }

    /// Build the wire-protocol BSON document specifying both snapshot level and `atClusterTime`.
    pub fn to_read_concern_doc(&self) -> Document {
        doc! {
            "level": "snapshot",
            "atClusterTime": self.timestamp,
        }
    }

    /// Build a consistent snapshot `find` command document targeting this snapshot anchor.
    pub fn build_find_command(
        &self,
        coll_name: &str,
        filter: Document,
        batch_size: i32,
    ) -> Document {
        doc! {
            "find": coll_name,
            "filter": filter,
            "batchSize": batch_size,
            "readConcern": self.to_read_concern_doc(),
        }
    }

    /// Return raw BSON Timestamp.
    pub fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    /// Compare if this snapshot is strictly after another timestamp.
    pub fn is_after(&self, other: &Timestamp) -> bool {
        if self.timestamp.time != other.time {
            self.timestamp.time > other.time
        } else {
            self.timestamp.increment > other.increment
        }
    }

    /// Serialize to BSON document representation.
    pub fn to_bson_doc(&self) -> Document {
        doc! {
            "clusterTime": self.timestamp,
            "wallTimeSecs": self.wall_time_secs as i64,
        }
    }
}

impl fmt::Display for SnapshotAnchor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SnapshotAnchor(t={}, i={}, wall_time={})",
            self.timestamp.time, self.timestamp.increment, self.wall_time_secs
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::options::ReadConcernLevel;

    #[test]
    fn test_snapshot_anchor_ordering() {
        let t1 = SnapshotAnchor::new(Timestamp {
            time: 100,
            increment: 1,
        });
        let t2 = Timestamp {
            time: 100,
            increment: 2,
        };
        let t3 = Timestamp {
            time: 101,
            increment: 1,
        };

        assert!(!t1.is_after(&t2));
        assert!(!t1.is_after(&t3));

        let t4 = SnapshotAnchor::new(Timestamp {
            time: 101,
            increment: 2,
        });
        assert!(t4.is_after(&t1.timestamp()));
        assert!(t4.is_after(&t2));
    }

    #[test]
    fn test_snapshot_read_concern() {
        let ts = Timestamp {
            time: 1729900000,
            increment: 42,
        };
        let anchor = SnapshotAnchor::new(ts);
        let rc = anchor.to_read_concern();
        assert_eq!(rc.level, ReadConcernLevel::Snapshot);

        let doc = anchor.to_read_concern_doc();
        assert_eq!(doc.get_str("level").unwrap(), "snapshot");
        assert_eq!(doc.get_timestamp("atClusterTime").unwrap(), ts);
    }
}
