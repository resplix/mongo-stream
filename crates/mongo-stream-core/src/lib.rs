//! Physical backup transfer, snapshot migration, and change-stream replication for MongoDB.

mod backup;
mod chunk;
mod coordinator;
pub mod dataset;
mod migrate;
pub mod oplog;
pub mod seeder;
mod shard;
mod snapshot;
mod state;

pub use backup::transfer as transfer_backup;
pub use chunk::{ChunkError, ChunkPlan, ChunkRange, WiredTigerStats, plan_chunks};
pub use coordinator::cdc::{Config as CdcConfig, run as run_cdc};
pub use coordinator::{Coordinator, CoordinatorConfig, CoordinatorError};
pub use migrate::{MigrateError, MigrationVerifier, VerificationReport};
pub use shard::{
    CheckpointError, CheckpointManager, ChunkCheckpoint, ChunkStatus, MigrationCheckpoint,
    MigrationStatus, read_checkpoint,
};
pub use snapshot::{SnapshotAnchor, SnapshotError};
