# mongo-stream

**Verifiable Change Data Capture for MongoDB** — WiredTiger chunk-slicing, snapshot-consistent parallel exports, resume-token checkpoints, and Merkle integrity proofs. Written in Rust.

## What This Is

mongo-stream explores whether MongoDB's internal storage and replication primitives can be combined into a practical engine for large-scale backup, restore, and streaming workflows.

MongoDB already exposes WiredTiger storage internals, chunk ranges, change streams, and `atClusterTime` snapshots. The open question is whether those primitives can be composed into a faster, safer, more parallel data movement layer than the default collection-oriented dump model.

## Why It Exists

The immediate motivation is enterprise backup, restore, and data migration at multi-terabyte scale. Large MongoDB clusters tend to hit the same operational limits:

- `mongodump` parallelizes poorly across massive collections, often bottlenecking on sequential cursor scans over `_id`.
- Restoring multi-terabyte collections takes too long for realistic recovery time objectives (RTO).
- Memory overhead and pipeline congestion become visible under high-throughput exports.

mongo-stream is an attempt to build a cleaner primitive underneath that workflow: freeze a consistent snapshot using `atClusterTime`, partition a collection into safe document/chunk ranges, scan those partitions in parallel, and merge oplog-backed change streams where needed.

## Working Hypotheses

1. Document `_id` ranges or WiredTiger chunk splits serve as useful experimental partition hints.
2. `atClusterTime` snapshots provide the global consistency anchor.
3. Change streams and resume tokens form the correctness and incremental-update layer.

## Repository Layout

```text
mongo-stream/
├── Cargo.toml                    # Workspace manifest
├── rust-toolchain.toml
├── Makefile
├── README.md
├── docker/
│   └── docker-compose.yml        # Multi-node MongoDB replica set topology
├── crates/
│   ├── mongo-stream/             # CLI: migrate | stream | verify
│   ├── coordinator/              # Distributes shard plans to workers
│   ├── chunk/                    # Range splitter and WiredTiger boundary helpers
│   ├── shard/                    # Shard planner + atomic JSON checkpoints
│   ├── migrate/                  # Migrator, verifier, SHA-256 Merkle tree
│   ├── oplog/                    # Change stream decoder & resume token manager
│   └── snapshot/                 # atClusterTime snapshot anchor helpers
└── test/
    └── test-migration.sh         # End-to-end: snapshot → parallel scan → crash resume
```

## Key Design Decisions

| Decision | Rationale |
| --- | --- |
| Chunk / range slicing | Bypasses single-cursor bottlenecks; leverages collection stats and shard boundaries. |
| `atClusterTime` snapshots | Guarantees all parallel workers read from one consistent point in time. |
| Per-shard JSON checkpoints | Atomic write-then-rename lets a crash resume from the last batch instead of restarting. |
| SHA-256 Merkle tree | Tamper-evident batch proofs for distributed verification without re-reading source data. |
| Change streams + resume tokens | Native MongoDB mechanism for low-latency incremental CDC. |

## Quickstart

### Prerequisites

- Docker + Docker Compose
- Rust toolchain (stable, via [rustup](https://rustup.rs))
- MongoDB Tools / `mongosh`

### 1. Start infrastructure and the replica set

```bash
make db-start
```

### 2. Run the full pipeline

Executes snapshot planning, parallel range scans, a simulated crash/resume, and verification.

```bash
make e2e
```

### 3. Individual CLI commands

```bash
make migrate   # Chunk-sharded parallel migration
make verify    # Merkle and document-count verifier
make stream    # Connect to the change stream and stream live mutations
```

### 4. Cleanup

```bash
make db-reset  # Stop containers and purge volumes
```

## Research Questions

- How effectively can chunk ranges partition high-volume collections without skew?
- What is the impact of background compaction and document moves on active range scans?
- How much speedup is realistic versus a standard `mongodump` / `mongorestore` pipeline?
- How do resume tokens behave during network partitions across multi-node replica sets?

## License

MIT