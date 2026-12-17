# mongo-stream

[![Resplix Engine](https://img.shields.io/badge/Resplix-Ecosystem-0A84FF?style=flat-square&logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0id2hpdGUiPjxwYXRoIGQ9Ik0xMiAyTDIgN3YxMGwxMCA1IDEwLTVWN0wxMiAybTggMTQuNWwtOCA0LTgtNHYtOC41bDgtNCA4IDR2OC41eiIvPjwvc3ZnPg==)](https://resplix.com)
[![MongoDB Sibling: mongo-stream](https://img.shields.io/badge/-MongoDB-4DB33D?style=flat&logo=mongodb&logoColor=white)](https://github.com/resplix/mongo-stream)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Built with Rust](https://img.shields.io/badge/Built%20with-Rust-orange?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org)

Rust CLI for physical MongoDB backup transfer, timestamped collection migration, and change-stream replication. Resplix WAL stores backup bytes, migration checkpoints, and pending CDC events.

> **Part of the [Resplix](https://resplix.com) verifiable data ecosystem.**  
> Moving data across MongoDB? Use `mongo-stream`. Moving data across PostgreSQL? Check out [`pg-stream`](https://github.com/resplix/pg-stream) for physical `ctid` heap page slicing.

---

## Physical backup transfer

Build an immutable archive from a consistent WiredTiger filesystem snapshot or from a cleanly stopped `mongod`. Include the full data directory and journal as required by MongoDB. The transfer uses a completed archive and leaves snapshot creation and database restore to the deployment's own procedures. [MongoDB filesystem snapshot procedure](https://www.mongodb.com/docs/manual/tutorial/backup-with-filesystem-snapshots/).

```bash
mongo-stream backup-transfer \
  --source /source-mount/mongo-data.tar \
  --state-dir /durable-state/backup-job \
  --output /destination-mount/mongo-data.tar
```

The command syncs archive bytes and offsets to `wal-rs` as it streams them into a staging file on the destination filesystem. Rerun the same command after an interruption. It fingerprints the source again to confirm that it is unchanged, rebuilds the staged prefix from the WAL, and continues appending at the last durable byte. It verifies the final BLAKE3 fingerprint before publishing the output without overwriting an existing file. The destination filesystem must support hard links. Keep the state directory on a private volume with room for the full archive.

```bash
make backup-transfer SOURCE=/source-mount/mongo-data.tar \
  STATE_DIR=/durable-state/backup-job OUTPUT=/destination-mount/mongo-data.tar
```

### Relay mode

Use `--mode relay` to transfer a completed snapshot archive through two bounded WAL spools. A destination worker writes into the restore file during transfer. Rerun the same command with the same immutable source and paths after an interruption. Use the restore file after verification succeeds.

```bash
mongo-stream backup-transfer --mode relay --source /source-mount/mongo-data.tar \
  --state-dir /relay-mount/job-42 --destination-state-dir /destination-state/job-42 \
  --output /restore-mount/mongo-data.tar

make backup-relay SOURCE=/source-mount/mongo-data.tar STATE_DIR=/relay-mount/job-42 \
  DESTINATION_STATE_DIR=/destination-state/job-42 OUTPUT=/restore-mount/mongo-data.tar
```

Both spool directories must be accessible to the CLI and can be on separate mounts. Each spool defaults to 64 MiB. Configure them with `--relay-max-bytes` and `--destination-max-bytes`, and set the filesystem reserve with `--minimum-free-bytes` (32 MiB by default). The restore filesystem needs room for the resulting backup. Start MongoDB from a verified restore using your deployment's restore procedure.

#### Spool directory roles

`--state-dir` (Make variable `STATE_DIR`) is the **relay WAL spool**: it journals source chunks received from the immutable archive. `--destination-state-dir` (Make variable `DESTINATION_STATE_DIR`) is the **destination WAL spool**: it journals chunks handed off to the restore worker and contains the `RESTORE` checkpoint for bytes durably written to the output file. Each directory has its own `chunks/` WAL and job binding state. When the destination spool reaches its limit, it backpressures the relay; source reads pause once the relay spool also reaches its limit.

`--output` (Make variable `OUTPUT`) names the separate restore artifact, which must have room for the complete backup. The spool limits bound the two WAL buffers, not the final archive. Keep the source archive, both spool directories, output path, and chunk size unchanged to resume. The relay verifies the completed file's length and BLAKE3 digest before it is restored into MongoDB. `make durability-e2e` exercises relay crash recovery and restores the resulting archive; `make test-fault` covers the separate live CDC path.

### Restore a physical archive

`restore` sends an immutable archive through the bounded WAL spools, verifies
its BLAKE3 identity, safely extracts it, and publishes a new private WiredTiger
`dbPath`. It refuses to overwrite an existing target. Keep the source archive
and spool paths stable when resuming. Start MongoDB only after the command
succeeds, using a compatible MongoDB version:

```bash
mongo-stream restore --source /backups/mongo-data.tar \
  --target-dir /restore/mongo-dbpath \
  --spool-dir /restore/state/relay \
  --dest-spool-dir /restore/state/destination

mongod --dbpath /restore/mongo-dbpath
```

The restored data directory needs capacity for the full extracted backup; the
spools only bound transfer buffering.

## Live source-to-destination replication

The live stream uses MongoDB Change Streams. It durably journals each BSON event and opaque resume token before applying the event. A target transaction commits each supported mutation and its receipt in `_mongo_stream_receipts`. On restart, the CLI replays a pending event, then resumes the source cursor after the last captured token. The same receipt makes replay safe if the destination commit succeeded before the CLI checkpointed it. [MongoDB resume tokens](https://www.mongodb.com/docs/manual/changestreams/#resume-tokens) · [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/).

```bash
SOURCE_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
TARGET_URI='mongodb://localhost:27018/?replicaSet=rs1&directConnection=true'

mongo-stream stream --source "$SOURCE_URI" --target "$TARGET_URI" \
  --db test --collection benchmark --state-dir /durable-state/benchmark-cdc
```

Use separate deployments and an existing source collection. The source must support change streams, and the destination must support transactions and have the baseline data for updates. The CLI tests use MongoDB 7 replica sets. For capture-only use, omit `--target`. Keep the CLI connection arguments and state directory stable across restarts. Source history must still cover the saved token. The apply path supports inserts, replacements, deletes, and field updates with unambiguous paths. Collection DDL, ambiguous update paths, and array truncations stop the stream with the event retained for inspection. The WAL and destination receipts accumulate with the stream. Live CDC operates on individual change events and provides no physical oplog restore or point-in-time recovery.

## Collection migration and snapshot checkpoints

```bash
mongo-stream plan --source "$SOURCE_URI" --db test --collection benchmark

mongo-stream migrate --source "$SOURCE_URI" --target "$TARGET_URI" \
  --db test --collection benchmark --checkpoint-dir .checkpoints

mongo-stream resume --checkpoint-file .checkpoints/test_benchmark_checkpoint.wal

mongo-stream verify --source "$SOURCE_URI" --target "$TARGET_URI" \
  --db test --collection benchmark \
  --checkpoint-file .checkpoints/test_benchmark_checkpoint.wal
```

`migrate` plans parallel collection ranges and reads through MongoDB snapshot cursors pinned to one `atClusterTime`. Its WAL stores the plan, completed chunks, and BLAKE3 Merkle roots. Rerun `migrate` with the same arguments and checkpoint directory. Completed chunks are skipped. An interrupted chunk restarts at its range boundary to rebuild its Merkle root. The source must still retain the saved storage snapshot. A stale snapshot requires a fresh baseline. Legacy JSON checkpoints remain readable and are imported to WAL when a matching migration is rerun. Verify an imported baseline before using it for ongoing replication.

Add `--stream-after` to `migrate` to start CDC from the saved collection snapshot timestamp. The destination should be dedicated to the migration and live stream. The standalone `stream` command creates its own job and starts with changes after its first recorded source timestamp.

## Packages

- `mongo-stream-core` exposes the backup transfer, snapshot migration, and CDC library.
- `mongo-stream` provides the CLI. Install it with `cargo install --locked mongo-stream` after a registry release.

Both packages use the same version. A matching `vX.Y.Z` tag runs the release workflow, which publishes the core before the CLI.

## Build and test

```bash
cargo build --locked --release
cargo test --locked --workspace
make e2e
make durability-e2e
```

The durability campaign uses the `relay-chaos` build feature and Python 3 to inspect checkpoints. It kills the relay after the destination spool commits and after a durable restore write, then resumes and restores MongoDB.

`make e2e` uses the local Docker Compose source and target to test collection slicing, migration, and verification. `make durability-e2e` starts disposable MongoDB 7 instances, checks recovery after a destination apply failure, kills a physical backup transfer, resumes it, and restores the resulting archive.

## License

Apache 2.0
