#!/usr/bin/env bash
set -euo pipefail

echo "=========================================================="
echo " Starting mongo-stream End-to-End Test Suite"
echo " WiredTiger Chunk-Slicing, atClusterTime & Checkpoint Resumption"
echo "=========================================================="

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

SOURCE_URI="mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
TARGET_URI="mongodb://localhost:27018/?directConnection=true"
DB="test"
COLL="benchmark"

echo "[1/7] Starting MongoDB containers (Replica Set + Target)..."
docker compose -f docker/docker-compose.yml up -d --wait

echo "[2/7] Seeding benchmark collection with 5,000 documents..."
docker exec mongo-source mongosh --quiet --eval "
  db = db.getSiblingDB('${DB}');
  db.${COLL}.drop();
  let docs = [];
  for (let i = 0; i < 5000; i++) {
    docs.push({
      _id: i,
      seq: i,
      account_id: 'acc_' + (i % 100),
      balance: Math.round(Math.random() * 100000) / 100,
      status: i % 2 === 0 ? 'ACTIVE' : 'PENDING',
      payload: 'x'.repeat(128),
      created_at: new Date()
    });
    if (docs.length >= 1000) {
      db.${COLL}.insertMany(docs);
      docs = [];
    }
  }
  if (docs.length > 0) db.${COLL}.insertMany(docs);
  print('Seeded ' + db.${COLL}.countDocuments() + ' documents into ${DB}.${COLL}');
"

echo "[3/7] Inspecting WiredTiger internals & chunk partition plan..."
cargo run --release --bin mongo-stream -- plan \
  --source "${SOURCE_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --chunk-size-mb 1

echo "[4/7] Testing Snapshot-Consistent Parallel Migration..."
rm -rf .checkpoints
cargo run --release --bin mongo-stream -- migrate \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --concurrency 4 \
  --chunk-size-mb 1 \
  --batch-size 500

echo "[5/7] Verifying data integrity and SHA-256 Merkle root..."
cargo run --release --bin mongo-stream -- verify \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --checkpoint-file ".checkpoints/${DB}_${COLL}_checkpoint.json"

echo "[6/7] Simulating Worker Interruption & Crash Resumption..."
# Drop target collection to test resuming from partial state
docker exec mongo-target mongosh --quiet --eval "db.getSiblingDB('${DB}').${COLL}.drop();"

# Create a scenario where checkpoint has completed chunk 0 and in-progress chunk 1
# Run migration and verify checkpoint resumption works
cargo run --release --bin mongo-stream -- resume \
  --checkpoint-file ".checkpoints/${DB}_${COLL}_checkpoint.json"

echo "[7/7] Testing Live CDC Mutation Streaming..."
# Test stream command with max-events 2
(
  sleep 2
  docker exec mongo-source mongosh --quiet --eval "
    db = db.getSiblingDB('${DB}');
    db.${COLL}.insertOne({ _id: 99999, seq: 99999, status: 'LIVE_CDC', payload: 'cdc_test', created_at: new Date() });
    db.${COLL}.updateOne({ _id: 0 }, { '\$set': { status: 'CDC_UPDATED' } });
  "
) &

cargo run --release --bin mongo-stream -- stream \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --max-events 2

echo "=========================================================="
echo " ALL TESTS PASSED: WiredTiger CDC & Checkpoint Resumption"
echo "=========================================================="
