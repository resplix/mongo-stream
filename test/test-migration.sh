#!/usr/bin/env bash
set -euo pipefail

echo "=========================================================="
echo " Starting mongo-stream End-to-End Test Suite"
echo " WiredTiger Chunk-Slicing, atClusterTime & Checkpoint Resumption"
echo "=========================================================="

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

BIN="${MONGO_STREAM_BIN:-./target/release/mongo-stream}"
STATE_DIR="$(mktemp -d)"
trap 'rm -rf "$STATE_DIR"' EXIT
SOURCE_URI="mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
TARGET_URI="mongodb://localhost:27018/?directConnection=true"
DB="test"
COLL="benchmark"

echo "[1/7] Ensuring MongoDB containers and release binary are ready..."
if [[ -z "${MONGO_STREAM_BIN:-}" ]]; then
  cargo build --release --locked
fi
docker compose -f docker/docker-compose.yml up -d --wait

echo "[2/7] Seeding benchmark collection with 5,000 documents..."
docker exec mongo-target mongosh --quiet --eval "db.getSiblingDB('${DB}').${COLL}.drop();"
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
"$BIN" plan \
  --source "${SOURCE_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --chunk-size-mb 1

echo "[4/7] Testing Snapshot-Consistent Parallel Migration..."
"$BIN" migrate \
  --checkpoint-dir "$STATE_DIR" \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --concurrency 4 \
  --chunk-size-mb 1 \
  --batch-size 500

echo "[5/7] Verifying data integrity and BLAKE3 Merkle root..."
"$BIN" verify \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --checkpoint-file "$STATE_DIR/${DB}_${COLL}_checkpoint.wal"

echo "[6/7] Simulating Worker Interruption (SIGKILL mid-migration) & Crash Resumption..."
RESUME_COLL="resumption_test"
docker exec mongo-source mongosh --quiet --eval "
  db = db.getSiblingDB('${DB}');
  db.${RESUME_COLL}.drop();
  let docs = [];
  for (let i = 0; i < 8000; i++) {
    docs.push({
      _id: i,
      seq: i,
      payload: 'y'.repeat(256),
      created_at: new Date()
    });
    if (docs.length >= 1000) {
      db.${RESUME_COLL}.insertMany(docs);
      docs = [];
    }
  }
  if (docs.length > 0) db.${RESUME_COLL}.insertMany(docs);
  print('Seeded ' + db.${RESUME_COLL}.countDocuments() + ' documents into ${DB}.${RESUME_COLL}');
"
docker exec mongo-target mongosh --quiet --eval "db.getSiblingDB('${DB}').${RESUME_COLL}.drop();"

# Start migration in background and kill mid-transfer to simulate unexpected node crash
"$BIN" migrate \
  --checkpoint-dir "$STATE_DIR" \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${RESUME_COLL}" \
  --concurrency 1 \
  --chunk-size-mb 1 \
  --batch-size 200 &
MIGRATE_PID=$!

for attempt in {1..100}; do
  [[ ! -f "$STATE_DIR/${DB}_${RESUME_COLL}_checkpoint.wal/MANIFEST" ]] || break
  sleep 0.05
done
echo "Simulating sudden process crash (kill -9 ${MIGRATE_PID})..."
kill -9 ${MIGRATE_PID} 2>/dev/null || true
wait ${MIGRATE_PID} 2>/dev/null || true

echo "Inspecting persisted checkpoint after crash:"
"$BIN" resume --checkpoint-file "$STATE_DIR/${DB}_${RESUME_COLL}_checkpoint.wal"

echo "Restarting migration (resuming from checkpoint)..."
"$BIN" migrate \
  --checkpoint-dir "$STATE_DIR" \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${RESUME_COLL}" \
  --concurrency 4 \
  --chunk-size-mb 1 \
  --batch-size 500

echo "Verifying resumed migration integrity..."
"$BIN" verify \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${RESUME_COLL}" \
  --checkpoint-file "$STATE_DIR/${DB}_${RESUME_COLL}_checkpoint.wal"

echo "[7/7] Testing Live CDC Mutation Streaming..."
(
  sleep 2
  docker exec mongo-source mongosh --quiet --eval "
    db = db.getSiblingDB('${DB}');
    db.${COLL}.insertOne({ _id: 88888, seq: 88888, status: 'LIVE_CDC_2', payload: 'cdc_test_2', created_at: new Date() });
    db.${COLL}.updateOne({ _id: 1 }, { '\$set': { status: 'CDC_UPDATED_2' } });
  "
) &

"$BIN" stream \
  --source "${SOURCE_URI}" \
  --target "${TARGET_URI}" \
  --db "${DB}" \
  --collection "${COLL}" \
  --state-dir "$STATE_DIR/cdc" \
  --max-events 2

docker exec mongo-target mongosh --quiet --eval "
  const docs = db.getSiblingDB('${DB}').${COLL};
  if (!docs.findOne({ _id: 88888, status: 'LIVE_CDC_2' })) quit(1);
  if (!docs.findOne({ _id: 1, status: 'CDC_UPDATED_2' })) quit(1);
"

echo "=========================================================="
echo " ALL TESTS PASSED: WiredTiger CDC & Checkpoint Resumption"
echo "=========================================================="
