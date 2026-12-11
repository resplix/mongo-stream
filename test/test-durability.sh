#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
bin="${MONGO_STREAM_BIN:-./target/debug/mongo-stream}"
work="$(mktemp -d)"
containers=()
job=
cleanup() {
  if [[ -n "$job" ]]; then
    kill "$job" 2>/dev/null || true
    wait "$job" 2>/dev/null || true
  fi
  if (("${#containers[@]}")); then
    docker rm -fv "${containers[@]}" >/dev/null 2>&1 || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

mongo() { docker exec "$1" mongosh --quiet --eval "$2"; }
ready() {
  for _ in {1..20}; do
    if mongo "$1" "$2" >/dev/null 2>&1; then return; fi
    sleep 1
  done
  docker logs --tail 20 "$1"
  return 1
}

for set_name in walsrc waldst; do
  id="$(docker run -d -p 127.0.0.1::27017 mongo:7.0 mongod --replSet "$set_name" --bind_ip_all)"
  containers+=("$id")
  ready "$id" 'db.adminCommand({ping:1})'
  mongo "$id" "rs.initiate({_id:'$set_name',members:[{_id:0,host:'localhost:27017'}]})"
  ready "$id" 'if (!db.hello().isWritablePrimary) quit(1)'
done
source_id="${containers[0]}"
target_id="${containers[1]}"
source_uri="mongodb://$(docker port "$source_id" 27017/tcp)/?directConnection=true&replicaSet=walsrc"
target_uri="mongodb://$(docker port "$target_id" 27017/tcp)/?directConnection=true&replicaSet=waldst"
endpoints=(--source "$source_uri" --target "$target_uri" --db test --collection items)

mongo "$source_id" 'db.items.insertMany([{_id:1,old:true},{_id:2},{_id:3,present:true}])'
"$bin" migrate "${endpoints[@]}" --checkpoint-dir "$work/snapshot" --batch-size 1
checkpoint="$work/snapshot/test_items_checkpoint.wal"
"$bin" resume --checkpoint-file "$checkpoint"
"$bin" verify "${endpoints[@]}" --checkpoint-file "$checkpoint"
"$bin" migrate "${endpoints[@]}" --checkpoint-dir "$work/snapshot"

stream() { timeout 45 "$bin" stream "${endpoints[@]}" --state-dir "$work/cdc" --max-events "$1"; }
stream 2 > "$work/stream.log" 2>&1 &
job=$!
for _ in {1..100}; do
  if grep -q 'CDC streaming active' "$work/stream.log"; then break; fi
  sleep 0.1
done
if ! grep -q 'CDC streaming active' "$work/stream.log"; then cat "$work/stream.log"; exit 1; fi
mongo "$source_id" 'db.items.insertOne({_id:4}); db.items.updateOne({_id:1},{$unset:{old:""},$set:{updated:true}});'
if ! wait "$job"; then cat "$work/stream.log"; exit 1; fi
job=
mongo "$target_id" 'if (!db.items.findOne({_id:4}) || !db.items.findOne({_id:1,old:{$exists:false},updated:true})) quit(1);'

# Force a target error after source capture. Restore the baseline and replay the pending event.
mongo "$target_id" 'db.items.deleteOne({_id:3})'
mongo "$source_id" 'db.items.updateOne({_id:3},{$set:{replayed:true}})'
if stream 1 > "$work/gap.log" 2>&1; then cat "$work/gap.log"; exit 1; fi
grep 'update target is missing' "$work/gap.log"
mongo "$target_id" 'db.items.insertOne({_id:3,present:true})'
stream 1 > "$work/replay.log" 2>&1
cat "$work/replay.log"
if grep -F "panicked at" "$work/stream.log" "$work/gap.log" "$work/replay.log"; then exit 1; fi
mongo "$target_id" 'if (!db.items.findOne({_id:3,replayed:true}) || db.getCollection("_mongo_stream_receipts").countDocuments() !== 3) quit(1);'

docker stop "$source_id" >/dev/null
docker cp "$source_id:/data/db/." - > "$work/source.tar"
transfer=(backup-transfer --source "$work/source.tar" --state-dir "$work/backup" --output "$work/dest.tar")
"$bin" "${transfer[@]}" > "$work/transfer.log" 2>&1 &
job=$!
for _ in {1..400}; do
  if grep -q 'Transferring backup archive' "$work/transfer.log"; then break; fi
  sleep 0.025
done
if ! grep -q 'Transferring backup archive' "$work/transfer.log"; then cat "$work/transfer.log"; exit 1; fi
for _ in {1..100}; do
  partial=("$work"/.mongo-stream-*.partial)
  if [[ -s "${partial[0]}" ]]; then break; fi
  sleep 0.01
done
[[ -s "${partial[0]}" ]]
kill -KILL "$job"
wait "$job" 2>/dev/null || true
job=
test ! -e "$work/dest.tar"
if ! "$bin" "${transfer[@]}" > "$work/recovery.log" 2>&1; then cat "$work/recovery.log"; exit 1; fi
grep -E 'Transferring backup archive.*offset=[1-9][0-9]*' "$work/recovery.log"
cmp "$work/source.tar" "$work/dest.tar"
relay=(backup-transfer --mode relay --source "$work/source.tar"
  --state-dir "$work/relay" --destination-state-dir "$work/destination"
  --output "$work/relayed.tar" --relay-max-bytes 2097232 --destination-max-bytes 2097232)
mkfifo "$work/relay-gate"
exec {gate}<>"$work/relay-gate"
for phase in relay_after_receive relay_after_restore_write; do
  MONGO_STREAM_RELAY_BARRIER="$phase" "$bin" "${relay[@]}" <&"$gate" > "$work/$phase.log" 2>&1 &
  job=$!
  for _ in {1..300}; do
    if grep -qx "barrier=$phase" "$work/$phase.log"; then break; fi
    if ! kill -0 "$job" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if ! grep -qx "barrier=$phase" "$work/$phase.log"; then cat "$work/$phase.log"; exit 1; fi
  kill -KILL "$job"
  status=0
  wait "$job" 2>/dev/null || status=$?
  job=
  [[ "$status" == 137 ]]
  python3 - "$work" "$phase" <<'PYTHON'
from pathlib import Path
import struct
import sys

work = Path(sys.argv[1])
phase = sys.argv[2]

def watermark(path):
    return struct.unpack_from("<Q", path.read_bytes(), 8)[0]

assert watermark(work / "destination/chunks/MANIFEST") >= 1024 * 1024
assert watermark(work / "destination/RESTORE") == 0
assert (work / "relayed.tar").stat().st_size == (0 if phase == "relay_after_receive" else 1024 * 1024)
for spool in ("relay", "destination"):
    assert sum(path.stat().st_size for path in (work / spool / "chunks").glob("seg-*.wal")) <= 2097232
PYTHON
done
exec {gate}>&-
"$bin" "${relay[@]}"
"$bin" "${relay[@]}"
cmp "$work/source.tar" "$work/relayed.tar"
restored="$(docker create mongo:7.0 mongod --bind_ip_all)"
containers+=("$restored")
docker cp - "$restored:/data/db" < "$work/relayed.tar"
docker start "$restored" >/dev/null
ready "$restored" 'if (!db.items.findOne({_id:3,replayed:true}) || db.items.countDocuments() !== 4) quit(1);'
echo 'Verified snapshot, CDC restart and replay, interrupted archive transfer, and MongoDB restore after both relay process kills.'
