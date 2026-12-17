#!/usr/bin/env bash
set -euo pipefail

export LATTICE_STORAGE_BACKEND=s3
export LATTICE_S3_ENDPOINT=http://127.0.0.1:9000
export LATTICE_S3_BUCKET=lattice-lake
export LATTICE_S3_ACCESS_KEY=test
export LATTICE_S3_SECRET_KEY=test

RUN_DIR="/tmp/lattice_sigkill_chaos"
rm -rf "$RUN_DIR" && mkdir -p "$RUN_DIR"

RECON_PID=""
WORKER_PID=""
LOAD_PID=""

cleanup() {
    [ -n "$LOAD_PID" ] && kill -TERM "$LOAD_PID" 2>/dev/null || true
    [ -n "$WORKER_PID" ] && kill -TERM "$WORKER_PID" 2>/dev/null || true
    [ -n "$RECON_PID" ] && kill -TERM "$RECON_PID" 2>/dev/null || true
}
trap cleanup EXIT

get_shredded() {
    local out
    out=$(curl -sf http://127.0.0.1:9101/metrics 2>/dev/null || true)
    if [ -z "$out" ]; then
        echo 0
    else
        printf "%s\n" "$out" | awk '/^lattice_events_shredded_total([[:space:]]|\{)/ {sum += $NF} END {printf "%d\n", sum+0}'
    fi
}

echo "=== 1. Resetting Docker stack, S3 bucket, and Kafka topics ==="
docker.exe compose down -v
docker.exe compose up -d

echo "Waiting for S3Mock (:9000)..."
for i in $(seq 1 30); do
    if curl -s -o /dev/null -X PUT http://127.0.0.1:9000/lattice-lake; then
        break
    fi
    sleep 1
done

echo "Waiting for Redpanda & creating topics..."
TOPICS_READY=0
for i in $(seq 1 30); do
    if docker.exe exec lattice_lake-redpanda-0-1 rpk topic create json_stream_1 lls_commits llq_quarantine llq_dlq >/dev/null 2>&1; then
        TOPICS_READY=1
        break
    fi
    sleep 1
done
if [ "$TOPICS_READY" -ne 1 ]; then
    echo "ERROR: Redpanda did not become ready in time."
    docker.exe compose ps
    exit 1
fi

echo "=== 2. Starting reconciler (:9102) and worker (:9101) ==="
./target/release/reconciler > "$RUN_DIR/reconciler.log" 2>&1 &
RECON_PID=$!
./target/release/worker > "$RUN_DIR/worker_1.log" 2>&1 &
WORKER_PID=$!

for i in $(seq 1 40); do
    if curl -sf http://127.0.0.1:9101/metrics >/dev/null && curl -sf http://127.0.0.1:9102/metrics >/dev/null; then
        break
    fi
    sleep 0.5
done

echo "=== 3. Firing 30k-event load_gen and waiting for mid-stream ingestion ==="
./target/release/load_gen > "$RUN_DIR/load_gen.log" 2>&1 &
LOAD_PID=$!

KILLED=0
SHREDDED=0
for i in $(seq 1 240); do
    SHREDDED=$(get_shredded)
    if [ $((i % 12)) -eq 0 ]; then
        echo "  [pre-kill] worker shredded=$SHREDDED rows..."
    fi
    if [ "$SHREDDED" -ge 1000 ]; then
        echo ">>> Injecting hard SIGKILL into worker (PID=$WORKER_PID) at shredded=$SHREDDED rows!"
        kill -9 "$WORKER_PID"
        wait "$WORKER_PID" 2>/dev/null || true
        WORKER_PID=""
        KILLED=1
        break
    fi
    sleep 0.25
done

if [ "$KILLED" -ne 1 ]; then
    echo "ERROR: Worker never crossed 1000 rows before timeout (last=$SHREDDED)."
    exit 1
fi

sleep 1
echo "=== 4. Restarting worker (recovery instance) ==="
./target/release/worker > "$RUN_DIR/worker_2.log" 2>&1 &
WORKER_PID=$!

wait "$LOAD_PID"
LOAD_PID=""
echo "load_gen finished. Waiting for recovered worker + reconciler to drain..."

LAST_COUNT=-1
STABLE_TICKS=0
for i in $(seq 1 300); do
    CURR=$(get_shredded)
    if [ $((i % 5)) -eq 0 ]; then
        echo "  [recovery] worker_2 shredded=$CURR rows..."
    fi
    if [ "$CURR" -gt 0 ] && [ "$CURR" -eq "$LAST_COUNT" ]; then
        STABLE_TICKS=$((STABLE_TICKS + 1))
        if [ "$STABLE_TICKS" -ge 6 ]; then
            echo "Recovered worker stabilized at shredded=$CURR rows."
            break
        fi
    else
        STABLE_TICKS=0
        LAST_COUNT=$CURR
    fi
    sleep 1
done

sleep 3
kill -TERM "$WORKER_PID" 2>/dev/null || true
wait "$WORKER_PID" 2>/dev/null || true
WORKER_PID=""
kill -TERM "$RECON_PID" 2>/dev/null || true
wait "$RECON_PID" 2>/dev/null || true
RECON_PID=""

echo "=== 5. Running compactor & query_engine verification ==="
./target/release/compactor | tee "$RUN_DIR/compactor.log"
./target/release/query_engine | tee "$RUN_DIR/query.log"

if grep -qE "\| 30000[[:space:]]+\| 1[[:space:]]+\| 30000[[:space:]]+\|" "$RUN_DIR/query.log"; then
    echo "✅ SIGKILL CHAOS TEST PASSED: 30,000 / 30,000 unique rows recovered with zero data loss!"
else
    echo "❌ SIGKILL CHAOS TEST FAILED: Expected 30000 valid_ids (1..30000)."
    exit 1
fi
