#!/bin/bash
# ==============================================================================
# TShard-RAFT Single-Machine Local Experiment Runner
#
# Usage:  bash run_local.sh [shard_num] [nodes_per_shard] [duration_sec]
# Example: bash run_local.sh 3 3 30
#
# This script starts all servers + client on 127.0.0.1 for local testing.
# For multi-machine experiments, use the scripts/ directory.
# ==============================================================================
set -euo pipefail

SHARD_NUM="${1:-3}"
NODE_PER_SHARD="${2:-3}"
DURATION_SEC="${3:-30}"
BASE_PORT=8100
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${SCRIPT_DIR}/build/benchmark"
TOOLS_DIR="${SCRIPT_DIR}/build/tools"

echo "=== TShard-RAFT Local Experiment ==="
echo "    Shards: $SHARD_NUM, Nodes/Shard: $NODE_PER_SHARD, Duration: ${DURATION_SEC}s"

# Clean
killall -9 transaction_server 2>/dev/null || true
killall -9 transaction_client 2>/dev/null || true
sleep 1
rm -rf /tmp/teeshard_runtime
mkdir -p /tmp/teeshard_runtime

# Generate config
declare -A SHARD_CONFS
for (( s=1; s<=SHARD_NUM; s++ )); do
    SHARD_NAME="Shard${s}"
    CONF=""
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        PORT=$((BASE_PORT + (s-1)*100 + n))
        [ $n -gt 0 ] && CONF+=","
        CONF+="127.0.0.1:${PORT}:0"
    done
    SHARD_CONFS[$SHARD_NAME]=$CONF
done

ALL_CONF=""
for s in $(seq 1 $SHARD_NUM); do
    [ $s -gt 1 ] && ALL_CONF+=";"
    ALL_CONF+="Shard${s}:${SHARD_CONFS[Shard${s}]}"
done
echo "ALL_CONF=$ALL_CONF"

# Start servers
echo "Starting servers..."
for (( n=0; n<NODE_PER_SHARD; n++ )); do
    for (( s=1; s<=SHARD_NUM; s++ )); do
        PORT=$((BASE_PORT + (s-1)*100 + n))
        NODE_DIR="/tmp/teeshard_runtime/Shard${s}_node${n}"
        mkdir -p "$NODE_DIR"
        cd "$NODE_DIR"
        nohup "${BUILD_DIR}/transaction_server" \
            -port=${PORT} -ip=127.0.0.1 \
            -group="Shard${s}" \
            -conf="${SHARD_CONFS[Shard${s}]}" \
            -all_conf="${ALL_CONF}" \
            -block_interval=10 \
            -max_items_per_block=100 \
            -data_path=./data \
            -initial_account_num=1000 \
            -election_timeout_ms=5000 \
            -minloglevel=0 -v=0 \
            > server.log 2>&1 &
        echo "  Shard${s}_node${n} :${PORT} pid=$!"
    done
done

echo "Waiting for leader election (5s)..."
sleep 5

# Start client
echo "Starting benchmark client..."
cd /tmp/teeshard_runtime
nohup "${BUILD_DIR}/transaction_client" \
    -all_conf="${ALL_CONF}" \
    -shard_num=${SHARD_NUM} \
    -account_num=1000 \
    -thread_num=50 \
    -cross_shard_ratio=50 \
    -timeout_ms=10000 \
    -target_qps=1000 \
    -warmup_s=5 \
    > client.log 2>&1 &
CLIENT_PID=$!

echo "Running ${DURATION_SEC}s... (Client PID=$CLIENT_PID)"
for (( i=1; i<=DURATION_SEC; i++ )); do
    echo -ne "  $i/${DURATION_SEC}s\r"
    sleep 1
done
echo ""

# Stop
kill -15 $CLIENT_PID 2>/dev/null || true
sleep 2
killall -9 transaction_server 2>/dev/null || true
killall -9 transaction_client 2>/dev/null || true

echo "=== Done ==="
echo ""
echo "--- Server logs ---"
for (( s=1; s<=SHARD_NUM; s++ )); do
  for (( n=0; n<NODE_PER_SHARD; n++ )); do
    log="/tmp/teeshard_runtime/Shard${s}_node${n}/server.log"
    if [ -f "$log" ]; then
      lines=$(wc -l < "$log")
      echo "  Shard${s}_node${n}: ${lines} lines"
    else
      echo "  Shard${s}_node${n}: MISSING"
    fi
  done
done
echo ""
echo "--- Client output (last 20 lines) ---"
tail -20 /tmp/teeshard_runtime/client.log 2>/dev/null || echo "  (no client log)"
echo ""
echo "Full logs: /tmp/teeshard_runtime/"
