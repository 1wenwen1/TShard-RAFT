#!/bin/bash

# test_robustness.sh
# Usage: ./test_robustness.sh [SHARD_NUM] [NODE_PER_SHARD] [BASE_PORT] [ACCOUNT_NUM] [DURATION_SEC]

# Use 5 nodes to have better quorum reliability (3/5 active needed)
SHARD_NUM=${1:-1}
NODE_PER_SHARD=${2:-5} 
BASE_PORT=${3:-8100}
ACCOUNT_NUM=${4:-10}
DURATION_SEC=${5:-60}

# Paths
BUILD_DIR=$(pwd)
RUNTIME_DIR="${BUILD_DIR}/runtime_robust"

echo "Using Runtime Directory: ${RUNTIME_DIR}"
mkdir -p "${RUNTIME_DIR}"

ADDRESS=$(hostname -I | awk '{for(i=1;i<=NF;i++) if($i !~ /:/) {print $i; exit}}')

# Cleanup
echo "Cleaning up old processes..."
killall -9 transaction_server 2>/dev/null
killall -9 transaction_client 2>/dev/null
sleep 3
rm -rf "$RUNTIME_DIR"
mkdir -p "$RUNTIME_DIR"

# --- 1. Generate Configurations ---
declare -A SHARD_CONFS
# Format: IP:PORT:0
echo "Generating configurations..."
for (( s=1; s<=SHARD_NUM; s++ )); do
    SHARD_NAME="Shard${s}"
    CONF=""
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        PORT=$((BASE_PORT + (s-1)*100 + n))
        if [ $n -gt 0 ]; then CONF+=","; fi
        CONF+="${ADDRESS}:${PORT}:0"
    done
    SHARD_CONFS[$SHARD_NAME]=$CONF
    echo "  $SHARD_NAME: $CONF"
done

# Build all_conf string
ALL_CONF=""
for s in "${!SHARD_CONFS[@]}"; do
    if [ -n "$ALL_CONF" ]; then ALL_CONF+=";"; fi
    ALL_CONF+="${s}:${SHARD_CONFS[$s]}"
done

# --- 2. Start Nodes ---
echo "Starting nodes..."
declare -A NODE_PIDS

for (( s=1; s<=SHARD_NUM; s++ )); do
    SHARD_NAME="Shard${s}"
    SHARD_CONF="${SHARD_CONFS[$SHARD_NAME]}"
    
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        PORT=$((BASE_PORT + (s-1)*100 + n))
        NODE_DIR="${RUNTIME_DIR}/${SHARD_NAME}_node${n}"
        mkdir -p "$NODE_DIR"
        
        echo "  Starting $SHARD_NAME Node $n on port $PORT"
        
        cd "$NODE_DIR"
        
        nohup ${BUILD_DIR}/transaction_server \
            -port=${PORT} -ip=${ADDRESS} \
            -conf="${SHARD_CONF}" \
            -enable_ec=false -peer_conf="${SHARD_CONFS[$SHARD_NAME]}" \
            -all_conf="${ALL_CONF}" \
            -initial_account_num=${ACCOUNT_NUM} \
            -data_path=./data \
            -group=${SHARD_NAME} \
            -minloglevel=2 -bthread_concurrency=100 \
             > log.txt 2>&1 &
        
        NODE_PIDS["${SHARD_NAME}_node${n}"]=$!
        disown

        cd "$RUNTIME_DIR"
    done
done

echo "Waiting for 20s for leader election..."
sleep 20

# --- 3. Start Client ---
echo "=== Robustness Test Started ==="
echo "Shards: $SHARD_NUM"
echo "Nodes/Shard: $NODE_PER_SHARD"
echo "Running Duration: ${DURATION_SEC}s"

# Use moderate load for stability check
CLIENT_LOG="${RUNTIME_DIR}/client_robust.log"
nohup ${BUILD_DIR}/transaction_client \
    -all_conf="${ALL_CONF}" \
    -thread_num=20 \
    -think_time_us=5000 \
    -use_bthread=true \
    -account_num=${ACCOUNT_NUM} \
    -shard_num=${SHARD_NUM} \
    -timeout_ms=3000 \
    > "${CLIENT_LOG}" 2>&1 &

CLIENT_PID=$!

echo "Client running with PID $CLIENT_PID. Logs at $CLIENT_LOG"

# --- 4. Chaos Injection: Kill Leader ---
# Wait for some transactions to flow
sleep 15
echo ">>> Checking for Leader..."

# Simple heuristic to find leader based on log activity (In-QPS > 0)
LEADER_NODE=""
LEADER_PID=""

for key in "${!NODE_PIDS[@]}"; do
    pid=${NODE_PIDS[$key]}
    # Check last 50 lines of log for "In-QPS" being non-zero
    node_dir="${RUNTIME_DIR}/${key}"
    if grep -q "In-QPS=[1-9]" "$node_dir/log.txt"; then
        echo "Found Active Leader Candidate: $key (PID: $pid)"
        LEADER_NODE=$key
        LEADER_PID=$pid
        # Pick the first one found
        break
    fi
done

if [ -z "$LEADER_PID" ]; then
    echo "WARNING: Could not identify leader automatically. Picking Node2 arbitrarily."
    LEADER_NODE="Shard1_node2"
    LEADER_PID=${NODE_PIDS["Shard1_node2"]}
fi

echo "!!! KILLING LEADER: $LEADER_NODE (PID: $LEADER_PID) !!!"
kill -9 $LEADER_PID

echo "Leader killed. Monitoring client recovery..."
sleep 20

# --- 5. Report & Cleanup ---
echo "Stopping clients..."
killall -SIGINT transaction_client
sleep 2
killall -9 transaction_client 2>/dev/null
    
echo "Stopping servers..."
killall -9 transaction_server 2>/dev/null

echo "=== Test Result Analysis ==="
echo "Client TPS around kill time:"
# Show the log around the time when TPS drops and recovers
grep "at tps=" "${CLIENT_LOG}" | tail -n 30

echo "Did we see timeouts?"
grep "Reached timeout" "${CLIENT_LOG}" | head -n 5

echo "Did we see Leader Change logs in followers?"
grep -r "Leader start" "${RUNTIME_DIR}" | grep -v "${LEADER_NODE}"

echo "Done."
exit 0
