#!/bin/bash

# run_experiment.sh
# Usage: ./run_experiment.sh [SHARD_NUM] [NODE_PER_SHARD] [BASE_PORT] [ACCOUNT_NUM] [TX_COUNT]

SHARD_NUM=${1:-2}
NODE_PER_SHARD=${2:-3}
BASE_PORT=${3:-8100}
ACCOUNT_NUM=${4:-10}
TX_COUNT=${5:-20}

BUILD_DIR=$(pwd)
RUNTIME_DIR="${BUILD_DIR}/runtime"

# Cleanup
echo "Cleaning up..."
killall -9 transaction_server 2>/dev/null
rm -rf "$RUNTIME_DIR"
mkdir -p "$RUNTIME_DIR"

# Generate Configurations
declare -A SHARD_CONFS

# Format: IP:PORT:0
echo "Generating configurations..."
for (( s=1; s<=SHARD_NUM; s++ )); do
    SHARD_NAME="Shard${s}"
    CONF=""
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        PORT=$((BASE_PORT + (s-1)*100 + n))
        if [ $n -gt 0 ]; then CONF+=","; fi
        CONF+="127.0.0.1:${PORT}:0"
    done
    SHARD_CONFS[$SHARD_NAME]=$CONF
    echo "  $SHARD_NAME: $CONF"
done

# Build all_conf string: Shard1:conf;Shard2:conf...
ALL_CONF=""
for s in "${!SHARD_CONFS[@]}"; do
    if [ -n "$ALL_CONF" ]; then ALL_CONF+=";"; fi
    ALL_CONF+="${s}:${SHARD_CONFS[$s]}"
done
echo "Global Config: $ALL_CONF"

# Start Nodes
echo "Starting nodes..."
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
            -port=${PORT} \
            -conf="${SHARD_CONF}" \
            -peer_conf="${SHARD_CONFS[Shard1]}" \
            -all_conf="${ALL_CONF}" \
            -initial_account_num=${ACCOUNT_NUM} \
            -data_path=./data \
            -group=${SHARD_NAME} \
             > log.txt 2>&1 &
        
        disown

        cd "$RUNTIME_DIR"
    done
done

echo "Waiting for 10s for leader election..."
sleep 10

echo "=== Experiment Started ==="
echo "Shards: $SHARD_NUM"
echo "Nodes/Shard: $NODE_PER_SHARD"
echo "Accounts/Shard: $ACCOUNT_NUM"
echo "Total Transactions: $TX_COUNT"

START_TS=$(date +%s%3N)
echo "Start Timestamp: $START_TS"

CLIENT_PIDS=()

for (( i=1; i<=TX_COUNT; i++ )); do
    # Pick Random Sender Shard
    S_ID=$((1 + RANDOM % SHARD_NUM))
    S_SHARD="Shard${S_ID}"
    S_CONF="${SHARD_CONFS[$S_SHARD]}"
    
    # Pick Random Sender Account
    if [ "$ACCOUNT_NUM" -gt 0 ]; then
       S_ACC="User$((RANDOM % ACCOUNT_NUM))"
    else
       S_ACC="A"
    fi
    
    # Pick Random Receiver
    R_ID=$((1 + RANDOM % SHARD_NUM))
    R_SHARD="Shard${R_ID}"
    
    if [ "$ACCOUNT_NUM" -gt 0 ]; then
       R_ACC="User$((RANDOM % ACCOUNT_NUM))"
    else
       R_ACC="B"
    fi
    
    ${BUILD_DIR}/transaction_client \
        -conf="${S_CONF}" \
        -group="${S_SHARD}" \
        -sender="${S_ACC}" \
        -receiver="${R_ACC}" \
        -amount=1 \
        -receiver_shard="${R_SHARD}" > /dev/null 2>&1 &
        
    CLIENT_PIDS+=($!)
done

echo "Waiting for clients to finish submission..."
for pid in "${CLIENT_PIDS[@]}"; do
    wait $pid
done

END_TS=$(date +%s%3N)
echo "End Timestamp: $END_TS"

echo "All transactions submitted. Waiting final processing time..."
sleep 3

DURATION=$((END_TS - START_TS))
echo "Submission Duration: ${DURATION}ms"

if [ $DURATION -gt 0 ]; then
    TPS=$(awk "BEGIN {print ($TX_COUNT * 1000) / $DURATION}")
    echo "Approx Submission Throughput: $TPS tx/s"
fi

echo "Experiment Completed."
echo "To clean up: pkill -f transaction_server"
exit 0
