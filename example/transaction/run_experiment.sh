#!/bin/bash

# run_experiment.sh
# Usage: ./run_experiment.sh [SHARD_NUM] [NODE_PER_SHARD] [BASE_PORT] [ACCOUNT_NUM] [DURATION_SEC]

SHARD_NUM=${1:-2}
NODE_PER_SHARD=${2:-3}
BASE_PORT=${3:-8100}
ACCOUNT_NUM=${4:-10}
DURATION_SEC=${5:-60}

BUILD_DIR=$(pwd)
RUNTIME_DIR="${BUILD_DIR}/runtime"
ADDRESS=$(hostname -i | awk "{print \$1}")

# Cleanup
echo "Cleaning up..."
killall -9 transaction_server 2>/dev/null
killall -9 transaction_client 2>/dev/null
sleep 5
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
        CONF+="${ADDRESS}:${PORT}:0"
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
            -port=${PORT} -ip=${ADDRESS} \
            -conf="${SHARD_CONF}" \
            -enable_ec=false -peer_conf="${SHARD_CONFS[$SHARD_NAME]}" \
            -all_conf="${ALL_CONF}" \
            -initial_account_num=${ACCOUNT_NUM} \
            -data_path=./data \
            -group=${SHARD_NAME} \
             > log.txt 2>&1 &
        
        disown

        cd "$RUNTIME_DIR"
    done
done

echo "Waiting for 25s for leader election..."
sleep 25

echo "=== Experiment Started ==="
echo "Shards: $SHARD_NUM"
echo "Nodes/Shard: $NODE_PER_SHARD"
echo "Accounts/Shard: $ACCOUNT_NUM"
echo "Running Duration: ${DURATION_SEC}s"

CLIENT_PIDS=()

echo "Starting Client..."

# Launching a single client instance that routes to all shards
nohup ${BUILD_DIR}/transaction_client \
    -all_conf="${ALL_CONF}" \
    -thread_num=50 \
    -think_time_us=50 \
    -use_bthread=false \
    -account_num=${ACCOUNT_NUM} \
    -shard_num=${SHARD_NUM} \
    -timeout_ms=3000 \
    > ${BUILD_DIR}/client_transparent.log 2>&1 &

CLIENT_PIDS+=($!)

echo "Client running. Waiting for ${DURATION_SEC} seconds..."
sleep ${DURATION_SEC}

echo "Stopping clients..."
killall -SIGINT transaction_client
sleep 2
killall -9 transaction_client 2>/dev/null
sleep 5

echo "Experiment Completed. Check client_transparent.log for TPS metrics."
grep "at tps=" ${BUILD_DIR}/client_transparent.log | tail -n 20

STATS_LOG="${BUILD_DIR}/server_stats.log"
rm -f "$STATS_LOG"
echo "Collecting server statistics into ${STATS_LOG}..."

# Loop through all node log files to aggregate stats
for log_file in ${RUNTIME_DIR}/*/log.txt; do
    # Extract node name from path (e.g., Shard1_node0)
    node_name=$(basename $(dirname "$log_file"))
    
    # Grep stats, prepend node name, and append to the stats log
    grep "Server Stat:" "$log_file" | sed "s/^/[${node_name}] /" >> "$STATS_LOG"
done

echo "=== Server Handling Statistics (Sample from ${STATS_LOG}) ==="
tail -n 20 "$STATS_LOG"

exit 0
