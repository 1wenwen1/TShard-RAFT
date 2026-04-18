#!/bin/bash
SHARD_NUM=${1:-3}
NODE_PER_SHARD=${2:-3}
BASE_PORT=${3:-8100}
ACCOUNT_NUM=${4:-10}
DURATION_SEC=${5:-60}

# === Performance Tuning Parameters ===
# You can override these via environment variables or edit them here.

# Server Parameters
SERVER_CONCURRENCY=${SERVER_CONCURRENCY:-128}
RAFT_SYNC=${RAFT_SYNC:-false}
BLOCK_INTERVAL=${BLOCK_INTERVAL:-5000}
MAX_ITEMS_PER_BLOCK=${MAX_ITEMS_PER_BLOCK:-1000}

# Client Parameters
CLIENT_THREAD_NUM=${CLIENT_THREAD_NUM:-1000}
THINK_TIME_US=${THINK_TIME_US:-500}
USE_BTHREAD=${USE_BTHREAD:-true}
TIMEOUT_MS=${TIMEOUT_MS:-5000}
CROSS_SHARD_RATIO=${CROSS_SHARD_RATIO:-50}
# =====================================

BUILD_DIR=$(pwd)
export LD_LIBRARY_PATH="${BUILD_DIR}/lib:${LD_LIBRARY_PATH}"
RUNTIME_DIR="${BUILD_DIR}/runtime"

echo "Using Runtime Directory: ${RUNTIME_DIR}"
mkdir -p "${RUNTIME_DIR}"

RAW_ADDRESS=$(hostname -I | awk '{for(i=1;i<=NF;i++) if($i !~ /:/) {print $i; exit}}')
ADDRESS=$RAW_ADDRESS
if [[ "$RAW_ADDRESS" == *":"* ]]; then
  echo "Detected IPv6: $RAW_ADDRESS"
  ADDRESS="[$RAW_ADDRESS]"
fi

echo "Cleaning up..."
killall -9 transaction_server 2>/dev/null
killall -9 transaction_client 2>/dev/null
sleep 3
rm -rf "${RUNTIME_DIR}"
mkdir -p "${RUNTIME_DIR}"

declare -A SHARD_CONFS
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

ALL_CONF=""
for s in "${!SHARD_CONFS[@]}"; do
    if [ -n "$ALL_CONF" ]; then ALL_CONF+=";"; fi
    ALL_CONF+="${s}:${SHARD_CONFS[$s]}"
done
echo "Global Config: $ALL_CONF"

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
            -minloglevel=0 \
            -bthread_concurrency=${SERVER_CONCURRENCY} \
            -raft_sync=${RAFT_SYNC} \
            -block_interval=${BLOCK_INTERVAL} \
            -max_items_per_block=${MAX_ITEMS_PER_BLOCK} \
            > log.txt 2>&1 &
        disown

        cd "$RUNTIME_DIR"
    done
done

echo "Waiting for 2s for leader election..."
sleep 2

echo "=== Experiment Started ==="
echo "Shards: $SHARD_NUM"
echo "Nodes/Shard: $NODE_PER_SHARD"
echo "Accounts/Shard: $ACCOUNT_NUM"
echo "Running Duration: ${DURATION_SEC}s"
echo "Server Concurrency: ${SERVER_CONCURRENCY}"
echo "Client Threads: ${CLIENT_THREAD_NUM}"

echo "Starting Client..."
nohup ${BUILD_DIR}/transaction_client \
    -all_conf="${ALL_CONF}" \
    -thread_num=${CLIENT_THREAD_NUM} \
    -think_time_us=${THINK_TIME_US} \
    -use_bthread=${USE_BTHREAD} \
    -account_num=${ACCOUNT_NUM} \
    -shard_num=${SHARD_NUM} \
    -timeout_ms=${TIMEOUT_MS} \
    -cross_shard_ratio=${CROSS_SHARD_RATIO} \
    > ${RUNTIME_DIR}/client_transparent.log 2>&1 &

echo "Client running. Waiting for ${DURATION_SEC} seconds..."
sleep ${DURATION_SEC}

echo "Stopping clients..."
killall -SIGINT transaction_client
sleep 2
killall -9 transaction_client 2>/dev/null
sleep 5

echo "Experiment Completed. Check ${RUNTIME_DIR}/client_transparent.log for TPS metrics."
grep "at tps=" ${RUNTIME_DIR}/client_transparent.log | tail -n 20

# STATS_LOG="${RUNTIME_DIR}/server_stats.log"
# rm -f "$STATS_LOG"
# echo "Collecting server statistics into ${STATS_LOG}..."

# for log_file in ${RUNTIME_DIR}/*/log.txt; do
#     node_name=$(basename $(dirname "$log_file"))
#     grep "Server Stat:" "$log_file" | sed "s/^/[$node_name] /" >> "$STATS_LOG"
# done

# echo "=== Server Handling Statistics (Sample from ${STATS_LOG}) ==="
# tail -n 20 "$STATS_LOG"

exit 0