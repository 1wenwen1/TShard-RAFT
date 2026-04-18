#!/bin/bash
set -euo pipefail

# single_node_experiment.sh：单机模拟 cluster_experiement 的 3x3 执行环境。
# 所有参数保持一致。

HOST="127.0.0.1"              # 本机
REMOTE_USER="$(whoami)"
WORK_DIR="/home/$(whoami)/braft/example/transaction"
CLI_BIN="${WORK_DIR}/../tools/output/bin/braft_cli"

SHARD_NUM=3
NODE_PER_SHARD=3
BASE_PORT=8100
ACCOUNT_NUM=1000
DURATION_SEC=30
CLIENT_THREAD_NUM=50
TIMEOUT_MS=10000
BLOCK_INT=10
MAX_ITEMS=100
CROSS_RATIO=50
TARGET_QPS=1000
MAX_INFLIGHT=200
ENABLE_EC=false
EC_K=2
EC_M=1
FORCE_DISTRIBUTED_LEADER=${FORCE_DISTRIBUTED_LEADER:-true}

# remote exec wrapper（本机）
function remote_exec_fg() {
    local cmd="$1"
    bash -lc "$cmd"
}

function remote_exec_bg() {
    local cmd="$1"
    bash -lc "$cmd" &
}

# 生成配置
declare -A SHARD_CONFS
for ((s=1; s<=SHARD_NUM; s++)); do
    SHARD_NAME="Shard${s}"
    CONF=""
    for ((n=0; n<NODE_PER_SHARD; n++)); do
        if [ $n -gt 0 ]; then CONF+=","; fi
        PORT=$((BASE_PORT + s - 1 + n * 100))
        CONF+="${HOST}:${PORT}:0"
    done
    SHARD_CONFS[$SHARD_NAME]=$CONF
done
ALL_CONF="Shard1:${SHARD_CONFS[Shard1]};Shard2:${SHARD_CONFS[Shard2]};Shard3:${SHARD_CONFS[Shard3]}"

echo "[配置] ALL_CONF=${ALL_CONF}"

echo "[准备] 清理历史数据和日志"
rm -rf ${WORK_DIR}/runtime
mkdir -p ${WORK_DIR}/runtime

# 启动所有 shard/node
for ((n=0; n<NODE_PER_SHARD; n++)); do
    for ((s=1; s<=SHARD_NUM; s++)); do
        PORT=$((BASE_PORT + s - 1 + n * 100))
        SHARD_NAME="Shard${s}"
        DIR="${WORK_DIR}/runtime/${SHARD_NAME}_node${n}"
        mkdir -p ${DIR}
        rm -rf ${DIR}/data
        mkdir -p ${DIR}/data
        echo "[启动] ${SHARD_NAME}_node${n} @${PORT}"
        nohup ${WORK_DIR}/transaction_server \
            -port=${PORT} \
            -ip=${HOST} \
            -group=${SHARD_NAME} \
            -conf='${SHARD_CONFS[$SHARD_NAME]}' \
            -all_conf='${ALL_CONF}' \
            -enable_ec=${ENABLE_EC} \
            -EC_K=${EC_K} \
            -EC_M=${EC_M} \
            -block_interval=${BLOCK_INT} \
            -max_items_per_block=${MAX_ITEMS} \
            -raft_max_parallel_append_entries_rpc_num=100 \
            -data_path=${DIR}/data \
            -initial_account_num=${ACCOUNT_NUM} \
            -election_timeout_ms=5000 \
            -raft_rpc_channel_connect_timeout_ms=1000 \
            -minloglevel=0 -v=0 \
            > ${DIR}/server.log 2>&1 &
        echo $! > ${DIR}/server.pid
        sleep 0.5
    done
done

echo "[等待] 10 秒等 Raft 选举"
sleep 10

if [ "${FORCE_DISTRIBUTED_LEADER}" = "true" ]; then
    echo "[leader] 强制分布 Leader: Shard1->Node0 Shard2->Node1 Shard3->Node2"
    for s in 1 2 3; do
        target_node=$((s-1))
        target_port=$((BASE_PORT + s - 1 + target_node*100))
        ${CLI_BIN} transfer_leader --group=Shard${s} --peer=${HOST}:${target_port}:0 --conf=${SHARD_CONFS[Shard${s}]} || true
    done
    sleep 3
fi

# run client
echo "[client] 启动 transaction_client, 运行 ${DURATION_SEC}s"
nohup ${WORK_DIR}/transaction_client \
    -bthread_concurrency=100 \
    -bthread_min_concurrency=40 \
    -all_conf='${ALL_CONF}' \
    -shard_num=${SHARD_NUM} \
    -account_num=${ACCOUNT_NUM} \
    -thread_num=${CLIENT_THREAD_NUM} \
    -cross_shard_ratio=${CROSS_RATIO} \
    -timeout_ms=${TIMEOUT_MS} \
    -target_qps=${TARGET_QPS} \
    -warmup_s=30 \
    -max_inflight=${MAX_INFLIGHT} \
    > ${WORK_DIR}/runtime/client_test.log 2>&1 &
CLIENT_PID=$!

for ((i=1;i<=DURATION_SEC;i++)); do
    echo -ne "[client] $i/${DURATION_SEC} s\r"
    sleep 1
done

echo "\n[client] 结束，杀死 client"
kill -15 ${CLIENT_PID} || true
sleep 2

# 收集 E2E 日志
for ((s=1;s<=SHARD_NUM;s++)); do
    merged_dir=${WORK_DIR}/runtime/Shard${s}_merged
    mkdir -p ${merged_dir}
    :> ${merged_dir}/server.log
    for ((n=0;n<NODE_PER_SHARD;n++)); do
        node_log=${WORK_DIR}/runtime/Shard${s}_node${n}/server.log
        if [ -f "${node_log}" ]; then
            grep -F 'E2E-Latency' "${node_log}" >> ${merged_dir}/server.log || true
        fi
    done
    echo "[日志] Shard${s} merged lines=$(wc -l < ${merged_dir}/server.log)"
done

# 生成图表
source ~/braft_venv/bin/activate 2>/dev/null || true
python3 ${WORK_DIR}/plot_latency.py

# 输出完成
echo "[done] single_node_experiment complete. see ${WORK_DIR}/runtime and ${WORK_DIR}/runtime_stats"
