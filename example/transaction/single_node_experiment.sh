#!/bin/bash
set -euo pipefail

# Single-node (remote host) experiment script that strictly mirrors cluster_experiement.sh progress outputs.
# Usage: edit HOST/REMOTE_USER/PASS/WORK_DIR if needed, then run: ./single_node_experiment.sh

HOST="10.16.67.95"
REMOTE_USER="teecert"
PASS="h4etddCQTWVMXXXibhpzMeAr"
WORK_DIR="/home/teecert/braft/example/transaction"
LOCAL_DIR="${WORK_DIR}"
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

# remote exec wrappers
# remote_exec_fg: run remote command in foreground and return its output/status
function remote_exec_fg() {
    local cmd="$1"
    sshpass -p "$PASS" ssh -o StrictHostKeyChecking=no "${REMOTE_USER}@${HOST}" "bash -lc '${cmd}'"
}

# remote_exec_bg: dispatch remote command and let SSH return immediately (use for starting background jobs)
function remote_exec_bg() {
    local cmd="$1"
    sshpass -p "$PASS" ssh -f -n -o StrictHostKeyChecking=no "${REMOTE_USER}@${HOST}" "bash -lc '${cmd}'" || {
        echo "[ERROR] remote_exec_bg failed for host ${HOST}"
        return 1
    }
}

echo "====================================================================="
echo "=== Start Experiment: EC=${ENABLE_EC}, CrossRatio=${CROSS_RATIO}%, TargetQPS=${TARGET_QPS} ==="
echo "====================================================================="

# ===== 1. Build ALL_CONF for the remote single-host cluster (3 shards x 3 nodes) =====
declare -A SHARD_CONFS
for (( s=1; s<=SHARD_NUM; s++ )); do
    SHARD_NAME="Shard${s}"
    CONF=""
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        if [ $n -gt 0 ]; then CONF+=","; fi
        PORT=$((BASE_PORT + s - 1 + n*100))
        CONF+="${HOST}:${PORT}:0"
    done
    SHARD_CONFS[$SHARD_NAME]=$CONF
done

ALL_CONF="Shard1:${SHARD_CONFS[Shard1]};Shard2:${SHARD_CONFS[Shard2]};Shard3:${SHARD_CONFS[Shard3]}"
echo "[配置] ALL_CONF = ${ALL_CONF}"
echo "---------------------------------------------------------------------"

# ===== 2. 清理远端 runtime & 进程 =====
echo "[集群操作] 正在清理远端 ${HOST} 上的老旧数据和进程..."
remote_exec_fg "pkill -9 -f \"[t]ransaction_server\" || true; pkill -9 -f \"[t]ransaction_client\" || true; rm -rf ${WORK_DIR}/runtime; mkdir -p ${WORK_DIR}/runtime"

sleep 2

# ===== 3. 按节点启动 Server 进程（远端） =====
echo "[集群操作] 正在按节点启动 braft 分组 Server (远端 ${HOST})..."
for (( n=0; n<NODE_PER_SHARD; n++ )); do
    for (( s=1; s<=SHARD_NUM; s++ )); do
        PORT=$((BASE_PORT + s - 1 + n*100))
        SHARD_NAME="Shard${s}"
        DIR="${WORK_DIR}/runtime/${SHARD_NAME}_node${n}"
        echo "  > 分发启动指令至 ${HOST} : ${SHARD_NAME}_node${n} (port=${PORT})"
        remote_exec_fg "mkdir -p ${DIR} && cd ${DIR} && pkill -9 -f '[t]ransaction_server' || true; rm -rf ./data || true; mkdir -p ./data"
        remote_exec_bg "cd ${DIR} && LD_LIBRARY_PATH=${WORK_DIR}/libs nohup ${WORK_DIR}/transaction_server \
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
            -data_path=./data \
            -initial_account_num=${ACCOUNT_NUM} \
            -election_timeout_ms=5000 \
            -raft_rpc_channel_connect_timeout_ms=1000 \
            -minloglevel=0 \
            -v=0 \
            </dev/null > server.log 2>&1 & echo \$! > server.pid"
        sleep 0.5
    done
done

echo "[等待] 等待 10 秒钟让所有 Shard 进行 Raft 选举..."
sleep 10

# ===== 3.5 强制分散 Leader（可选） =====
if [ "${FORCE_DISTRIBUTED_LEADER}" = "true" ]; then
    echo "[集群操作] 强制分散 Leader: Shard1->Node0, Shard2->Node1, Shard3->Node2"
    if remote_exec_fg "test -x '${CLI_BIN}' && echo ok || echo missing" | grep -q ok; then
        remote_exec_fg "${CLI_BIN} transfer_leader --group=Shard1 --peer=${HOST}:8100:0 --conf=${SHARD_CONFS[Shard1]} || true"
        remote_exec_fg "${CLI_BIN} transfer_leader --group=Shard2 --peer=${HOST}:8200:0 --conf=${SHARD_CONFS[Shard2]} || true"
        remote_exec_fg "${CLI_BIN} transfer_leader --group=Shard3 --peer=${HOST}:8300:0 --conf=${SHARD_CONFS[Shard3]} || true"
        echo "[等待] 等待 3 秒让 leader 迁移稳定..."
        sleep 3
    else
        echo "[警告] braft_cli 不存在或不可执行: ${CLI_BIN}"
        echo "[警告] 跳过 leader 迁移，可能出现 leader 共址。"
    fi
fi

# ===== 4. 在远端启动 Client 开始压测 =====
echo "[集群操作] 在远端 (${HOST}) 启动 Client 压测..."
remote_exec_fg "cd ${WORK_DIR} && mkdir -p runtime || true"
remote_exec_bg "cd ${WORK_DIR} && nohup LD_LIBRARY_PATH=${WORK_DIR}/libs ./transaction_client \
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
    > ${WORK_DIR}/runtime/client_test.log 2>&1 & echo \$! > ${WORK_DIR}/runtime/client_pid"

echo "Client 后台启动成功（远端）。发送事务流量持续 ${DURATION_SEC} 秒..."

# 可视化等待条（本地显示）
for (( i=1; i<=DURATION_SEC; i++ )); do
   echo -ne "正在压测: [ $i / ${DURATION_SEC} s ]\r"
   sleep 1
done
echo -e "\n压测时间到！正在通知远端 Client 整理数据报告..."

# 优雅退出远端 client，触发 FINAL REPORT
remote_exec_fg "if [ -f ${WORK_DIR}/runtime/client_pid ]; then kill -15 \$(cat ${WORK_DIR}/runtime/client_pid) 2>/dev/null || true; fi"
sleep 3
remote_exec_fg "pkill -9 transaction_client 2>/dev/null || true"

echo "===== 实验阶段结束，开始拉取 E2E 日志 ====="
echo "[日志汇总] 正在通过 SSH grep 拉取远端节点 E2E 日志..."

for (( s=1; s<=SHARD_NUM; s++ )); do
    merged_dir="${LOCAL_DIR}/runtime/Shard${s}_merged"
    mkdir -p "${merged_dir}"
    : > "${merged_dir}/server.log"
    # 远端节点日志（远端已在每个 runtime 目录写 server.log）
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        remote_exec_fg "test -f '${WORK_DIR}/runtime/Shard${s}_node${n}/server.log' && (grep -F 'E2E-Latency' '${WORK_DIR}/runtime/Shard${s}_node${n}/server.log' || true)" >> "${merged_dir}/server.log" || true
    done
    _cnt=$(wc -l < "${merged_dir}/server.log" || echo 0)
    echo "[日志汇总] Shard${s} merged lines=${_cnt} -> ${merged_dir}/server.log"
done

echo "[自动分析] 正在调用 Python 脚本生成每个 Shard 的时延图表..."
remote_exec_fg "source ~/braft_venv/bin/activate 2>/dev/null || true; cd ${WORK_DIR}; python3 plot_latency.py" || echo "[警告] plot_latency.py 在远端运行失败或未找到"
echo "[自动分析] 绘图完成（若无错误），图表位于 runtime_stats 目录中。"

echo "========================================================"
echo "查看远端 client 最后 40 行 (remote ${HOST}):"
remote_exec_fg "tail -n 40 ${WORK_DIR}/runtime/client_test.log" || true
echo "========================================================"
