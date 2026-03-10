#!/bin/bash
# cluster_experiment.sh - 分布式环境运行脚本 (Open-loop)

# === 接受环境变量 ===
ENABLE_EC=${ENABLE_EC:-false}
CROSS_RATIO=${CROSS_RATIO:-90}
TARGET_QPS=${TARGET_QPS:-4000}      # 目标注射吞吐量
MAX_INFLIGHT=${MAX_INFLIGHT:-30}    # 最大并发等待请求数（客户端保护）

# === 实验基础参数 ===
SHARD_NUM=3
NODE_PER_SHARD=3
BASE_PORT=8100
ACCOUNT_NUM=1000
DURATION_SEC=30
CLIENT_THREAD_NUM=50
TIMEOUT_MS=10000

# === 机器配置与免密设定 ===
HOSTS=("10.16.24.64" "10.16.67.95" "10.16.118.216")
REMOTE_USER="teecert"
PASS="h4etddCQTWVMXXXibhpzMeAr"
WORK_DIR="/home/teecert/braft/example/transaction"
LOCAL_DIR="/home/xiaoqing_wen/braft/example/transaction"

# ===== 免密执行包裹函数 =====
function remote_exec() {
    local node_idx=$1
    local cmd=$2
    if [ "$node_idx" -eq 0 ]; then
        eval "$cmd"
    else
        local target_host=${HOSTS[$node_idx]}
        sshpass -p "$PASS" ssh -f -o StrictHostKeyChecking=no ${REMOTE_USER}@${target_host} "$cmd"
    fi
}

echo "====================================================================="
echo "=== Start Experiment: EC=${ENABLE_EC}, CrossRatio=${CROSS_RATIO}%, TargetQPS=${TARGET_QPS} ==="
echo "====================================================================="

# ===== 1. 动态生成网络拓扑配置 (ALL_CONF) =====
declare -A SHARD_CONFS
for (( s=1; s<=SHARD_NUM; s++ )); do
    SHARD_NAME="Shard${s}"
    CONF=""
    PORT=$((BASE_PORT + s - 1))
    for (( n=0; n<NODE_PER_SHARD; n++ )); do
        if [ $n -gt 0 ]; then CONF+=","; fi
        CONF+="${HOSTS[$n]}:${PORT}:0"
    done
    SHARD_CONFS[$SHARD_NAME]=$CONF
done

ALL_CONF="Shard1:${SHARD_CONFS[Shard1]};Shard2:${SHARD_CONFS[Shard2]};Shard3:${SHARD_CONFS[Shard3]}"
echo "[配置] ALL_CONF = $ALL_CONF"
echo "---------------------------------------------------------------------"

# ===== 2. 并行清理所有机器的残留数据 =====
echo "[集群操作] 正在清理所有机器的老旧数据和进程..."
for (( n=0; n<NODE_PER_SHARD; n++ )); do
    DIR_TO_USE=$LOCAL_DIR
    if [ "$n" -gt 0 ]; then DIR_TO_USE=$WORK_DIR; fi
    
    clean_cmd="pkill -9 -f \"[t]ransaction_server\"; pkill -9 -f \"[t]ransaction_client\"; rm -rf ${DIR_TO_USE}/runtime; mkdir -p ${DIR_TO_USE}/runtime"
    remote_exec $n "$clean_cmd"
done
sleep 2

# ===== 3. 按节点启动 Server 进程 =====
echo "[集群操作] 正在按节点启动 braft 分组 Server..."
for (( n=0; n<NODE_PER_SHARD; n++ )); do
    TARGET_HOST=${HOSTS[$n]}
    echo "  > 分发启动指令至 Node $n ($TARGET_HOST)..."
    
    DIR_TO_USE=$LOCAL_DIR
    if [ "$n" -gt 0 ]; then DIR_TO_USE=$WORK_DIR; fi
    
    MULTI_CMD=""
    for (( s=1; s<=SHARD_NUM; s++ )); do
        PORT=$((BASE_PORT + s - 1))
        SHARD_NAME="Shard${s}"
        
        cmd_start="cd ${DIR_TO_USE} && mkdir -p runtime/${SHARD_NAME}_node${n} && cd runtime/${SHARD_NAME}_node${n} && \
            LD_LIBRARY_PATH=${DIR_TO_USE}/libs nohup ../../transaction_server \
            -port=${PORT} \
            -ip=${TARGET_HOST} \
            -group=${SHARD_NAME} \
            -conf='${SHARD_CONFS[$SHARD_NAME]}' \
            -all_conf='${ALL_CONF}' \
            -enable_ec=${ENABLE_EC} \
            -data_path=./data \
            -initial_account_num=${ACCOUNT_NUM} \
            -minloglevel=0 \
            -v=0 \
            </dev/null > server.log 2>&1 & sleep 0.5;"
        
        MULTI_CMD="${MULTI_CMD} ${cmd_start} "
    done
    remote_exec $n "${MULTI_CMD}"
done

echo "[等待] 等待 10 秒钟让所有 Shard 进行 Raft 选举..."
sleep 10

# ===== 4. 本机启动 Client 开始压测 =====
echo "[集群操作] 在本机 (Node 0) 节点启动 Client 压测..."
cd ${LOCAL_DIR}
mkdir -p runtime

LD_LIBRARY_PATH=${LOCAL_DIR}/libs nohup ./transaction_client \
    -bthread_concurrency=100 \
    -bthread_min_concurrency=40 \
    -all_conf="${ALL_CONF}" \
    -shard_num=${SHARD_NUM} \
    -account_num=${ACCOUNT_NUM} \
    -thread_num=${CLIENT_THREAD_NUM} \
    -cross_shard_ratio=${CROSS_RATIO} \
    -timeout_ms=${TIMEOUT_MS} \
    -target_qps=${TARGET_QPS} \
    -warmup_s=30 \
    -max_inflight=${MAX_INFLIGHT} \
    > ./runtime/client_test.log 2>&1 &

CLIENT_PID=$!
echo "Client 后台启动成功 (PID: $CLIENT_PID). 发送事务流量持续 ${DURATION_SEC} 秒..."

# 可视化等待条
for (( i=1; i<=DURATION_SEC; i++ )); do
   echo -ne "正在压测: [ $i / ${DURATION_SEC} s ]\r"
   sleep 1
done
echo -e "\n压测时间到！正在通知 Client 整理数据报告..."

# 优雅退出，触发 FINAL REPORT
kill -15 $CLIENT_PID 2>/dev/null

echo "Waiting for client to output FINAL REPORT..."
sleep 3  

# 兜底清理
killall -9 transaction_client 2>/dev/null

echo "===== 实验阶段结束 ====="
echo "查看 Client TPS/Latency 收尾数据 (client_test.log 最后 40 行):"
echo "--------------------------------------------------------"
tail -n 40 ./runtime/client_test.log
echo "--------------------------------------------------------"
echo "========================================================"
echo "[自动分析] 正在调用 Python 脚本生成每个 Shard 的时延图表..."
source /home/xiaoqing_wen/braft_venv/bin/activate 2>/dev/null || true
python3 /home/xiaoqing_wen/braft/example/transaction/plot_latency.py
echo "[自动分析] 绘图完成，图表位于 runtime_stats 目录中。"
echo "========================================================"
