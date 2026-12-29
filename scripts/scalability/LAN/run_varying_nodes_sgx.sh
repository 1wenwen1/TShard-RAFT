#!/bin/bash
# ============================================================================
# scalability/LAN/run_varying_nodes_sgx.sh
# 用法: bash scalability/LAN/run_varying_nodes_sgx.sh
#
# 实验: varying nodes (LAN), SGX 模型: default + ahl
# 节点规模 & shard 配置 (可修改):
#   NODE_COUNTS=(100 200 500 1000)
#   DEFAULT_SHARD_SIZES=(20 29 34 40)    # size per shard
#   DEFAULT_SHARD_NUMS=(5 7 15 25)        # number of shards
#   AHL_SHARD_SIZES=(50 100 125 125)
#   AHL_SHARD_NUMS=(2 2 4 8)
# 饱和 QPS: LAN 默认, 环境变量可覆盖
# 固定: batch=400, payload=512, cross_ratio=0
# 输出: runtime_stats/scalability/LAN/varying_nodes.csv
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCALABILITY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${SCALABILITY_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

# ==================== 节点规模 → shard 配置 ====================
# 修改实验拓扑只需改下面四个数组
NODE_COUNTS=(100 200 500 1000)

# default (TShard) — 每个节点总数对应 [shard_size, shard_num]
# 注: shard_size = ceil(target / shard_num)，故目标 200/500 实际为 7×29=203、15×34=510
DEFAULT_SHARD_SIZES=(20 29 34 40)
DEFAULT_SHARD_NUMS=(5 7 15 25)

# ahl
AHL_SHARD_SIZES=(50 100 125 125)
AHL_SHARD_NUMS=(2 2 4 8)

# ==================== 实验参数 ====================
FIXED_BATCH=400
FIXED_PAYLOAD=512
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true

# 模型定义 (default + ahl_ref / ahl)
if [ "${USE_AHL_REF:-true}" = "true" ]; then
    AHL_MODEL_NAME="ahl_ref"
    AHL_BIN="${AHL_REF_SERVER_BIN:-transaction_server_ahlref}"
else
    AHL_MODEL_NAME="ahl"
    AHL_BIN="transaction_server"
fi
MODELS=("default" "${AHL_MODEL_NAME}")
MODEL_BINS=("transaction_server" "${AHL_BIN}")
MODEL_EXTRA_ARGS=("" "")
MODEL_CLIENT_ARGS=("" "")
MODEL_FORCE_LEADER=("true" "true")

# 远程环境
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

ENABLE_EC="${ENABLE_EC:-false}"
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"
SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"
WAN_DELAY_MS="${WAN_DELAY_MS:-0}"

# 输出路径
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/LAN}"
RESULTS_CSV="${RESULTS_DIR}/varying_nodes.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"

# ==================== 依赖检查 ====================
[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }
[ -z "${HOSTS_CSV}" ] && {
    for f in "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment/ip.txt" "${ROOT_DIR}/ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
}
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty"; exit 1; }

mkdir -p "${DEBUG_DIR}"
RESET_RESULTS="${RESET_RESULTS:-true}"
init_csv "${RESULTS_CSV}" "${RESET_RESULTS}"

echo "================================================================================"
echo "=== Scalability LAN Varying Nodes — SGX Models (default, ahl) ==="
echo "node counts: ${NODE_COUNTS[*]}"
echo "default sizes: ${DEFAULT_SHARD_SIZES[*]}   shard nums: ${DEFAULT_SHARD_NUMS[*]}"
echo "ahl sizes:     ${AHL_SHARD_SIZES[*]}       shard nums: ${AHL_SHARD_NUMS[*]}"
echo "sat QPS: default=${SAT_QPS_TEESHARD}/shard  ahl=${SAT_QPS_AHL}/shard"
echo "batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}  cross_ratio=${CROSS_RATIO}"
echo "csv: ${RESULTS_CSV}"
echo "================================================================================"

for idx in "${!MODELS[@]}"; do
    model="${MODELS[$idx]}"
    case "${model}" in
        default) SHARD_SIZES_REF=("${DEFAULT_SHARD_SIZES[@]}")
                 SHARD_NUMS_REF=("${DEFAULT_SHARD_NUMS[@]}")
                 SAT_QPS="${SAT_QPS_TEESHARD}" ;;
        ahl|ahl_ref)
                 SHARD_SIZES_REF=("${AHL_SHARD_SIZES[@]}")
                 SHARD_NUMS_REF=("${AHL_SHARD_NUMS[@]}")
                 SAT_QPS="${SAT_QPS_AHL}" ;;
    esac

    for i in "${!NODE_COUNTS[@]}"; do
        shard_size="${SHARD_SIZES_REF[$i]}"
        shard_num="${SHARD_NUMS_REF[$i]}"
        target_nodes="${NODE_COUNTS[$i]}"
        total_nodes=$((shard_num * shard_size))

        echo ""
        echo "===== model=${model} target_nodes=${target_nodes} actual_nodes=${total_nodes} (${shard_num} shards × ${shard_size} replicas) ====="

        MODEL_NAME="${model}"
        SERVER_BIN="${MODEL_BINS[$idx]}"
        SERVER_EXTRA_ARGS="${MODEL_EXTRA_ARGS[$idx]}"
        CLIENT_EXTRA_ARGS="${MODEL_CLIENT_ARGS[$idx]}"
        FORCE_DISTRIBUTED_LEADER="${MODEL_FORCE_LEADER[$idx]}"
        if [ "${model}" = "ahl_ref" ]; then
            REF_NODE_COUNT="${AHL_REF_NODE_COUNT:-20}"
            REF_GROUP="${AHL_REF_GROUP:-RefC}"
            REF_DEBUG="${AHL_REF_DEBUG:-false}"
            MODEL_PARAMS_PREFIX="ref_committee=true;ref_group=${REF_GROUP};ref_nodes=${REF_NODE_COUNT}"
        else
            REF_NODE_COUNT=0
            MODEL_PARAMS_PREFIX=""
        fi

        run_one_model "${model}" "${shard_num}" "${shard_size}" "${SAT_QPS}" \
            "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
    done
done

echo ""
echo "=== SGX LAN varying nodes done. CSV: ${RESULTS_CSV} ==="
