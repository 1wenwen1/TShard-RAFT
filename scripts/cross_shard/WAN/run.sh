#!/bin/bash
# ============================================================================
# cross_shard/WAN/run.sh
# 用法: bash cross_shard/WAN/run.sh
#
# 实验: cross-shard transaction ratio sweep (WAN only)
# 模型: teeshard (default) only
# 可变参数: cross_ratio = 0, 0.1, 0.3, 0.5, 0.7, 1.0
# 节点规模: 100, 200, 500, 1000
#   - 100 nodes: [shard_size=20, shard_num=5]
#   - 200 nodes: [shard_size=29, shard_num=7]
#   - 500 nodes: [shard_size=34, shard_num=15]
#   - 1000 nodes: [shard_size=40, shard_num=25]
# 饱和 QPS: 10000/shard (per-shard)
# 固定: batch=400, payload=512, WAN_DELAY_MS=100
# 输出: runtime_stats/scalability/cross_shard/WAN/cross_shard.csv
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CROSS_SHARD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SCALABILITY_DIR="$(cd "${CROSS_SHARD_DIR}/../scalability" && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${CROSS_SHARD_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv_cross_ratio.py"

# ==================== 节点规模 → shard 配置 ====================
NODE_COUNTS=(100 200 500 1000)
SHARD_SIZES=(20 29 34 40)
SHARD_NUMS=(5 7 15 25)

# ==================== 实验参数 ====================
CROSS_RATIOS="0,10,30,50"
SAT_QPS_PER_SHARD="${SAT_QPS_TEESHARD_WAN:-800}"
FIXED_BATCH=400
FIXED_PAYLOAD=512
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
WAN_DELAY_MS=100
WAN_USE_TC="${WAN_USE_TC:-true}"
ENABLE_EC="${ENABLE_EC:-true}"
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"

# 远程环境
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-30}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-300}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# 输出路径
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/cross_shard/WAN}"
RESULTS_CSV="${RESULTS_DIR}/cross_shard.csv"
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

apply_wan_netem
trap clear_wan_netem EXIT

# ==================== 主循环 ====================
echo "================================================================================"
echo "=== Cross-Shard Transaction Ratio Sweep — WAN (teeshard only) ==="
echo "node counts: ${NODE_COUNTS[*]}"
echo "shard sizes: ${SHARD_SIZES[*]}"
echo "shard nums:  ${SHARD_NUMS[*]}"
echo "cross_ratios: ${CROSS_RATIOS}"
echo "sat QPS: ${SAT_QPS_PER_SHARD}/shard  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "WAN_DELAY_MS=${WAN_DELAY_MS}"
echo "csv: ${RESULTS_CSV}"
echo "================================================================================"

split_csv "${CROSS_RATIOS}" _cross_ratios

for i in "${!NODE_COUNTS[@]}"; do
    total_nodes="${NODE_COUNTS[$i]}"
    shard_size="${SHARD_SIZES[$i]}"
    shard_num="${SHARD_NUMS[$i]}"

    echo ""
    echo "===== Node Count: ${total_nodes} (${shard_num} shards × ${shard_size} replicas) ====="

    for cr in "${_cross_ratios[@]}"; do
        MODEL_NAME="default"
        SERVER_BIN="transaction_server"
        SERVER_EXTRA_ARGS=""
        CLIENT_EXTRA_ARGS=""
        FORCE_DISTRIBUTED_LEADER="true"
        MODEL_PARAMS_PREFIX=""

        run_one_model "default" "${shard_num}" "${shard_size}" "${SAT_QPS_PER_SHARD}" \
            "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${cr}"
    done
done

echo ""
echo "=== Cross-shard WAN sweep done. CSV: ${RESULTS_CSV} ==="
