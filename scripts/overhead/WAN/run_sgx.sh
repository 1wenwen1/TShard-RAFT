#!/bin/bash
# ============================================================================
# overhead/WAN/run_sgx.sh
# 用法: 由用户运行两次，分别 append 到同一个 CSV
#   # 第一次 (SGX off)
#   SGX_MODE=off bash overhead/WAN/run_sgx.sh
#   # 第二次 (SGX on) — 用户在 SERVER_EXTRA_ARGS 中自行控制 SGX flag
#   SGX_MODE=on SERVER_EXTRA_ARGS="-sgx_enabled=true" bash overhead/WAN/run_sgx.sh
#
# 实验: SGX overhead (WAN only), 模型: teeshard (default) only
# 节点规模: 100, 200, 500, 1000
#   - 100 nodes: [shard_size=20, shard_num=5]
#   - 200 nodes: [shard_size=29, shard_num=7]
#   - 500 nodes: [shard_size=34, shard_num=15]
#   - 1000 nodes: [shard_size=40, shard_num=25]
# 饱和 QPS: 10000/shard (per-shard)
# 固定: batch=400, payload=512, cross_ratio=0, WAN_DELAY_MS=100
# 输出: runtime_stats/scalability/overhead/WAN/overhead_sgx.csv
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OVERHEAD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SCALABILITY_DIR="$(cd "${OVERHEAD_DIR}/../scalability" && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${OVERHEAD_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

# ==================== 节点规模 → shard 配置 ====================
NODE_COUNTS=(100 200 500 1000)
SHARD_SIZES=(20 29 34 40)
SHARD_NUMS=(5 7 15 25)

# ==================== 实验参数 ====================
SAT_QPS_PER_SHARD="${SAT_QPS_TEESHARD_WAN:-800}"
FIXED_BATCH=400
FIXED_PAYLOAD=512
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
WAN_DELAY_MS=100
WAN_USE_TC="${WAN_USE_TC:-true}"
ENABLE_EC="${ENABLE_EC:-false}"
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"

# SGX mode (用户运行前设置)
SGX_MODE="${SGX_MODE:-off}"

# 远程环境
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# 输出路径
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/overhead/WAN}"
RESULTS_CSV="${RESULTS_DIR}/overhead_sgx.csv"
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
RESET_RESULTS="${RESET_RESULTS:-false}"
init_csv "${RESULTS_CSV}" "${RESET_RESULTS}"

apply_wan_netem
trap clear_wan_netem EXIT

# ==================== 主循环 ====================
echo "================================================================================"
echo "=== SGX Overhead — WAN (teeshard only, SGX mode: ${SGX_MODE}) ==="
echo "node counts: ${NODE_COUNTS[*]}"
echo "shard sizes: ${SHARD_SIZES[*]}"
echo "shard nums:  ${SHARD_NUMS[*]}"
echo "sat QPS: ${SAT_QPS_PER_SHARD}/shard  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "WAN_DELAY_MS=${WAN_DELAY_MS}  SERVER_EXTRA_ARGS=${SERVER_EXTRA_ARGS:-}"
echo "csv: ${RESULTS_CSV}  (append mode)"
echo "================================================================================"

for i in "${!NODE_COUNTS[@]}"; do
    total_nodes="${NODE_COUNTS[$i]}"
    shard_size="${SHARD_SIZES[$i]}"
    shard_num="${SHARD_NUMS[$i]}"

    echo ""
    echo "===== Node Count: ${total_nodes} (${shard_num} shards × ${shard_size} replicas) ====="

    MODEL_NAME="default"
    SERVER_BIN="transaction_server"
    SERVER_EXTRA_ARGS="${SERVER_EXTRA_ARGS:-}"
    CLIENT_EXTRA_ARGS=""
    FORCE_DISTRIBUTED_LEADER="true"
    MODEL_PARAMS_PREFIX="sgx_mode=${SGX_MODE}"

    run_one_model "default" "${shard_num}" "${shard_size}" "${SAT_QPS_PER_SHARD}" \
        "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
done

echo ""
echo "=== SGX overhead (mode=${SGX_MODE}) done. CSV: ${RESULTS_CSV} ==="
