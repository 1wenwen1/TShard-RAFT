#!/bin/bash
# ============================================================================
# overhead/WAN/run_sgx_shardsize.sh
# 用法: 由用户运行两次，分别 append 到同一个 CSV
#   # 第一次 (SGX/TDX off)
#   SGX_MODE=off bash overhead/WAN/run_sgx_shardsize.sh
#   # 第二次 (SGX/TDX on) — 用户通过 SERVER_EXTRA_ARGS 控制 SGX flag
#   SGX_MODE=on SERVER_EXTRA_ARGS="-sgx_enabled=true" bash overhead/WAN/run_sgx_shardsize.sh
#
# 实验: TEEShard SGX/TDX overhead (WAN only) — shard_size 作为横轴
# 模型: teeshard (default) only
# 固定: shard_num = 10
# shard_size 扫描: 10, 20, 50 → total_nodes = 100, 200, 500
# 饱和 QPS: 800/shard (per-shard, WAN)
# 固定: batch=400, payload=512, cross_ratio=0, WAN_DELAY_MS=100
# 输出: runtime_stats/scalability/overhead/WAN/overhead_sgx_shardsize.csv
#
# 区别于 overhead/WAN/run_sgx.sh:
#   - 原脚本: 横轴为节点规模 (100/200/500/1000), 每个规模有独立 shard 配置
#   - 本脚本: shard_num 固定 10, 只改变 shard_size (10/20/50)
#   - 两者互不覆盖，输出 CSV 文件名不同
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

# ==================== 横轴: shard_size (shard_num 固定 10) ====================
FIXED_SHARD_NUM=10
SHARD_SIZES=(10 20 50)

# ==================== 实验参数 ====================
SAT_QPS_PER_SHARD="${SAT_QPS_TEESHARD_WAN:-200}"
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

# SGX/TDX mode (用户运行前设置)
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
RESULTS_CSV="${RESULTS_DIR}/overhead_sgx_shardsize.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"

# ==================== 依赖检查 ====================
[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }
[ -z "${HOSTS_CSV}" ] && {
    for f in "${ROOT_DIR}/deployment_tdx/priv_ip.txt" "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment/ip.txt" "${ROOT_DIR}/ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
}
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty"; exit 1; }

mkdir -p "${DEBUG_DIR}"
RESET_RESULTS="${RESET_RESULTS:-false}"
init_csv "${RESULTS_CSV}" "${RESET_RESULTS}"

apply_wan_netem
trap clear_wan_netem EXIT

echo "================================================================================"
echo "=== SGX/TDX Overhead — WAN (teeshard, shard_num=${FIXED_SHARD_NUM}, SGX mode: ${SGX_MODE}) ==="
echo "shard sizes: ${SHARD_SIZES[*]}"
echo "total nodes: 100 200 500  (${FIXED_SHARD_NUM} × shard_size)"
echo "sat QPS: ${SAT_QPS_PER_SHARD}/shard  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "WAN_DELAY_MS=${WAN_DELAY_MS}  SERVER_EXTRA_ARGS=${SERVER_EXTRA_ARGS:-}"
echo "csv: ${RESULTS_CSV}  (append mode)"
echo "================================================================================"

for shard_size in "${SHARD_SIZES[@]}"; do
    shard_num="${FIXED_SHARD_NUM}"
    total_nodes=$((shard_num * shard_size))

    echo ""
    echo "===== Shard Config: shard_num=${shard_num} × shard_size=${shard_size} = ${total_nodes} total nodes ====="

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
echo "=== SGX/TDX overhead (mode=${SGX_MODE}) shard_size sweep done. CSV: ${RESULTS_CSV} ==="
