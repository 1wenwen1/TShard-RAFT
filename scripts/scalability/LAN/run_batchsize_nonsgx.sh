#!/bin/bash
# ============================================================================
# scalability/LAN/run_batchsize_nonsgx.sh
# 用法: bash scalability/LAN/run_batchsize_nonsgx.sh
#
# 实验: batchsize sweep (LAN), 非TEE 模型: gearbox
# 拓扑: gearbox (NONSGX_SHARDS x NONSGX_REPLICAS, from scalability/model_config.env)
# 输出: 追加到 runtime_stats/scalability/LAN/batchsize.csv (与 SGX 脚本共用)
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCALABILITY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${SCALABILITY_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

# ==================== 实验参数 ====================
BATCH_SIZES="200,400,600,800,1000"

# 远程环境 (环境变量可覆盖)
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"


# Gearbox 参数
GEARBOX_LIVENESS_PERCENT="${GEARBOX_LIVENESS_PERCENT:-20}"

# 网络/工作负载 (固定)
CROSS_RATIO="${CROSS_RATIO:-0}"
PAYLOAD_SIZE="${PAYLOAD_SIZE:-512}"
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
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

# 输出路径 (与 SGX 脚本共用同一个 CSV)
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/LAN}"
RESULTS_CSV="${RESULTS_DIR}/batchsize.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"
RESET_RESULTS="${RESET_RESULTS:-false}"  # 不重置 (SGX 脚本已初始化)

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
# 不 reset，由 SGX 脚本（如果先跑）负责初始化 CSV；nonsgx 只做 append
init_csv "${RESULTS_CSV}" "false"

split_csv "${BATCH_SIZES}" _batches

echo "=================================================================="
echo "=== Scalability LAN Batchsize — NonSGX (gearbox) ==="
echo "gearbox: ${NONSGX_SHARDS}×${NONSGX_REPLICAS}  sat_qps=${SAT_QPS_GEARBOX}/shard"
echo "batches: ${BATCH_SIZES}  csv: ${RESULTS_CSV}"
echo "=================================================================="

# ==================== Gearbox ====================
echo "----- Gearbox batchsize sweep -----"
MODEL_NAME="gearbox"
SERVER_BIN="transaction_server"
CLIENT_EXTRA_ARGS=""
FORCE_DISTRIBUTED_LEADER="true"
quorum_ratio=$(gearbox_quorum_ratio "${NONSGX_REPLICAS}")
quorum_size=$(((NONSGX_REPLICAS * (100 - GEARBOX_LIVENESS_PERCENT) + 99) / 100))
SERVER_EXTRA_ARGS="-gearbox_quorum_ratio=${quorum_ratio}"
MODEL_PARAMS_PREFIX="gearbox_quorum_ratio=${quorum_ratio};gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT};gearbox_quorum_size=${quorum_size}"

for b in "${_batches[@]}"; do
    run_one_model "gearbox" "${NONSGX_SHARDS}" "${NONSGX_REPLICAS}" "${SAT_QPS_GEARBOX}" "${b}" "${PAYLOAD_SIZE}" "${CROSS_RATIO}"
done


echo "=== NonSGX batchsize sweep done. CSV: ${RESULTS_CSV} ==="
