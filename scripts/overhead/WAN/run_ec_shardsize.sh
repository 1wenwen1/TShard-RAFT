#!/bin/bash
# ============================================================================
# overhead/WAN/run_ec_shardsize.sh
# 用法: 由用户运行两次，分别 append 到同一个 CSV
#   # 第一次 (EC off)
#   EC_MODE=off bash overhead/WAN/run_ec_shardsize.sh
#   # 第二次 (EC on)
#   EC_MODE=on EC_K=2 EC_M=1 bash overhead/WAN/run_ec_shardsize.sh
#
# 实验: TEEShard EC overhead (WAN only) — shard_size 作为横轴
# 模型: teeshard (default) only
# 固定: shard_num = 10
# shard_size 扫描: 10, 20, 50 → total_nodes = 100, 200, 500
# 饱和 QPS: 800/shard (per-shard, WAN)
# 固定: batch=400, payload=512, cross_ratio=0, WAN_DELAY_MS=100
# 输出: runtime_stats/scalability/overhead/WAN/overhead_ec_shardsize.csv
#
# 区别于 overhead/WAN/run_ec.sh:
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
SAT_QPS_PER_SHARD="${SAT_QPS_TEESHARD_WAN:-6000}"
FIXED_BATCH=400
FIXED_PAYLOAD=512
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
WAN_DELAY_MS=100
WAN_USE_TC="${WAN_USE_TC:-true}"
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"

# EC mode (用户设置)
EC_MODE="${EC_MODE:-off}"

if [ "${EC_MODE}" = "on" ]; then
    ENABLE_EC_SET=true
    ENABLE_EC="true"
    EC_K="${EC_K:-2}"
    EC_M="${EC_M:-1}"
else
    ENABLE_EC_SET=true
    ENABLE_EC="false"
    EC_K="0"
    EC_M="0"
fi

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
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-180}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# 输出路径
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/overhead/WAN}"
RESULTS_CSV="${RESULTS_DIR}/overhead_ec_shardsize.csv"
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
echo "=== EC Overhead — WAN (teeshard, shard_num=${FIXED_SHARD_NUM}, EC mode: ${EC_MODE}) ==="
echo "shard sizes: ${SHARD_SIZES[*]}"
echo "total nodes: 100 200 500  (${FIXED_SHARD_NUM} × shard_size)"
echo "sat QPS: ${SAT_QPS_PER_SHARD}/shard  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "WAN_DELAY_MS=${WAN_DELAY_MS}  ENABLE_EC=${ENABLE_EC}  EC_K=${EC_K}  EC_M=${EC_M}"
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
    MODEL_PARAMS_PREFIX="ec_mode=${EC_MODE};ec_k=${EC_K};ec_m=${EC_M}"

    run_one_model "default" "${shard_num}" "${shard_size}" "${SAT_QPS_PER_SHARD}" \
        "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
done

echo ""
echo "=== EC overhead (mode=${EC_MODE}) shard_size sweep done. CSV: ${RESULTS_CSV} ==="
