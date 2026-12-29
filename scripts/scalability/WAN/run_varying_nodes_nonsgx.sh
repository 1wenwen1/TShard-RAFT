#!/bin/bash
# ============================================================================
# scalability/WAN/run_varying_nodes_nonsgx.sh
# 同 LAN 版本，WAN 环境 (100ms tc netem)，使用 WAN 饱和 QPS
# 输出: runtime_stats/scalability/WAN/varying_nodes.csv (追加)
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCALABILITY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${SCALABILITY_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

# ==================== 节点规模 → shard 配置 (可修改) ====================
NODE_COUNTS=(100 200 500 1000)

GEARBOX_SHARD_SIZES=(100 100 167 200)
GEARBOX_SHARD_NUMS=(1 2 3 5)


# ==================== 实验参数 ====================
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

HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

GEARBOX_LIVENESS_PERCENT="${GEARBOX_LIVENESS_PERCENT:-20}"


SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/WAN}"
RESULTS_CSV="${RESULTS_DIR}/varying_nodes.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"
RESET_RESULTS="${RESET_RESULTS:-false}"

[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }
[ -z "${HOSTS_CSV}" ] && {
    for f in "${ROOT_DIR}/deployment_tdx/priv_ip.txt" "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment/ip.txt" "${ROOT_DIR}/ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
}
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty"; exit 1; }

mkdir -p "${DEBUG_DIR}"
init_csv "${RESULTS_CSV}" "false"

apply_wan_netem
trap clear_wan_netem EXIT

echo "================================================================================"
echo "=== Scalability WAN Varying Nodes — NonSGX (gearbox) ==="
echo "node counts: ${NODE_COUNTS[*]}"
echo "gearbox sizes: ${GEARBOX_SHARD_SIZES[*]}  shard nums: ${GEARBOX_SHARD_NUMS[*]}"
echo "WAN_DELAY_MS=${WAN_DELAY_MS}  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "csv: ${RESULTS_CSV}  (append)"
echo "================================================================================"

# ==================== Gearbox ====================
echo "----- Gearbox WAN varying nodes -----"
MODEL_NAME="gearbox"
SERVER_BIN="transaction_server"
CLIENT_EXTRA_ARGS=""
FORCE_DISTRIBUTED_LEADER="false"

for i in "${!NODE_COUNTS[@]}"; do
    shard_size="${GEARBOX_SHARD_SIZES[$i]}"
    shard_num="${GEARBOX_SHARD_NUMS[$i]}"
    target_nodes="${NODE_COUNTS[$i]}"
    total_nodes=$((shard_num * shard_size))

    # Seed-leader: node 0 alone fires early and wins; small quorum so it can
    # collect within the election window even with large shards & WAN.
    shard_ratio="${GEARBOX_QUORUM_RATIO:-0.055}"
    shard_seed=15000; big_shard_timeout=60000; wait_sec=30
    # For large shards (>=200), scale the seed window proportionally.
    [ "${shard_size}" -ge 200 ] && shard_seed=20000 && wait_sec=45
    ELECTION_SEED_MS="${shard_seed}"; ELECTION_TIMEOUT_MS="${big_shard_timeout}"; ELECTION_WAIT_SEC="${wait_sec}"
    quorum_ratio="${shard_ratio}"
    quorum_size=$(awk "BEGIN{printf \"%d\", ${shard_size}*${quorum_ratio}+0.9999}")
    GEARBOX_HEARTBEAT_BLOCKS="${GEARBOX_HEARTBEAT_BLOCKS:-1}"; GEARBOX_CC_RTT_MS="${GEARBOX_CC_RTT_MS:-${WAN_DELAY_MS:-100}}"
    SERVER_EXTRA_ARGS="-gearbox_quorum_ratio=${quorum_ratio} -raft_disable_pre_vote=true -gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS} -gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"
    BTHREAD_LEADER=64; BTHREAD_FOLLOWER=12
    # bthread pinning (same as tps_latency — leader needs workers for replicators)
    MODEL_PARAMS_PREFIX="gearbox_quorum_ratio=${quorum_ratio};gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT};gearbox_quorum_size=${quorum_size};gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS};gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"

    echo ""
    echo "===== gearbox target_nodes=${target_nodes} actual_nodes=${total_nodes} (${shard_num} shards × ${shard_size} replicas) ====="
    run_one_model "gearbox" "${shard_num}" "${shard_size}" "${SAT_QPS_GEARBOX_WAN}" \
        "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
done


echo "=== NonSGX WAN varying nodes done. CSV: ${RESULTS_CSV} ==="
