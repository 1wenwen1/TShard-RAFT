#!/bin/bash
# ============================================================================
# scalability/WAN/run_batchsize_nonsgx.sh
# 同 scalability/LAN/run_batchsize_nonsgx.sh, WAN 环境 (延迟 100ms)
# 拓扑: gearbox (NONSGX_SHARDS x NONSGX_REPLICAS, from scalability/model_config.env)
# 输出: runtime_stats/scalability/WAN/batchsize.csv (追加)
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCALABILITY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${SCALABILITY_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

BATCH_SIZES="200,400,600"
CROSS_RATIO="${CROSS_RATIO:-0}"
PAYLOAD_SIZE="${PAYLOAD_SIZE:-512}"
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
RESULTS_CSV="${RESULTS_DIR}/batchsize.csv"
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

split_csv "${BATCH_SIZES}" _batches

echo "================================================================="
echo "WAN_DELAY_MS=${WAN_DELAY_MS}  batches: ${BATCH_SIZES}"
echo "csv: ${RESULTS_CSV}"
echo "================================================================="

echo "----- Gearbox WAN batchsize -----"
MODEL_NAME="gearbox"; SERVER_BIN="transaction_server"; CLIENT_EXTRA_ARGS=""; FORCE_DISTRIBUTED_LEADER="false"
# Seed-leader: node 0 alone fires early (=single candidate); small quorum so it
# can collect the required votes within its election window under WAN contention.
GEARBOX_QUORUM_RATIO="${GEARBOX_QUORUM_RATIO:-0.055}"
ELECTION_SEED_MS="${ELECTION_SEED_MS:-15000}"; ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-60000}"; ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-30}"
quorum_ratio="${GEARBOX_QUORUM_RATIO}"
quorum_size=$(awk "BEGIN{printf \"%d\", ${NONSGX_REPLICAS}*${quorum_ratio}+0.9999}")
GEARBOX_HEARTBEAT_BLOCKS="${GEARBOX_HEARTBEAT_BLOCKS:-1}"; GEARBOX_CC_RTT_MS="${GEARBOX_CC_RTT_MS:-${WAN_DELAY_MS:-100}}"
SERVER_EXTRA_ARGS="-gearbox_quorum_ratio=${quorum_ratio} -raft_disable_pre_vote=true -gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS} -gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"
BTHREAD_LEADER="${BTHREAD_LEADER:-64}"; BTHREAD_FOLLOWER="${BTHREAD_FOLLOWER:-12}"
MODEL_PARAMS_PREFIX="gearbox_quorum_ratio=${quorum_ratio};gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT};gearbox_quorum_size=${quorum_size};gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS};gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"
for b in "${_batches[@]}"; do
    run_one_model "gearbox" "${NONSGX_SHARDS}" "${NONSGX_REPLICAS}" "${SAT_QPS_GEARBOX_WAN}" "${b}" "${PAYLOAD_SIZE}" "${CROSS_RATIO}"
done


echo "=== NonSGX WAN batchsize sweep done. CSV: ${RESULTS_CSV} ==="
