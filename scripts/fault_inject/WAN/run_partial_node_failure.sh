#!/bin/bash
# ============================================================================
# fault_inject/WAN/run_partial_node_failure.sh
# Partial per-shard node failure matrix: kills k < f, k = f, and k > f nodes
# inside a target shard (where f = (REPLICAS - 1) / 2), instead of killing the
# entire shard at once (addresses Reviewer #3 W2).
#
# Usage:
#   HOSTS_CSV=ip1,ip2,... bash scripts/fault_inject/WAN/run_partial_node_failure.sh
#   # Optional overrides:
#   FAULT_INJECT_TOTAL_SHARDS=5 FAULT_INJECT_REPLICAS=40 FAULT_INJECT_SHARDS=1 \
#   KILL_COUNTS="10,19,20" REPEATS=3 bash scripts/fault_inject/WAN/run_partial_node_failure.sh
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FAULT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SCALABILITY_DIR="$(cd "${FAULT_DIR}/../scalability" && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${FAULT_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

MODEL_NAME="teeshard"
SHARDS="${FAULT_INJECT_TOTAL_SHARDS:-5}"
REPLICAS="${FAULT_INJECT_REPLICAS:-40}"
F_THRESHOLD=$(( (REPLICAS - 1) / 2 ))
K_LT=$(( F_THRESHOLD > 1 ? F_THRESHOLD / 2 : 1 ))
K_EQ="${F_THRESHOLD}"
K_GT=$(( F_THRESHOLD + 1 <= REPLICAS ? F_THRESHOLD + 1 : REPLICAS ))
KILL_COUNTS="${KILL_COUNTS:-${K_LT},${K_EQ},${K_GT}}"

FIXED_BATCH="${FIXED_BATCH:-400}"
FIXED_PAYLOAD="${FIXED_PAYLOAD:-512}"
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-60}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
RECOVERY_QPS="${RECOVERY_QPS:-1000}"

WAN_DELAY_MS="${WAN_DELAY_MS:-100}"
WAN_USE_TC="${WAN_USE_TC:-true}"
NETEM_INCLUDE_LO="${NETEM_INCLUDE_LO:-true}"
ENABLE_EC="${ENABLE_EC:-true}"
ENABLE_EC_SET=1
EC_K="${EC_K:-4}"
EC_M="${EC_M:-2}"
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"
SERVER_BIN="${SERVER_BIN:-transaction_server}"
SERVER_EXTRA_ARGS="${SERVER_EXTRA_ARGS:-}"
CLIENT_EXTRA_ARGS="${CLIENT_EXTRA_ARGS:-}"
FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER:-true}"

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

RESULTS_DIR="${RESULTS_DIR:-${SCRIPT_DIR}}"
RESULTS_CSV="${RESULTS_DIR}/partial_node_failure_teeshard.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"
RESET_RESULTS="${RESET_RESULTS:-false}"

export FAULT_INJECT_SHARD_RECOVERY=true
export FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-1}"
export FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}"
export FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-25}"
export FAULT_INJECT_WIPE_DATA="${FAULT_INJECT_WIPE_DATA:-true}"

[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }
if [ -z "${HOSTS_CSV}" ]; then
    for f in "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment_tdx/priv_ip.txt" "${ROOT_DIR}/priv_ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
fi
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty — export HOSTS_CSV=a,b,c,..."; exit 1; }

mkdir -p "${DEBUG_DIR}"
init_csv "${RESULTS_CSV}" "${RESET_RESULTS}"

apply_wan_netem
trap 'clear_wan_netem' EXIT INT TERM

split_csv "${KILL_COUNTS}" _kills
echo "============================================================"
echo " Partial Node Failure Matrix (<f / =f / >f)"
echo " Shards=${SHARDS} Replicas=${REPLICAS} f=${F_THRESHOLD}"
echo " Target shard(s)=${FAULT_INJECT_SHARDS} kill_counts=[${_kills[*]}]"
echo " WAN=${WAN_DELAY_MS}ms (lo=${NETEM_INCLUDE_LO}) EC=${ENABLE_EC} (${EC_K},${EC_M})"
echo " CSV: ${RESULTS_CSV}"
echo "============================================================"

for k in "${_kills[@]}"; do
    if [ "${k}" -lt 1 ] || [ "${k}" -gt "${REPLICAS}" ]; then
        echo "[skip] invalid kill count k=${k} for REPLICAS=${REPLICAS}"
        continue
    fi
    if [ "${k}" -lt "${F_THRESHOLD}" ]; then
        rel="lt_f"
    elif [ "${k}" -eq "${F_THRESHOLD}" ]; then
        rel="eq_f"
    else
        rel="gt_f"
    fi
    export FAULT_INJECT_NODES_PER_SHARD="${k}"
    MODEL_PARAMS_PREFIX="fault_mode=partial_node_kill;killed_per_shard=${k};f=${F_THRESHOLD};relation=${rel}"
    echo ""
    echo "----- k=${k} (${rel}, f=${F_THRESHOLD}) -----"
    run_one_model "${MODEL_NAME}" "${SHARDS}" "${REPLICAS}" "${RECOVERY_QPS}" \
        "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
done

echo "=== Partial node failure matrix done. CSV: ${RESULTS_CSV} ==="
