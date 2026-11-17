#!/bin/bash
# ============================================================================
# fault_inject/WAN/run_leader_crash.sh
# TEEShard Leader Crash Experiment — iptables-port-level fault injection
#
# Timeline:
#   t=0..5:   warmup (standard)
#   t=5..15:  steady-state baseline (10s)
#   t=15:     iptables DROP leader port → leader isolated → viewchange (5~10s)
#   t=15..30: crash phase (15s silence) — leader unreachable, new leader elected
#   t=30:     iptables RESTORE → old leader rejoins as follower
#   t=30..45: recovery phase (15s) — observe rejoin impact
#   Total measurement: 40s
#
# Output CSV: fault_inject/WAN/fault_crash_teeshard.csv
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

# ==================== Experiment parameters ====================
MODEL_NAME="teeshard"
SHARDS="${FAULT_INJECT_TOTAL_SHARDS:-5}"
REPLICAS="${FAULT_INJECT_REPLICAS:-40}"
FIXED_BATCH=400
FIXED_PAYLOAD=512
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-40}"       # 10s steady + 15s crash + 15s recovery
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
WAN_DELAY_MS="${WAN_DELAY_MS:-100}"
WAN_USE_TC="${WAN_USE_TC:-true}"
ENABLE_EC="${ENABLE_EC:-true}"
EC_K="${EC_K:-4}"
EC_M="${EC_M:-2}"
BLOCK_INT="${BLOCK_INT:-0}"
MAX_ITEMS="${MAX_ITEMS:-400}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"
SERVER_BIN="${SERVER_BIN:-transaction_server}"

# Leader election timings — match WAN tc netem (100ms RTT).
# Seed gets a short-enough timeout to win first under netem, but followers
# get a generous 50s so they don't spuriously step-down during the delay.
ELECTION_SEED_MS="${ELECTION_SEED_MS:-5000}"
ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-10000}"
ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-15}"
FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER:-true}"

# Host IP list — auto-detect, same pattern as overhead/scalability.
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

# SSH + server-ready knobs (same defaults as scalability/WAN).
SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# Output paths.
RESULTS_DIR="${RESULTS_DIR:-${SCRIPT_DIR}}"
RESULTS_CSV="${RESULTS_DIR}/fault_crash_teeshard.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"
RESET_RESULTS="${RESET_RESULTS:-false}"

# ==================== Fault-inject parameters ====================
echo "[run_leader_crash] DEBUG FAULT_INJECT_SHARDS=[${FAULT_INJECT_SHARDS:-}] FAULT_INJECT_SHARD=[${FAULT_INJECT_SHARD:-}] ENV_SHARDS=[${FAULT_INJECT_SHARDS:-}]" >&2
export FAULT_INJECT_LEADER_CRASH=true
export FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-${FAULT_INJECT_SHARD:-1}}"
echo "[run_leader_crash] DEBUG after export FAULT_INJECT_SHARDS=[${FAULT_INJECT_SHARDS}]" >&2
export FAULT_INJECT_TRIGGER_SEC=10
export FAULT_INJECT_SILENCE_SEC=15

# ==================== QPS sweep ====================
# Single QPS for fault-inject (not a sweep — we only need one time series).
TEESHARD_CRASH_QPS="${TEESHARD_CRASH_QPS:-1000}"

# ==================== Prerequisites ====================
[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }

if [ -z "${HOSTS_CSV}" ]; then
    for f in \
        "${ROOT_DIR}/deployment/priv_ip.txt" \
        "${ROOT_DIR}/deployment_tdx/priv_ip.txt" \
        "${ROOT_DIR}/priv_ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
fi
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty — export HOSTS_CSV=a,b,c,..."; exit 1; }

mkdir -p "${DEBUG_DIR}"

if [ "${RESET_RESULTS}" = "true" ] || [ ! -f "${RESULTS_CSV}" ]; then
    echo "Model,Shards,Replicas,TotalNodes,Duration,Warmup,Batch,Payload,TargetQPS,CrossRatio,EC,Block_TPS,Transaction_TPS,TPS_1s,Latency_avg_us,Latency_p50_us,Latency_p90_us,Latency_p99_us,Latency_p999_us,Latency_max_us,Count,Params" > "${RESULTS_CSV}"
fi

echo "============================================"
echo " TEEShard Leader Crash (fault-inject)"
echo " Shards=${SHARDS} Replicas=${REPLICAS} TotalNodes=$((SHARDS * REPLICAS))"
echo " Fault: iptables DROP leaders of shards [${FAULT_INJECT_SHARDS:-${FAULT_INJECT_SHARD:-1}}]"
echo " Timeline: ${FAULT_INJECT_TRIGGER_SEC}s steady + ${FAULT_INJECT_SILENCE_SEC}s crash + 15s recovery"
echo " Duration=${DURATION_SEC}s  WAN=${WAN_DELAY_MS}ms  EC=${ENABLE_EC}"
echo " CSV: ${RESULTS_CSV}"
echo " Debug: ${DEBUG_DIR}"
echo "============================================"

apply_wan_netem
trap 'clear_wan_netem' EXIT INT TERM

q="${TEESHARD_CRASH_QPS:-1000}"
echo ""
echo "----- Leader Crash: QPS=${q} (per-shard) -----"
run_one_model "${MODEL_NAME}" "${SHARDS}" "${REPLICAS}" "${q}" \
    "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"

echo ""
echo "=== Leader crash sweep done. CSV: ${RESULTS_CSV} ==="
echo "=== To annotate phases for plotting: ==="
echo "  python3 ${FAULT_DIR}/annotate_fault_timeline.py ${RESULTS_CSV}"
