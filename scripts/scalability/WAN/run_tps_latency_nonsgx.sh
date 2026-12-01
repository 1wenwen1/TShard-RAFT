#!/bin/bash
# ============================================================================
# scalability/WAN/run_tps_latency_nonsgx.sh
# 同 scalability/LAN/run_tps_latency_nonsgx.sh, WAN 环境 (延迟 100ms)
# 输出: runtime_stats/scalability/WAN/tps_latency.csv (追加)
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCALABILITY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${SCALABILITY_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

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
RESULTS_CSV="${RESULTS_DIR}/tps_latency.csv"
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

echo "====================================================================="
echo "csv: ${RESULTS_CSV}"
echo "====================================================================="

echo "----- Gearbox WAN tps_latency -----"
MODEL_NAME="gearbox"; SERVER_BIN="transaction_server"; CLIENT_EXTRA_ARGS=""; FORCE_DISTRIBUTED_LEADER="false"
# [2026-06-11] gearbox WAN 200-node: quorum=ceil(200*ratio)=11 是提交正确的数学下限,
# 但 200M 的 ballot_box 单互斥锁（ballot_box.cpp:55 FIXME "unacceptable critical
# section"）+ 向 199 个 follower 各编一个 AppendEntries+batch → 被这些开销主导,
# 提交延迟 ~1200ms。要测 gearbox 的"quorum 小 → 更快"的正确性,需要把总节点数降到
# 100（50/shard）→ 减小 ballot 分摊和编序开销。本机数不变(5台)且集群吞吐随节点数
# 减少自然更高（每机进程数降低 75%）。
# 切换方式：GEARBOX_SHARD_NUM/GEARBOX_REPLICAS 覆盖（默认 2×50），比如：
#   GEARBOX_SHARD_NUM=2 GEARBOX_REPLICAS=50 bash run_tps_latency_nonsgx.sh
#
# Seed-leader + 小 quorum 保证选举收敛。
# ceil(200*0.8)=160 on top of election. 160 votes across 200 peers with WAN
# RTT + per-machine process contention is >10s, so even the seed node 0 can't
# gather a quorum before its own timeout expires -> term climb -> never elect.
# Fix: use a smaller quorum so election completes in O(1) seconds. With the
# single-candidate seed this is safe (no split-brain) for a stable throughput
# baseline. GEARBOX_QUORUM_RATIO=0.055 -> quorum≈11 < majority, but the seed
# guarantees no competing candidate. Override via env if needed.
GEARBOX_QUORUM_RATIO="${GEARBOX_QUORUM_RATIO:-0.055}"
ELECTION_SEED_MS="${ELECTION_SEED_MS:-15000}"
ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-60000}"
ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-30}"
quorum_ratio="${GEARBOX_QUORUM_RATIO}"
quorum_size=$(awk "BEGIN{printf \"%d\", ${NONSGX_REPLICAS}*${quorum_ratio}+0.9999}")
# [2026-06-11] Gearbox extra CC communication round (DMMNT22 §5.3): every
# heartbeat_blocks committed blocks the leader blocks for one simulated
# shard<->Control-Chain RTT, so GearBox pays the coordination cost its quorum
# shortcut would otherwise dodge. WITHOUT this, gearbox P90 == teeshard (no
# extra round applied). heartbeat_blocks=1 → charge it every block.
GEARBOX_HEARTBEAT_BLOCKS="${GEARBOX_HEARTBEAT_BLOCKS:-1}"
GEARBOX_CC_RTT_MS="${GEARBOX_CC_RTT_MS:-${WAN_DELAY_MS:-100}}"
SERVER_EXTRA_ARGS="-gearbox_quorum_ratio=${quorum_ratio} -raft_disable_pre_vote=true -gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS} -gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"
# Role-based bthread: 200 processes per box all default to bthread_concurrency=#
# cores → ~1600 worker threads on 8 cores evicts the leader's threads → the
# one process that drives 199 replicators starves.  Give the leader a large pool
# to feed 199 channels; followers need only 1 (heartbeat + rare vote).
BTHREAD_LEADER="${BTHREAD_LEADER:-64}"; BTHREAD_FOLLOWER="${BTHREAD_FOLLOWER:-12}"
BTHREAD_LEADER="${BTHREAD_LEADER:-64}"; BTHREAD_FOLLOWER="${BTHREAD_FOLLOWER:-12}"
MODEL_PARAMS_PREFIX="gearbox_quorum_ratio=${quorum_ratio};gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT};gearbox_quorum_size=${quorum_size};gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS};gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"
split_csv "${QPS_LIST_STANDARD_WAN}" _qpses
for q in "${_qpses[@]}"; do
    run_one_model "gearbox" "${NONSGX_SHARDS}" "${NONSGX_REPLICAS}" "${q}" "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
done


echo "=== NonSGX WAN tps_latency sweep done. CSV: ${RESULTS_CSV} ==="
