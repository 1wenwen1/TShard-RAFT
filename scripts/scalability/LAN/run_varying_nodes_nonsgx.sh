#!/bin/bash
# ============================================================================
# scalability/LAN/run_varying_nodes_nonsgx.sh
#
# 无 tc netem —— 这是 LAN 基线。
#
# 输出: runtime_stats/scalability/LAN/varying_nodes.csv (追加)
#
# ----------------------------------------------------------------------------
# 本文件由 WAN/run_varying_nodes_nonsgx.sh 改写而来，改动严格限于四处：
#   1. 删除 apply_wan_netem / trap clear_wan_netem EXIT（LAN 不打延迟）
#   2. RESULTS_DIR 指向 scalability/LAN
#   3. 饱和 QPS 换用 LAN 版本变量 (SAT_QPS_*_LAN → SAT_QPS_*)
#   4. 横幅与结束语文字
# 逐字一致，保证两边可直接对比。
#
# 历史: 此前 LAN 目录下的同名文件是 WAN/run_tps_latency_nonsgx.sh 的误放副本，
# 既不做节点扫描、又打 netem、还把结果追加进了 WAN/tps_latency.csv。本次修正。
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCALABILITY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${SCALABILITY_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

# ==================== 节点规模 → shard 配置 (与 WAN 版一致) ====================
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
# LAN: 不做任何网络延迟整形
WAN_DELAY_MS=0
WAN_USE_TC=false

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

RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/LAN}"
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

# LAN: 刻意不调用 apply_wan_netem / clear_wan_netem。
# 若节点上残留着上一次 WAN 实验的 netem，本脚本不会替你清——先手动确认：
#   for ip in <hosts>; do ssh root@$ip 'tc qdisc show dev eth0'; done
# 看到 netem 就先 `tc qdisc del dev eth0 root`，否则这不是 LAN 实验。

echo "================================================================================"
echo "=== Scalability LAN Varying Nodes — NonSGX (gearbox) ==="
echo "node counts: ${NODE_COUNTS[*]}"
echo "gearbox sizes: ${GEARBOX_SHARD_SIZES[*]}  shard nums: ${GEARBOX_SHARD_NUMS[*]}"
echo "LAN (no netem)  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "csv: ${RESULTS_CSV}  (append)"
echo "================================================================================"

# ==================== Gearbox ====================
echo "----- Gearbox LAN varying nodes -----"
MODEL_NAME="gearbox"
SERVER_BIN="transaction_server"
CLIENT_EXTRA_ARGS=""
FORCE_DISTRIBUTED_LEADER="false"

for i in "${!NODE_COUNTS[@]}"; do
    shard_size="${GEARBOX_SHARD_SIZES[$i]}"
    shard_num="${GEARBOX_SHARD_NUMS[$i]}"
    target_nodes="${NODE_COUNTS[$i]}"
    total_nodes=$((shard_num * shard_size))

    # 与其它 non-SGX 脚本保持同一 fallback；model_config.env 里若设了
    # GEARBOX_QUORUM_RATIO，会覆盖这里的默认值（_lib.sh 在最顶部 source 该文件）。
    #
    # 提醒：0.055 在 20 副本/分片下只要求 2 票，两个这样的 quorum 未必相交，
    # 违反 RAFT 安全性。它原本是为"quorum shortcut"消融准备的，除非你明确要测
    # 那个消融，否则建议在 model_config.env 里设成 0.5（等价多数派）或 0.8。
    shard_ratio="${GEARBOX_QUORUM_RATIO:-0.055}"
    shard_seed=15000; big_shard_timeout=60000; wait_sec=30
    # For large shards (>=200), scale the seed window proportionally.  (与 WAN 版一致)
    [ "${shard_size}" -ge 200 ] && shard_seed=20000 && wait_sec=45
    ELECTION_SEED_MS="${shard_seed}"; ELECTION_TIMEOUT_MS="${big_shard_timeout}"; ELECTION_WAIT_SEC="${wait_sec}"
    quorum_ratio="${shard_ratio}"
    quorum_size=$(awk "BEGIN{printf \"%d\", ${shard_size}*${quorum_ratio}+0.9999}")

    # CC 轮的 RTT：WAN 版从 WAN_DELAY_MS 继承 100ms；LAN 没有可继承的网络时延，
    # 所以这里默认 0（关闭）。做 LAN/WAN 对比时要注意：要么两边都关，要么两边
    # 显式给同一个值，否则 CC 会成为混淆变量。
    GEARBOX_HEARTBEAT_BLOCKS="${GEARBOX_HEARTBEAT_BLOCKS:-1}"
    GEARBOX_CC_RTT_MS="${GEARBOX_CC_RTT_MS:-0}"
    SERVER_EXTRA_ARGS="-gearbox_quorum_ratio=${quorum_ratio} -raft_disable_pre_vote=true -gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS} -gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"
    BTHREAD_LEADER=64; BTHREAD_FOLLOWER=12
    MODEL_PARAMS_PREFIX="gearbox_quorum_ratio=${quorum_ratio};gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT};gearbox_quorum_size=${quorum_size};gearbox_heartbeat_blocks=${GEARBOX_HEARTBEAT_BLOCKS};gearbox_cc_rtt_ms=${GEARBOX_CC_RTT_MS}"

    echo ""
    echo "===== gearbox target_nodes=${target_nodes} actual_nodes=${total_nodes} (${shard_num} shards × ${shard_size} replicas) ====="
    run_one_model "gearbox" "${shard_num}" "${shard_size}" "${SAT_QPS_GEARBOX}" \
        "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
done


echo "=== NonSGX LAN varying nodes done. CSV: ${RESULTS_CSV} ==="
