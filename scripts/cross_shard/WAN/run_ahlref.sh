#!/bin/bash
# ============================================================================
# cross_shard/WAN/run_ahlref.sh
# 用法: bash cross_shard/WAN/run_ahlref.sh
#
# 实验: AHL with a BFT reference committee (R) — cross-shard transaction ratio
#       sweep (WAN only)
#
# 与同目录的 run.sh 的区别:
#   run.sh       — TEEShard (default), TEEShard 的 shard 表, P90_Intra/P90_Cross 拆分
#   run_ahlref.sh— AHL + RefC (transaction_server_ahlref), AHL 的 shard 表,
#                  同一个拆分解析器 append_csv_cross_ratio.py
#
# 为什么要单独一个文件而不是改 run.sh: run.sh 的结果 CSV 与既有 TEEShard
# cross-shard 实验共用, 改它会把两批数据混在一起. 本文件的 CSV 路径独立.
#
# 模型: ahl_ref — 8 数据分片 × 125 + 一个**独立的** 125 节点 RefC 委员会
# 可变参数: cross_ratio = 0, 10, 30, 50, 100
#   0   = 纯分片内 (intra) 基线 —— 非跨链数据的来源
#   100 = 全跨链 —— 跨链数据的来源
# 节点规模: 100, 200, 500, 1000 (与 scalability 的 AHL 表一致)
#   - 100  nodes: 2 shards × 50  + RefC 50   = 150
#   - 200  nodes: 2 shards × 100 + RefC 100  = 300
#   - 500  nodes: 4 shards × 125 + RefC 125  = 625
#   - 1000 nodes: 8 shards × 125 + RefC 125  = 1125
#   RefC 恒等于"一个分片那么多节点", 这是 AHL 原论文 / ByShard 的口径.
#   注意总逻辑副本数 > 数据节点数: R 是**额外**的委员会, 不是从数据分片里划出来的.
# 输出: runtime_stats/scalability/cross_shard/WAN/cross_shard_ahlref.csv
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CROSS_SHARD_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SCALABILITY_DIR="$(cd "${CROSS_SHARD_DIR}/../scalability" && pwd)"
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

ROOT_DIR="$(cd "${CROSS_SHARD_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
# 拆分解析器: 同时产出 P90_Intra_ms 与 P90_Cross_ms, 这是"跨链 / 非跨链"分开看的前提.
# (append_csv.py 只给一个混合的 P90_Latency_ms.)
APPEND_CSV="${ROOT_DIR}/append_csv_cross_ratio.py"

# ==================== 节点规模 → AHL shard 配置 ====================
# 与 scalability/LAN/run_varying_nodes_sgx.sh 的 AHL 表保持一致.
# 可用 *_OVERRIDE 只跑其中一个规模, 例如只跑 1000 节点主力场景:
#   NODE_COUNTS_OVERRIDE="1000" AHL_SHARD_SIZES_OVERRIDE="125" \
#   AHL_SHARD_NUMS_OVERRIDE="8" REF_NODE_COUNTS_OVERRIDE="125" \
#   bash cross_shard/WAN/run_ahlref.sh
IFS=' ' read -r -a NODE_COUNTS      <<< "${NODE_COUNTS_OVERRIDE:-100 200 500 1000}"
IFS=' ' read -r -a AHL_SHARD_SIZES  <<< "${AHL_SHARD_SIZES_OVERRIDE:-50 100 125 125}"
IFS=' ' read -r -a AHL_SHARD_NUMS   <<< "${AHL_SHARD_NUMS_OVERRIDE:-2 2 4 8}"
# RefC 规模 = 一个分片的节点数 (AHL 原论文 / ByShard 口径).
IFS=' ' read -r -a REF_NODE_COUNTS  <<< "${REF_NODE_COUNTS_OVERRIDE:-50 100 125 125}"

# 四个表必须等长, 否则下面按下标取值会静默错配.
if [ "${#NODE_COUNTS[@]}" -ne "${#AHL_SHARD_SIZES[@]}" ] \
   || [ "${#NODE_COUNTS[@]}" -ne "${#AHL_SHARD_NUMS[@]}" ] \
   || [ "${#NODE_COUNTS[@]}" -ne "${#REF_NODE_COUNTS[@]}" ]; then
    echo "[error] node/shard/refc 表的长度不一致:"
    echo "        NODE_COUNTS=${NODE_COUNTS[*]}"
    echo "        AHL_SHARD_SIZES=${AHL_SHARD_SIZES[*]}"
    echo "        AHL_SHARD_NUMS=${AHL_SHARD_NUMS[*]}"
    echo "        REF_NODE_COUNTS=${REF_NODE_COUNTS[*]}"
    exit 1
fi

# ==================== 实验参数 ====================
# 100 单独列出: 它是"全跨链"端点. 0 是"纯分片内"基线.
CROSS_RATIOS="0,10,30,50,100"
SAT_QPS_PER_SHARD="${SAT_QPS_AHL_WAN:-600}"
FIXED_BATCH=400
FIXED_PAYLOAD=512
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
WAN_DELAY_MS=100
WAN_USE_TC="${WAN_USE_TC:-true}"
# AHL 一律关闭 EC (与 cluster_experiment.env 的 AHL_ENABLE_EC=false 一致).
ENABLE_EC=false
ENABLE_EC_SET=1
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"

# ==================== 远程环境 ====================
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-30}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-300}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# 输出路径 — 与 run.sh 的 CSV 分开, 绝不互相覆盖
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/cross_shard/WAN}"
RESULTS_CSV="${RESULTS_CSV:-${RESULTS_DIR}/cross_shard_ahlref.csv}"
DEBUG_DIR="${DEBUG_DIR:-${RESULTS_DIR}/debug_ahlref}"

# ==================== 依赖检查 ====================
[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }
# RefC 是本次实验的核心, runner 必须支持它. 缺了 ref_peer_host 说明 runner 太旧.
if ! grep -q "ref_peer_host" "${RUNNER}"; then
    echo "[error] cluster runner has no RefC support: ${RUNNER} missing ref_peer_host()"
    echo "        AHL-reference-committee runs need the RefC wiring in cluster_experiement.sh."
    exit 1
fi
[ -z "${HOSTS_CSV}" ] && {
    for f in "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment/ip.txt" "${ROOT_DIR}/ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
}
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty"; exit 1; }

mkdir -p "${DEBUG_DIR}"
RESET_RESULTS="${RESET_RESULTS:-true}"
init_csv "${RESULTS_CSV}" "${RESET_RESULTS}"

apply_wan_netem
trap clear_wan_netem EXIT

# ==================== 主循环 ====================
echo "================================================================================"
echo "=== AHL + RefC Cross-Shard Ratio Sweep — WAN ==="
echo "node counts (data): ${NODE_COUNTS[*]}"
echo "ahl shard sizes:    ${AHL_SHARD_SIZES[*]}"
echo "ahl shard nums:     ${AHL_SHARD_NUMS[*]}"
echo "refc node counts:   ${REF_NODE_COUNTS[*]}"
echo "cross_ratios:       ${CROSS_RATIOS}   (0=intra baseline, 100=all cross)"
echo "sat QPS: ${SAT_QPS_PER_SHARD}/shard  batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}"
echo "WAN_DELAY_MS=${WAN_DELAY_MS}   EC=${ENABLE_EC}"
echo "csv: ${RESULTS_CSV}"
echo "================================================================================"

split_csv "${CROSS_RATIOS}" _cross_ratios

for i in "${!NODE_COUNTS[@]}"; do
    total_nodes="${NODE_COUNTS[$i]}"
    shard_size="${AHL_SHARD_SIZES[$i]}"
    shard_num="${AHL_SHARD_NUMS[$i]}"
    ref_nodes="${REF_NODE_COUNTS[$i]}"

    echo ""
    echo "===== Data Nodes: ${total_nodes} (${shard_num} shards × ${shard_size}) + RefC ${ref_nodes} = $((total_nodes + ref_nodes)) logical ====="

    for cr in "${_cross_ratios[@]}"; do
        MODEL_NAME="ahl_ref"
        SERVER_BIN="transaction_server_ahlref"
        SERVER_EXTRA_ARGS=""
        CLIENT_EXTRA_ARGS=""
        FORCE_DISTRIBUTED_LEADER="true"
        # RefC 的三个开关. REF_NODE_COUNT=0 会让 runner 退回纯 TEEShard 行为.
        REF_NODE_COUNT="${ref_nodes}"
        REF_GROUP="RefC"
        REF_DEBUG="${REF_DEBUG:-false}"
        # 写进 CSV 的 params, 让 1125 vs 1000 这件事在数据里可见.
        MODEL_PARAMS_PREFIX="proto=ref_committee;ref_group=RefC;ref_nodes=${ref_nodes};data_nodes=$((shard_num * shard_size));total_logical_replicas=$((shard_num * shard_size + ref_nodes))"

        run_one_model "ahl_ref" "${shard_num}" "${shard_size}" "${SAT_QPS_PER_SHARD}" \
            "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${cr}"
    done
done

echo ""
echo "=== AHL+RefC cross-shard WAN sweep done. CSV: ${RESULTS_CSV} ==="
echo "    P90_Intra_ms = 非跨链, P90_Cross_ms = 跨链; cross_ratio=0 行是纯 intra, =100 行是纯 cross."
