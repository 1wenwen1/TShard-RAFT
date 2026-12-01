#!/bin/bash
# ============================================================================
# run_gearbox.sh — 单模型 Gearbox 实验脚本
# 用法: bash standalone/run_gearbox.sh
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
RUNNER="${ROOT_DIR}/cluster_experiement.sh"
APPEND_CSV="${ROOT_DIR}/append_csv.py"

# ==================== 超参数 (环境变量可覆盖) ====================
MODEL_NAME="${MODEL_NAME:-gearbox}"
SERVER_BIN="${SERVER_BIN:-transaction_server}"
SERVER_EXTRA_ARGS="${SERVER_EXTRA_ARGS:-}"
CLIENT_EXTRA_ARGS="${CLIENT_EXTRA_ARGS:-}"

# 集群连接
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

# 实验矩阵
SHARD_NUM_LIST="${SHARD_NUM_LIST:-2}"
REPLICAS_PER_SHARD_LIST="${REPLICAS_PER_SHARD_LIST:-50}"
TARGET_QPS_LIST="${TARGET_QPS_LIST:-6000,8000,10000,12000,14000}"
MAX_ITEMS_LIST="${MAX_ITEMS_LIST:-400}"

GEARBOX_QUORUM_RATIO="${GEARBOX_QUORUM_RATIO:-0.8}"
GEARBOX_LIVENESS_PERCENT="${GEARBOX_LIVENESS_PERCENT:-20}"

# 网络/工作负载
ENABLE_EC="${ENABLE_EC:-false}"; EC_K="${EC_K:-2}"; EC_M="${EC_M:-1}"
BLOCK_INT="${BLOCK_INT:-10}"; ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CROSS_RATIO_LIST="${CROSS_RATIO_LIST:-0}"; PAYLOAD_SIZE_LIST="${PAYLOAD_SIZE_LIST:-512}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"; TIMEOUT_MS="${TIMEOUT_MS:-20000}"
DURATION_SEC="${DURATION_SEC:-10}"; MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
WARMUP_S="${WARMUP_S:-5}"
BASE_PORT="${BASE_PORT:-8100}"; PORT_STRIDE="${PORT_STRIDE:-100}"

# WAN 网络模拟
WAN_DELAY_MS="${WAN_DELAY_MS:-0}"

# 运行时行为
TARGET_QPS_IS_PER_SHARD="${TARGET_QPS_IS_PER_SHARD:-true}"
FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER:-true}"
RESET_RESULTS="${RESET_RESULTS:-true}"
APPEND_CSV_TIMEOUT_SEC="${APPEND_CSV_TIMEOUT_SEC:-120}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}"
SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"

# 输出路径
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/gearbox}"
RESULTS_CSV="${RESULTS_CSV:-${RESULTS_DIR}/experiment_results.csv}"
DEBUG_DIR="${DEBUG_DIR:-${RESULTS_DIR}/debug}"

# ==================== 辅助函数 ====================
split_csv() { local in=$1; local -n out=$2; IFS=',' read -r -a out <<< "$in"; }

mk_hosts_literal() {
    local needed=$1; local hosts_csv=$2
    split_csv "$hosts_csv" _h
    local arr="HOSTS=("
    for ((i=0; i<needed; i++)); do arr+="\"${_h[$((i % ${#_h[@]}))]}\" "; done
    arr+=")"
    echo "$arr"
}

gearbox_quorum_ratio_for_m() {
    local m=$1
    local q=$(((m * (100 - GEARBOX_LIVENESS_PERCENT) + 99) / 100))
    python3 - "$q" "$m" <<'PY'
import sys; q=int(sys.argv[1]); m=int(sys.argv[2]); print(f"{q/m:.12g}")
PY
}

# ==================== 依赖检查 ====================
[ -f "$RUNNER" ] || { echo "[error] runner not found: $RUNNER"; exit 1; }
[ -f "$APPEND_CSV" ] || { echo "[error] append_csv not found: $APPEND_CSV"; exit 1; }
[ -z "$HOSTS_CSV" ] && {
    for f in "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment/ip.txt" "${ROOT_DIR}/ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=$HOSTS_CSV"; break; }
    done
}
[ -z "$HOSTS_CSV" ] && { echo "[error] HOSTS_CSV is empty"; exit 1; }

mkdir -p "$RESULTS_DIR" "$DEBUG_DIR"
if [ "$RESET_RESULTS" = "true" ]; then
    rm -f "$RESULTS_CSV"
fi
# The CSV header is owned by append_csv.py. Pre-writing a stale copy here is
# how the Block_TPS / EC_* / Raft_Quorum columns went missing before.

# ==================== 主实验循环 ====================
split_csv "$SHARD_NUM_LIST" _shards
split_csv "$REPLICAS_PER_SHARD_LIST" _reps
split_csv "$MAX_ITEMS_LIST" _batches
split_csv "$TARGET_QPS_LIST" _qpses
split_csv "$CROSS_RATIO_LIST" _crosses
split_csv "$PAYLOAD_SIZE_LIST" _payloads

echo "=== Gearbox Experiment ==="
echo "shards=${SHARD_NUM_LIST} reps=${REPLICAS_PER_SHARD_LIST} batches=${MAX_ITEMS_LIST} qps=${TARGET_QPS_LIST}"
echo "cross_ratios=${CROSS_RATIO_LIST} payloads=${PAYLOAD_SIZE_LIST} wan_delay_ms=${WAN_DELAY_MS}"
echo "quorum_ratio=${GEARBOX_QUORUM_RATIO} liveness_pct=${GEARBOX_LIVENESS_PERCENT}"
echo "hosts=${HOSTS_CSV} user=${REMOTE_USER}"
echo "csv=${RESULTS_CSV}"

for s in "${_shards[@]}"; do
  for r in "${_reps[@]}"; do
    for b in "${_batches[@]}"; do
      for q in "${_qpses[@]}"; do
        for cr in "${_crosses[@]}"; do
          for pl in "${_payloads[@]}"; do
        total_nodes=$((s * r))
        effective_qps=$q
        [ "$TARGET_QPS_IS_PER_SHARD" = "true" ] && effective_qps=$((q * s))

        quorum_ratio=$(gearbox_quorum_ratio_for_m "$r")
        quorum_size=$(((r * (100 - GEARBOX_LIVENESS_PERCENT) + 99) / 100))
        server_extra_args="-gearbox_quorum_ratio=${quorum_ratio}"
        params="gearbox_quorum_ratio=${quorum_ratio};gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT};gearbox_quorum_size=${quorum_size};model_shards=${s};model_replicas=${r};total_nodes=${total_nodes};qps_scope=$([ "$TARGET_QPS_IS_PER_SHARD" = "true" ] && echo "per_shard" || echo "total");listed_qps=${q};cross_ratio=${cr};payload=${pl}"

        echo ">>> model=gearbox shards=${s} reps=${r} batch=${b} target_qps=${effective_qps} ratio=${quorum_ratio} cr=${cr} pl=${pl}"
        host_line=$(mk_hosts_literal "$total_nodes" "$HOSTS_CSV")
        tmp=$(mktemp); cp "$RUNNER" "$tmp"

        sed -i "s/^SHARD_NUM=.*/SHARD_NUM=${s}/" "$tmp"
        sed -i "s/^NODE_PER_SHARD=.*/NODE_PER_SHARD=${r}/" "$tmp"
        sed -i "s/^BASE_PORT=.*/BASE_PORT=${BASE_PORT}/" "$tmp"
        sed -i "s/^PORT_STRIDE=.*/PORT_STRIDE=${PORT_STRIDE}/" "$tmp"
        sed -i "s/^ACCOUNT_NUM=.*/ACCOUNT_NUM=${ACCOUNT_NUM}/" "$tmp"
        sed -i "s/^DURATION_SEC=.*/DURATION_SEC=${DURATION_SEC}/" "$tmp"
        sed -i "s/^PAYLOAD_SIZE=.*/PAYLOAD_SIZE=${pl}/" "$tmp"
        sed -i "s/^CLIENT_THREAD_NUM=.*/CLIENT_THREAD_NUM=${CLIENT_THREAD_NUM}/" "$tmp"
        sed -i "s/^TIMEOUT_MS=.*/TIMEOUT_MS=${TIMEOUT_MS}/" "$tmp"
        sed -i "s|^HOSTS=(.*)|${host_line}|" "$tmp"
        sed -i "s|^REMOTE_USER=.*|REMOTE_USER=\"${REMOTE_USER}\"|" "$tmp"
        sed -i "s|^WORK_DIR=.*|WORK_DIR=\"${REMOTE_WORK_DIR}\"|" "$tmp"
        sed -i "s|^LOCAL_WORK_DIR=.*|LOCAL_WORK_DIR=\"${LOCAL_WORK_DIR}\"|" "$tmp"
        sed -i "s|^CLI_BIN=.*|CLI_BIN=\"${CLI_BIN}\"|" "$tmp"
        sed -i "s|^KEY_FILE=.*|KEY_FILE=\"${KEY_FILE}\"|" "$tmp"
        sed -i "s/^CROSS_RATIO=.*/CROSS_RATIO=${cr}/" "$tmp"
        chmod +x "$tmp"

        _run_tag="${MODEL_NAME}_s${s}_r${r}_q${effective_qps}_b${b}_cr${cr}_pl${pl}"
        mkdir -p "${DEBUG_DIR}"

        (
            echo "[auto] cluster runner=${RUNNER}"
            MODEL_NAME="${MODEL_NAME}" \
            ROOT_DIR="${ROOT_DIR}" \
            SERVER_BIN="${SERVER_BIN}" SERVER_EXTRA_ARGS="${server_extra_args}" \
            CLIENT_EXTRA_ARGS="${CLIENT_EXTRA_ARGS}" \
            ENABLE_EC="${ENABLE_EC}" EC_K="${EC_K}" EC_M="${EC_M}" \
            BLOCK_INT="${BLOCK_INT}" MAX_ITEMS="${b}" CROSS_RATIO="${cr}" \
            TARGET_QPS="${effective_qps}" MAX_INFLIGHT="${MAX_INFLIGHT}" \
            FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER}" \
            WARMUP_S="${WARMUP_S}" DURATION_SEC="${DURATION_SEC}" \
            CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM}" TIMEOUT_MS="${TIMEOUT_MS}" \
            SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT}" \
            SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS}" \
            SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}" \
            SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}" \
            SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC}" \
            SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}" \
            SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}" \
            bash "$tmp"
        ) 2>&1 | tee "${DEBUG_DIR}/${_run_tag}.log"
        _cluster_status=${PIPESTATUS[0]}
        if [ "${_cluster_status}" -ne 0 ]; then
            echo "[error] cluster run failed run_tag=${_run_tag} status=${_cluster_status}"
            exit "${_cluster_status}"
        fi
        echo "[cluster] done run_tag=${_run_tag}"

        python3 "$APPEND_CSV" \
            --shards "$s" --reps "$r" --duration "$DURATION_SEC" --warmup "$WARMUP_S" \
            --client-log "${LOCAL_WORK_DIR}/runtime/client_test.log" \
            --batch "$b" --payload "$pl" --qps "$effective_qps" \
            --ec "$ENABLE_EC" --model "$MODEL_NAME" --params "$params" --csv "$RESULTS_CSV"

        rm -f "$tmp"
        echo "[done] gearbox s=${s} r=${r} b=${b} q=${effective_qps} cr=${cr} pl=${pl}"
      done; done; done; done; done; done

echo "=== Gearbox sweep complete. CSV: ${RESULTS_CSV} ==="
