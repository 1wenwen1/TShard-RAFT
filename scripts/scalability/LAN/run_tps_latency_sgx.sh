#!/bin/bash
# ============================================================================
# scalability/LAN/run_tps_latency_sgx.sh
# 用法: bash scalability/LAN/run_tps_latency_sgx.sh
#
# 实验: throughput vs latency (LAN)
# 拓扑: 由 scalability/model_config.env 定义
# 输出: runtime_stats/scalability/LAN/tps_latency.csv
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
if [ "${USE_AHL_REF:-true}" = "true" ]; then
    AHL_MODEL_NAME="ahl_ref"
    AHL_BIN="${AHL_REF_SERVER_BIN:-transaction_server_ahlref}"
else
    AHL_MODEL_NAME="ahl"
    AHL_BIN="transaction_server"
fi
MODELS=("default" "${AHL_MODEL_NAME}")
MODEL_SHARDS=( "${TEESHARD_SHARD_NUM:-25}"   "${AHL_SHARD_NUM:-8}" )
MODEL_REPLICAS=( "${TEESHARD_REPLICAS:-40}" "${AHL_REPLICAS:-125}" )
MODEL_QPS_LIST=( "${TEESHARD_QPS_LIST_LAN:-200,500,1000,2000,3000,4000,5000}" "${AHL_QPS_LIST_LAN:-200,500,1000,2000,3000,4000,5000}" )
MODEL_BINS=("transaction_server" "${AHL_BIN}")
MODEL_EXTRA_ARGS=("" "")
MODEL_CLIENT_ARGS=("" "")
MODEL_FORCE_LEADER=("true" "true")

FIXED_BATCH=400
FIXED_PAYLOAD=512
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true

# 远程环境
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

# 输出路径
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/LAN}"
RESULTS_CSV="${RESULTS_DIR}/tps_latency.csv"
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

echo "================================================================="
echo "=== Scalability LAN TPS-Latency — TEEShard + AHL ==="
echo "TEEShard: ${TEESHARD_SHARD_NUM}×${TEESHARD_REPLICAS}  QPS=${TEESHARD_QPS_LIST_LAN}/shard"
echo "AHL:      ${AHL_SHARD_NUM}×${AHL_REPLICAS}       QPS=${AHL_QPS_LIST_LAN}/shard"
echo "batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}  cross_ratio=${CROSS_RATIO}"
echo "csv: ${RESULTS_CSV}"
echo "================================================================="

for idx in "${!MODELS[@]}"; do
    model="${MODELS[$idx]}"; s="${MODEL_SHARDS[$idx]}"; r="${MODEL_REPLICAS[$idx]}"
    MODEL_NAME="${model}"; SERVER_BIN="${MODEL_BINS[$idx]}"; SERVER_EXTRA_ARGS="${MODEL_EXTRA_ARGS[$idx]}"
    CLIENT_EXTRA_ARGS="${MODEL_CLIENT_ARGS[$idx]}"; FORCE_DISTRIBUTED_LEADER="${MODEL_FORCE_LEADER[$idx]}"
    if [ "${model}" = "ahl_ref" ]; then
        REF_NODE_COUNT="${AHL_REF_NODE_COUNT:-20}"
        REF_GROUP="${AHL_REF_GROUP:-RefC}"
        REF_DEBUG="${AHL_REF_DEBUG:-false}"
        MODEL_PARAMS_PREFIX="ref_committee=true;ref_group=${REF_GROUP};ref_nodes=${REF_NODE_COUNT}"
    else
        REF_NODE_COUNT=0
        MODEL_PARAMS_PREFIX=""
    fi
    split_csv "${MODEL_QPS_LIST[$idx]}" _qpses
    for q in "${_qpses[@]}"; do
        run_one_model "${model}" "${s}" "${r}" "${q}" "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"
    done
done

echo "=== tps_latency sweep done. CSV: ${RESULTS_CSV} ==="
