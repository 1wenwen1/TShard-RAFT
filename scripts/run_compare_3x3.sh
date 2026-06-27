#!/bin/bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

ENV_FILE="${1:-./cluster_experiment.env}"
if [ ! -f "${ENV_FILE}" ]; then
    echo "[error] config file not found: ${ENV_FILE}" >&2
    exit 1
fi

TMP_ENV="$(mktemp)"
cleanup() {
    rm -f "${TMP_ENV}"
}
trap cleanup EXIT

cp "${ENV_FILE}" "${TMP_ENV}"

set_env() {
    local key="$1"
    local value="$2"
    if grep -q "^${key}=" "${TMP_ENV}"; then
        sed -i "s|^${key}=.*|${key}=${value}|" "${TMP_ENV}"
    else
        echo "${key}=${value}" >> "${TMP_ENV}"
    fi
}

# TEEShard/AHL run as 3 shards x 3 replicas on the first three hosts from
# HOSTS_CSV. Gearbox defaults to fewer shards, mirroring the large-scale
# controller_dist_core comparison.
set_env MODEL_LIST "default,gearbox,ahl"
set_env SHARD_NUM_LIST "3"
set_env REPLICAS_PER_SHARD_LIST "3"
set_env GEARBOX_SHARD_NUM "${COMPARE_GEARBOX_SHARD_NUM:-2}"
set_env GEARBOX_REPLICA_NUM "${COMPARE_GEARBOX_REPLICA_NUM:-3}"
set_env GEARBOX_SERVER_BIN "${COMPARE_GEARBOX_SERVER_BIN:-transaction_server}"
set_env GEARBOX_QUORUM_RATIO "${COMPARE_GEARBOX_QUORUM_RATIO:-0}"

# Small comparison sweep. Override from the environment before invoking this
# wrapper when a wider sweep is needed.
set_env MAX_ITEMS_LIST "${COMPARE_MAX_ITEMS_LIST:-100}"
set_env TARGET_QPS_LIST "${COMPARE_TARGET_QPS_LIST:-1000,2000,3000,4000}"
set_env DURATION_SEC "${COMPARE_DURATION_SEC:-20}"
set_env WARMUP_S "${COMPARE_WARMUP_S:-5}"
set_env CROSS_RATIO "${COMPARE_CROSS_RATIO:-50}"
set_env PAYLOAD_SIZE "${COMPARE_PAYLOAD_SIZE:-512}"
set_env CLIENT_THREAD_NUM "${COMPARE_CLIENT_THREAD_NUM:-64}"
set_env MAX_INFLIGHT "${COMPARE_MAX_INFLIGHT:-200000}"
set_env BLOCK_INT "${COMPARE_BLOCK_INT:-10}"
set_env TARGET_QPS_IS_PER_SHARD "${COMPARE_TARGET_QPS_IS_PER_SHARD:-true}"
set_env ENABLE_EC "false"
set_env RESET_RESULTS "${COMPARE_RESET_RESULTS:-true}"

source "${TMP_ENV}"
LOCAL_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
GEARBOX_REQUIRED_BIN="${GEARBOX_SERVER_BIN:-transaction_server}"
for required in transaction_client transaction_server "${GEARBOX_REQUIRED_BIN}" transaction_server_ahl append_csv.py cluster_experiement.sh; do
    if [ ! -e "${LOCAL_DIR}/${required}" ]; then
        echo "[error] required file missing before experiment: ${LOCAL_DIR}/${required}" >&2
        echo "        build/sync binaries first, then rerun this wrapper." >&2
        exit 1
    fi
done

echo "=== TEEShard vs Gearbox vs AHL 3x3 comparison ==="
echo "Config: ${TMP_ENV}"
echo "Models: default, gearbox, ahl"
echo "Topology: TEEShard/AHL 3x3; Gearbox ${COMPARE_GEARBOX_SHARD_NUM:-2}x${COMPARE_GEARBOX_REPLICA_NUM:-3}"
echo "QPS list: ${COMPARE_TARGET_QPS_LIST:-1000,2000,3000,4000}"
echo "QPS mode: TARGET_QPS_IS_PER_SHARD=${COMPARE_TARGET_QPS_IS_PER_SHARD:-true}"

bash "${ROOT_DIR}/cluster_experiment_auto.sh" "${TMP_ENV}"
