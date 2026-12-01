#!/bin/bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Everything below expects transaction_server/transaction_client next to the
# scripts; a normal cmake build puts them under ../build instead.
if [ ! -x "${ROOT_DIR}/transaction_server" ] && [ -x "${ROOT_DIR}/../build/benchmark/transaction_server" ]; then
    echo "[run] staging build outputs into ${ROOT_DIR}"
    bash "${ROOT_DIR}/stage_artifacts.sh" || true
fi
ENV_FILE="${ROOT_DIR}/cluster_experiment.env"
# Machine-specific settings (HOSTS_CSV, KEY_FILE) live in the gitignored
# secrets file; load it so a plain `bash run_varying_batchsize.sh` works.
if [ -f "${ROOT_DIR}/cluster_secrets.env" ]; then
    # shellcheck disable=SC1091
    source "${ROOT_DIR}/cluster_secrets.env"
fi
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
RESULT_DIR="${BATCH_RESULT_DIR:-${ROOT_DIR}/runtime_stats/batchsize}"
RESULT_CSV="${RESULT_DIR}/experiment_results.csv"
DEBUG_DIR="${RESULT_DIR}/debug"
export RESULT_DIR RESULT_CSV DEBUG_DIR

BATCH_SIZE_LIST="${BATCH_SIZE_LIST:-50,100,200,400,800}"
QPS_LIST="${QPS_LIST:-8000}"
TARGET_QPS_IS_PER_SHARD="${TARGET_QPS_IS_PER_SHARD:-true}"
TEESHARD_SHARDS="${TEESHARD_SHARDS:-5}"
GEARBOX_SHARDS="${GEARBOX_SHARDS:-2}"
AHL_SHARDS="${AHL_SHARDS:-2}"
REPLICAS_PER_SHARD="${REPLICAS_PER_SHARD:-20}"
TOTAL_LOGICAL_REPLICAS="${TOTAL_LOGICAL_REPLICAS:-$((TEESHARD_SHARDS * REPLICAS_PER_SHARD))}"
RUN_MODELS="${MODEL_LIST:-default,gearbox,ahl}"
GEARBOX_REPLICAS_WAS_SET="${GEARBOX_REPLICAS+x}"
if [ -z "${GEARBOX_REPLICAS_WAS_SET}" ] && [ $((TOTAL_LOGICAL_REPLICAS % GEARBOX_SHARDS)) -ne 0 ]; then
    echo "[error] total logical replicas ${TOTAL_LOGICAL_REPLICAS} is not divisible by Gearbox shards ${GEARBOX_SHARDS}"
    echo "        Set GEARBOX_REPLICAS explicitly."
    exit 1
fi
GEARBOX_REPLICAS="${GEARBOX_REPLICAS:-$((TOTAL_LOGICAL_REPLICAS / GEARBOX_SHARDS))}"
AHL_REPLICAS_WAS_SET="${AHL_REPLICAS+x}"
if [ -z "${AHL_REPLICAS_WAS_SET}" ] && [ $((TOTAL_LOGICAL_REPLICAS % AHL_SHARDS)) -ne 0 ]; then
    echo "[error] total logical replicas ${TOTAL_LOGICAL_REPLICAS} is not divisible by AHL shards ${AHL_SHARDS}"
    echo "        Set AHL_REPLICAS explicitly."
    exit 1
fi
AHL_REPLICAS="${AHL_REPLICAS:-$((TOTAL_LOGICAL_REPLICAS / AHL_SHARDS))}"
DURATION_SEC="${DURATION_SEC:-10}"
PAYLOAD_SIZE="${PAYLOAD_SIZE:-512}"
CROSS_RATIO="${CROSS_RATIO:-0}"
WARMUP_S="${WARMUP_S:-5}"
RESET_RESULTS="${RESET_RESULTS:-true}"
INCLUDE_CONTROLLER_HOST="${INCLUDE_CONTROLLER_HOST:-false}"

dedupe_csv() {
    local input=$1
    local out=""
    declare -A seen=()
    IFS=',' read -r -a items <<< "${input}"
    for item in "${items[@]}"; do
        [ -z "${item}" ] && continue
        if [ -z "${seen[$item]:-}" ]; then
            [ -n "${out}" ] && out+=","
            out+="${item}"
            seen[$item]=1
        fi
    done
    echo "${out}"
}

models_include() {
    [[ ",${RUN_MODELS}," == *",$1,"* ]]
}

if [ ! -f "${ENV_FILE}" ]; then
    echo "[error] env file not found: ${ENV_FILE}"
    exit 1
fi

if [ -z "${HOSTS_CSV:-}" ]; then
    IP_FILE="${ROOT_DIR}/deployment/priv_ip.txt"
    [ -s "${IP_FILE}" ] || IP_FILE="${ROOT_DIR}/deployment/ip.txt"
    [ -s "${IP_FILE}" ] || IP_FILE="${ROOT_DIR}/ip.txt"
    if [ ! -s "${IP_FILE}" ]; then
        echo "[error] set HOSTS_CSV or provide deployment/priv_ip.txt, deployment/ip.txt, or ip.txt"
        exit 1
    fi
    file_hosts="$(paste -sd ',' "${IP_FILE}")"
    if [ "${INCLUDE_CONTROLLER_HOST}" = "true" ]; then
        local_ip="$(hostname -I | awk '{print $1}')"
        HOSTS_CSV="$(dedupe_csv "${local_ip},${file_hosts}")"
    else
        HOSTS_CSV="$(dedupe_csv "${file_hosts}")"
    fi
fi

required_files=(
    "${ROOT_DIR}/transaction_client"
    "${ROOT_DIR}/transaction_server"
)
for required in "${required_files[@]}"; do
    if [ ! -x "${required}" ]; then
        echo "[error] required executable missing or not executable: ${required}"
        echo "        Build/sync artifacts first, for example from braft root:"
        echo "        bash ${ROOT_DIR}/stage_artifacts.sh  (or: bash setup.sh build)"
        exit 1
    fi
done

set_env() {
    local key=$1
    local val=$2
    if grep -q "^${key}=" "${ENV_FILE}"; then
        sed -i "s|^${key}=.*|${key}=${val}|" "${ENV_FILE}"
    else
        echo "${key}=${val}" >> "${ENV_FILE}"
    fi
}

sync_nodes() {
    echo "=== Syncing benchmark binaries/libs to participant nodes ==="
    declare -A seen=()
    IFS=',' read -r -a hosts <<< "${HOSTS_CSV}"
    for ip in "${hosts[@]}"; do
        [ -z "${ip}" ] && continue
        if [ -n "${seen[$ip]:-}" ]; then
            continue
        fi
        seen[$ip]=1
        ssh -n -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 root@"${ip}" "mkdir -p ${REMOTE_WORK_DIR}"
        binaries=("${ROOT_DIR}/transaction_server" "${ROOT_DIR}/transaction_client")
        rsync -az -e "ssh -i ${KEY_FILE} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null" \
            "${binaries[@]}" root@"${ip}":${REMOTE_WORK_DIR}/
        if [ -d "${ROOT_DIR}/libs" ]; then
            rsync -az --delete -e "ssh -i ${KEY_FILE} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null" \
                "${ROOT_DIR}/libs/" root@"${ip}":${REMOTE_WORK_DIR}/libs/
        fi
    done
}

mkdir -p "${RESULT_DIR}"

cp "${ENV_FILE}" "${ENV_FILE}.bak"
restore_env() {
    mv "${ENV_FILE}.bak" "${ENV_FILE}"
}
trap restore_env EXIT

set_env HOSTS_CSV "${HOSTS_CSV}"
set_env MODEL_LIST "${RUN_MODELS}"
set_env SHARD_NUM_LIST "${TEESHARD_SHARDS}"
set_env GEARBOX_SHARD_NUM "${GEARBOX_SHARDS}"
set_env AHL_SHARD_NUM "${AHL_SHARDS}"
set_env REPLICAS_PER_SHARD_LIST "${REPLICAS_PER_SHARD}"
set_env GEARBOX_REPLICA_NUM "${GEARBOX_REPLICAS}"
set_env AHL_REPLICA_NUM "${AHL_REPLICAS}"
set_env GEARBOX_SERVER_BIN "transaction_server"
set_env AHL_SERVER_BIN "transaction_server"
set_env AHL_SERVER_EXTRA_ARGS ""
set_env AHL_ENABLE_EC "false"
set_env MAX_ITEMS_LIST "${BATCH_SIZE_LIST}"
set_env TARGET_QPS_LIST "${QPS_LIST}"
set_env TARGET_QPS_IS_PER_SHARD "${TARGET_QPS_IS_PER_SHARD}"
set_env DURATION_SEC "${DURATION_SEC}"
set_env WARMUP_S "${WARMUP_S}"
set_env PAYLOAD_SIZE "${PAYLOAD_SIZE}"
set_env CROSS_RATIO "${CROSS_RATIO}"
set_env ENABLE_EC "false"
set_env RESET_RESULTS "${RESET_RESULTS}"
set_env RESULT_DIR "${RESULT_DIR}"
set_env RESULT_CSV "${RESULT_CSV}"
set_env DEBUG_DIR "${RESULT_DIR}/debug"
set_env FORCE_DISTRIBUTED_LEADER "true"
set_env LOCAL_WORK_DIR "${ROOT_DIR}"
set_env REMOTE_USER "root"
set_env REMOTE_WORK_DIR "${REMOTE_WORK_DIR}"
set_env CLI_BIN "${ROOT_DIR}/bin/braft_cli"

echo "models=${RUN_MODELS}"
echo "batch_sizes=${BATCH_SIZE_LIST}"
echo "qps=${QPS_LIST}"
echo "target_qps_is_per_shard=${TARGET_QPS_IS_PER_SHARD}"
echo "result_dir=${RESULT_DIR}"
echo "TEEShard shards=${TEESHARD_SHARDS}, Gearbox shards=${GEARBOX_SHARDS}, AHL shards=${AHL_SHARDS}"
echo "replicas=${REPLICAS_PER_SHARD}, gearbox_replicas=${GEARBOX_REPLICAS}, ahl_replicas=${AHL_REPLICAS}"
echo "hosts=${HOSTS_CSV}"

sync_nodes

echo "=== Running batch-size sweep ==="
bash "${ROOT_DIR}/cluster_experiment_auto.sh"

echo "=== Plotting batch-size effects ==="
# Plotting is best-effort; the CSV above is the deliverable.
if [ -f "${ROOT_DIR}/plot_varying_batchsize.py" ]; then
    python3 "${ROOT_DIR}/plot_varying_batchsize.py" \
        --csv "${RESULT_CSV}" \
        --out-dir "${RESULT_DIR}" \
        --models "${RUN_MODELS}" || \
        echo "[warn] batch-size plotting failed (install pandas + matplotlib)"
else
    echo "[warn] plotting script not found: ${ROOT_DIR}/plot_varying_batchsize.py"
    echo "[warn] skipping plots; results are in ${RESULT_CSV}"
fi

echo "=== Done ==="
echo "CSV: ${RESULT_CSV}"
echo "Plots:"
echo "  ${RESULT_DIR}/batchsize_tps_model_comparison.png"
echo "  ${RESULT_DIR}/batchsize_latency_model_comparison.png"
