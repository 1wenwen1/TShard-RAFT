#!/bin/bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_ENV_FILE="${ROOT_DIR}/cluster_experiment.env"
ENV_FILE="${1:-${DEFAULT_ENV_FILE}}"
if [ ! -f "${ENV_FILE}" ]; then
    if [ "${ENV_FILE}" != "${DEFAULT_ENV_FILE}" ] && [ -f "${DEFAULT_ENV_FILE}" ]; then
        echo "[warn] env file not found: ${ENV_FILE}; falling back to ${DEFAULT_ENV_FILE}"
        ENV_FILE="${DEFAULT_ENV_FILE}"
    else
        echo "[error] env file not found: ${ENV_FILE}"
        exit 1
    fi
fi

source "${ENV_FILE}"

# Machine-specific settings (host IPs, SSH key, work dirs) live in
# cluster_secrets.env, which is gitignored. It is never required for the local
# single-machine flow, but the distributed runners need HOSTS_CSV from it.
SECRETS_FILE="${SECRETS_FILE:-${ROOT_DIR}/cluster_secrets.env}"
if [ -f "${SECRETS_FILE}" ]; then
    # shellcheck disable=SC1090
    source "${SECRETS_FILE}"
    echo "[auto] loaded secrets from ${SECRETS_FILE}"
fi

# Defaults for a checkout where nothing has been configured yet: keep every
# local path inside the repository instead of the old /root/controller_dist_core.
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"

if [ -z "${HOSTS_CSV:-}" ]; then
    echo "[error] HOSTS_CSV is empty." >&2
    echo "        cp ${ROOT_DIR}/cluster_secrets.env.example ${ROOT_DIR}/cluster_secrets.env" >&2
    echo "        then fill in HOSTS_CSV / KEY_FILE and re-run." >&2
    exit 1
fi
if [ ! -f "${KEY_FILE}" ]; then
    echo "[error] SSH key not found: ${KEY_FILE}" >&2
    echo "        Set KEY_FILE in ${SECRETS_FILE} (the key is never committed)." >&2
    exit 1
fi
if [ ! -x "${CLI_BIN}" ]; then
    echo "[warn] CLI_BIN not executable: ${CLI_BIN}; leader distribution will be skipped"
fi

# The runners expect transaction_server/transaction_client next to the scripts.
if [ ! -x "${ROOT_DIR}/transaction_server" ] && [ -x "${ROOT_DIR}/../build/benchmark/transaction_server" ]; then
    echo "[auto] staging build outputs into ${ROOT_DIR}"
    bash "${ROOT_DIR}/stage_artifacts.sh" || true
fi

CLUSTER_RUNNER="${ROOT_DIR}/cluster_experiement.sh"
[ -f "${CLUSTER_RUNNER}" ] || { echo "[error] cluster runner not found: ${ROOT_DIR}/cluster_experiement.sh"; exit 1; }
echo "[auto] cluster runner=${CLUSTER_RUNNER}"

split_csv() {
    local input=$1
    local -n output=$2
    IFS=',' read -r -a output <<< "${input}"
}

dedupe_array() {
    local -n input=$1
    local -n output=$2
    output=()
    declare -A seen=()
    for item in "${input[@]}"; do
        [ -z "${item}" ] && continue
        if [ -z "${seen[$item]:-}" ]; then
            output+=("${item}")
            seen[$item]=1
        fi
    done
}

mk_hosts_literal() {
    local logical_replicas=$1
    local physical_count=${#HOSTS_ARR[@]}
    [ "${physical_count}" -gt 0 ] || return 1
    local arr="HOSTS=("
    for ((i=0; i<logical_replicas; i++)); do
        idx=$((i % physical_count))
        arr+="\"${HOSTS_ARR[$idx]}\" "
    done
    arr+=")"
    echo "${arr}"
}

choose_divisible_shards() {
    local total_nodes=$1
    local desired_shards=$2
    if [ "${desired_shards}" -lt 1 ]; then
        desired_shards=1
    fi
    local shards=${desired_shards}
    while [ "${shards}" -gt 1 ]; do
        if [ $((total_nodes % shards)) -eq 0 ]; then
            echo "${shards}"
            return
        fi
        shards=$((shards - 1))
    done
    echo 1
}

calc_node_shards() {
    local model_name=$1
    local total_nodes=$2
    python3 "${ROOT_DIR}/calc_node_shards.py" \
        --model "${model_name}" \
        --total-nodes "${total_nodes}" \
        --byzantine-ratio "${NODE_SHARD_BYZANTINE_RATIO:-0.25}" \
        --target-prob "${NODE_SHARD_TARGET_PROB:-0.9999}" \
        --field shards
}

split_csv "${HOSTS_CSV}" HOSTS_ARR
split_csv "${MODEL_LIST:-default}" MODELS_RAW
split_csv "${SHARD_NUM_LIST}" SHARDS_RAW
split_csv "${REPLICAS_PER_SHARD_LIST}" REPS_RAW
split_csv "${MAX_ITEMS_LIST}" BATCHES_RAW
split_csv "${TARGET_QPS_LIST}" QPSES_RAW
APPEND_CSV_TIMEOUT_SEC="${APPEND_CSV_TIMEOUT_SEC:-120}"

dedupe_array MODELS_RAW MODELS
dedupe_array SHARDS_RAW SHARDS
dedupe_array REPS_RAW REPS
dedupe_array BATCHES_RAW BATCHES
dedupe_array QPSES_RAW QPSES

RESULT_DIR="${RESULT_DIR:-${ROOT_DIR}/runtime_stats}"
RESULT_CSV="${RESULT_CSV:-${RESULT_DIR}/experiment_results.csv}"
DEBUG_DIR="${DEBUG_DIR:-${RESULT_DIR}/debug}"
mkdir -p "${RESULT_DIR}" "${DEBUG_DIR}"
# The CSV schema is owned by append_csv.py, which writes HEADER and backs up any
# file with a mismatched schema. Do NOT duplicate the header here: a second,
# stale copy is exactly how the Block_TPS / EC_* / Raft_Quorum columns went
# missing from runs whose CSV had been pre-created by the shell.
if [ "${RESET_RESULTS:-false}" = "true" ]; then
    rm -f "${RESULT_CSV}"
fi

for s in "${SHARDS[@]}"; do
    for r in "${REPS[@]}"; do
        for b in "${BATCHES[@]}"; do
            for q in "${QPSES[@]}"; do
                for model in "${MODELS[@]}"; do
                    current_s="${s}"
                    current_r="${r}"
                    current_ec="${ENABLE_EC:-false}"
                    current_force_distributed_leader="${FORCE_DISTRIBUTED_LEADER:-true}"
                    server_bin="transaction_server"
                    server_extra_args=""
                    client_extra_args=""
                    params="None"
                    params_prefix=""
                    ref_node_count=0

                    case "${model}" in
                        default|teeshard)
                            model_name="default"
                            ;;
                        gearbox)
                            model_name="gearbox"
                            current_s="${GEARBOX_SHARD_NUM:-2}"
                            current_r="${GEARBOX_REPLICA_NUM:-$r}"
                            server_bin="${GEARBOX_SERVER_BIN:-transaction_server}"
                            # Gearbox raises only the log-commit quorum:
                            # q = floor(m*ratio)+1; elections keep the majority.
                            if [ "${GEARBOX_QUORUM_RATIO:-0}" != "0" ]; then
                                server_extra_args="-gearbox_quorum_ratio=${GEARBOX_QUORUM_RATIO}"
                            fi
                            params_prefix="mode=gearbox;gearbox_quorum_ratio=${GEARBOX_QUORUM_RATIO:-0}"
                            current_ec="${GEARBOX_ENABLE_EC:-${ENABLE_EC:-false}}"
                            ;;
                        ahl)
                            model_name="ahl"
                            current_s="${AHL_SHARD_NUM:-$s}"
                            current_r="${AHL_REPLICA_NUM:-$r}"
                            server_bin="${AHL_SERVER_BIN:-transaction_server}"
                            server_extra_args="${AHL_SERVER_EXTRA_ARGS:-}"
                            params_prefix="ec=false;ahl_shard_size_only=true"
                            current_ec="${AHL_ENABLE_EC:-false}"
                            ;;
                        ahl_ref)
                            # AHL with a BFT reference committee R (SIGMOD'19
                            # Sec. 6.2), as opposed to `ahl`, which only mirrors
                            # AHL's shard sizing.
                            model_name="ahl_ref"
                            current_s="${AHL_REF_SHARD_NUM:-8}"
                            current_r="${AHL_REF_REPLICA_NUM:-125}"
                            server_bin="${AHL_REF_SERVER_BIN:-transaction_server_ahlref}"
                            server_extra_args=""
                            current_ec="false"
                            # R is a DEDICATED committee: data shards stay at
                            # SHARD_NUM x NODE_PER_SHARD and RefC adds
                            # ref_node_count replicas on top.
                            ref_node_count="${AHL_REF_NODE_COUNT:-20}"
                            ;;
                        *)
                            echo "[skip] unsupported model: ${model}"
                            continue
                            ;;
                    esac

                    if [ "${REPS_LIST_IS_TOTAL_NODES:-false}" = "true" ]; then
                        total_nodes="${r}"
                        if [ "${CALCULATE_NODE_SHARDS:-false}" = "true" ]; then
                            current_s="$(calc_node_shards "${model_name}" "${total_nodes}")"
                        fi
                        case "${model_name}" in
                            gearbox)
                                if [ "${CALCULATE_NODE_SHARDS:-false}" != "true" ]; then
                                    current_s="$(choose_divisible_shards "${total_nodes}" "${GEARBOX_TOTAL_NODE_SHARDS:-${GEARBOX_SHARD_NUM:-2}}")"
                                fi
                                ;;
                            ahl)
                                if [ "${CALCULATE_NODE_SHARDS:-false}" != "true" ]; then
                                    current_s="$(choose_divisible_shards "${total_nodes}" "${AHL_TOTAL_NODE_SHARDS:-${AHL_SHARD_NUM:-2}}")"
                                fi
                                ;;
                            ahl_ref)
                                # total_nodes counts DATA nodes only; RefC's
                                # ref_node_count replicas are additive.
                                if [ "${CALCULATE_NODE_SHARDS:-false}" != "true" ]; then
                                    current_s="$(choose_divisible_shards "${total_nodes}" "${AHL_REF_TOTAL_NODE_SHARDS:-${AHL_REF_SHARD_NUM:-8}}")"
                                fi
                                ;;
                        esac
                        if [ $((total_nodes % current_s)) -ne 0 ]; then
                            echo "[skip] model=${model_name} total_nodes=${total_nodes} is not divisible by shards=${current_s}"
                            continue
                        fi
                        current_r=$((total_nodes / current_s))
                    else
                        total_nodes=$((current_s * current_r))
                    fi

                    if [ "${model_name}" = "ahl_ref" ]; then
                        # Built here so current_s/current_r are final after the
                        # REPS_LIST_IS_TOTAL_NODES block may have rewritten them.
                        params_prefix="ec=false;proto=ref_committee;ref_group=${AHL_REF_GROUP:-RefC};ref_nodes=${ref_node_count};data_nodes=$((current_s * current_r));total_logical_replicas=$((current_s * current_r + ref_node_count))"
                    fi

                    params="model_shards=${current_s};model_replicas=${current_r};total_nodes=${total_nodes}"
                    if [ "${REPS_LIST_IS_TOTAL_NODES:-false}" = "true" ] && [ "${CALCULATE_NODE_SHARDS:-false}" = "true" ]; then
                        params="node_shard_formula=hypergeom;node_shard_target_prob=${NODE_SHARD_TARGET_PROB:-0.9999};node_shard_byzantine_ratio=${NODE_SHARD_BYZANTINE_RATIO:-0.25};${params}"
                    fi
                    if [ "${TARGET_QPS_IS_PER_SHARD:-false}" = "true" ]; then
                        params="qps_scope=per_shard;listed_qps=${q};${params}"
                    else
                        params="qps_scope=total;listed_qps=${q};${params}"
                    fi
                    if [ -n "${params_prefix}" ]; then
                        params="${params_prefix};${params}"
                    fi

                    target_qps="${q}"
                    if [ "${TARGET_QPS_IS_PER_SHARD:-false}" = "true" ]; then
                        target_qps=$((q * current_s))
                    fi

                    host_line=$(mk_hosts_literal "${total_nodes}") || { echo "[error] HOSTS_CSV is empty"; exit 1; }
                    tmp=$(mktemp)
                    cp "${CLUSTER_RUNNER}" "${tmp}"

                    sed -i "s/^SHARD_NUM=.*/SHARD_NUM=${current_s}/" "${tmp}"
                    sed -i "s/^NODE_PER_SHARD=.*/NODE_PER_SHARD=${current_r}/" "${tmp}"
                    sed -i "s/^BASE_PORT=.*/BASE_PORT=${BASE_PORT}/" "${tmp}"
                    sed -i "s/^PORT_STRIDE=.*/PORT_STRIDE=${PORT_STRIDE}/" "${tmp}"
                    sed -i "s/^ACCOUNT_NUM=.*/ACCOUNT_NUM=${ACCOUNT_NUM}/" "${tmp}"
                    sed -i "s/^DURATION_SEC=.*/DURATION_SEC=${DURATION_SEC}/" "${tmp}"
                    sed -i "s/^PAYLOAD_SIZE=.*/PAYLOAD_SIZE=${PAYLOAD_SIZE}/" "${tmp}"
                    sed -i "s/^CLIENT_THREAD_NUM=.*/CLIENT_THREAD_NUM=${CLIENT_THREAD_NUM}/" "${tmp}"
                    sed -i "s/^TIMEOUT_MS=.*/TIMEOUT_MS=${TIMEOUT_MS}/" "${tmp}"
                    sed -i "s|^HOSTS=(.*)|${host_line}|" "${tmp}"
                    sed -i "s|^REMOTE_USER=.*|REMOTE_USER=\"${REMOTE_USER}\"|" "${tmp}"
                    sed -i "s|^WORK_DIR=.*|WORK_DIR=\"${REMOTE_WORK_DIR}\"|" "${tmp}"
                    sed -i "s|^LOCAL_WORK_DIR=.*|LOCAL_WORK_DIR=\"${LOCAL_WORK_DIR}\"|" "${tmp}"
                    sed -i "s|^CLI_BIN=.*|CLI_BIN=\"${CLI_BIN}\"|" "${tmp}"
                    sed -i "s|^KEY_FILE=.*|KEY_FILE=\"${KEY_FILE}\"|" "${tmp}"

                    run_tag="${model_name}_s${current_s}_r${current_r}_q${target_qps}_b${b}"
                    debug_dir="${DEBUG_DIR}"
                    mkdir -p "${debug_dir}"
                    echo "---------------------------------------------------------------------"
                    echo "[run] model=${model_name} shards=${current_s} reps=${current_r} batch=${b} target_qps=${target_qps}"
                    (
                        echo "[auto] cluster runner=${CLUSTER_RUNNER}"
                        MODEL_NAME="${model_name}" \
                        ROOT_DIR="${ROOT_DIR}" \
                        SERVER_BIN="${server_bin}" \
                        SERVER_EXTRA_ARGS="${server_extra_args}" \
                        CLIENT_EXTRA_ARGS="${client_extra_args}" \
                        REF_NODE_COUNT="${ref_node_count}" \
                        REF_GROUP="${AHL_REF_GROUP:-RefC}" \
                        REF_DEBUG="${AHL_REF_DEBUG:-false}" \
                        ENABLE_EC="${current_ec}" \
                        EC_K="${EC_K}" \
                        EC_M="${EC_M}" \
                        BLOCK_INT="${BLOCK_INT}" \
                        MAX_ITEMS="${b}" \
                        CROSS_RATIO="${CROSS_RATIO}" \
                        TARGET_QPS="${target_qps}" \
                        MAX_INFLIGHT="${MAX_INFLIGHT}" \
                        FORCE_DISTRIBUTED_LEADER="${current_force_distributed_leader}" \
                        WARMUP_S="${WARMUP_S}" \
                        SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT}" \
                        SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS}" \
                        SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL}" \
                        SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX}" \
                        SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}" \
                        SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}" \
                        SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}" \
                        bash "${tmp}"
                    ) 2>&1 | tee "${debug_dir}/${run_tag}.log"
                    cluster_status=${PIPESTATUS[0]}
                    if [ "${cluster_status}" -ne 0 ]; then
                        echo "[error] cluster run failed run_tag=${run_tag} status=${cluster_status}"
                        exit "${cluster_status}"
                    fi
                    echo "[cluster] done run_tag=${run_tag}"

                    echo "[append] start run_tag=${run_tag}"
                    before_rows=0
                    if [ -f "${RESULT_CSV}" ]; then
                        before_rows=$(wc -l < "${RESULT_CSV}")
                    fi
                    if command -v timeout >/dev/null 2>&1; then
                        timeout "${APPEND_CSV_TIMEOUT_SEC}" python3 "${ROOT_DIR}/append_csv.py" \
                            --shards "${current_s}" \
                            --reps "${current_r}" \
                            --duration "${DURATION_SEC}" \
                            --warmup "${WARMUP_S}" \
                            --client-log "${ROOT_DIR}/runtime/client_test.log" \
                            --batch "${b}" \
                            --payload "${PAYLOAD_SIZE}" \
                            --qps "${target_qps}" \
                            --ec "${current_ec}" \
                            --model "${model_name}" \
                            --params "${params}" \
                            --csv "${RESULT_CSV}"
                    else
                        python3 "${ROOT_DIR}/append_csv.py" \
                            --shards "${current_s}" \
                            --reps "${current_r}" \
                            --duration "${DURATION_SEC}" \
                            --warmup "${WARMUP_S}" \
                            --client-log "${ROOT_DIR}/runtime/client_test.log" \
                            --batch "${b}" \
                            --payload "${PAYLOAD_SIZE}" \
                            --qps "${target_qps}" \
                            --ec "${current_ec}" \
                            --model "${model_name}" \
                            --params "${params}" \
                            --csv "${RESULT_CSV}"
                    fi
                    after_rows=0
                    if [ -f "${RESULT_CSV}" ]; then
                        after_rows=$(wc -l < "${RESULT_CSV}")
                    fi
                    if [ "${after_rows}" -le "${before_rows}" ]; then
                        echo "[append][error] CSV row count did not increase for run_tag=${run_tag}: before=${before_rows} after=${after_rows} csv=${RESULT_CSV}"
                        echo "               Check append_csv output above and runtime/Shard*_merged/server.log E2E lines."
                        exit 1
                    fi
                    echo "[append] done run_tag=${run_tag}"

                    if [ -f "${ROOT_DIR}/runtime/client_test.log" ]; then
                        cp "${ROOT_DIR}/runtime/client_test.log" "${debug_dir}/${run_tag}_client.log"
                        echo "[debug] copied client log -> ${debug_dir}/${run_tag}_client.log"
                    else
                        echo "[debug][warn] missing client log: ${ROOT_DIR}/runtime/client_test.log"
                    fi
                    rm -f "${tmp}"
                done
            done
        done
    done
done

# Plotting is best-effort: the measurements are already in ${RESULT_CSV}, and a
# missing plotting dependency must not fail an otherwise successful run.
if [ -f "${ROOT_DIR}/analysis/plot_tps_latency.py" ]; then
    python3 "${ROOT_DIR}/analysis/plot_tps_latency.py" \
        --csv "${RESULT_CSV}" \
        --out-dir "${RESULT_DIR}" \
        --models "$(IFS=','; echo "${MODELS[*]}")" || \
        echo "[warn] TPS/latency plotting failed (install pandas + matplotlib)"
else
    echo "[warn] plotting script not found: ${ROOT_DIR}/analysis/plot_tps_latency.py"
fi
