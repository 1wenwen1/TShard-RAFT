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

CLUSTER_RUNNER="${ROOT_DIR}/cluster_experiement.sh"
[ -f "${CLUSTER_RUNNER}" ] || { echo "[error] cluster runner not found: ${ROOT_DIR}/cluster_experiement.sh"; exit 1; }
echo "[auto] cluster runner=${CLUSTER_RUNNER}"
CLUSTER_RUNNER_MARKER="kronos_controller_readiness_gate_v2"
if ! grep -q "${CLUSTER_RUNNER_MARKER}" "${CLUSTER_RUNNER}"; then
    echo "[error] cluster runner is stale: ${CLUSTER_RUNNER} missing ${CLUSTER_RUNNER_MARKER}"
    echo "        Sync controller_dist_core/cluster_experiement.sh before running Kronos experiments."
    exit 1
fi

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

gearbox_quorum_ratio_for_m() {
    local committee_size=$1
    local liveness_percent="${GEARBOX_LIVENESS_PERCENT:-20}"
    local quorum=$(((committee_size * (100 - liveness_percent) + 99) / 100))
    python3 - "$quorum" "$committee_size" <<'PY'
import sys
q = int(sys.argv[1])
m = int(sys.argv[2])
print(f"{q / m:.12g}")
PY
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
if [ "${RESET_RESULTS:-false}" = "true" ] || [ ! -f "${RESULT_CSV}" ]; then
    echo "Model,Params,Target_QPS,Shards,Nodes,Payload,Batch,Real_TPS,Server_All_TPS,Client_Avg_TPS,Final_InFlight,Measure_Seconds,Drain_Seconds,P90_Latency_ms,Mempool_Intra_ms,Consensus1_Intra_ms,Coord_RPC_ms,Prep_Mem_ms,Prep_Cons_ms,Commit_RPC_ms,Com_Mem_ms,Com_Cons_ms,PhaseSum_ms,Client_RPC_ms,Ingress_Queue_ms,Batch_Wait_ms,Block_Build_ms,Consensus_Commit_ms,App_Apply_ms,Protocol_Internal_ms,Kronos_PRBC_ms,Kronos_ACS_ms,Kronos_VACS_ms,Kronos_VOTE_ms,Kronos_LD_ms,Kronos_SIGN_ms,Matched_Lines,Measure_Matched_Lines" > "${RESULT_CSV}"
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

                    case "${model}" in
                        default|teeshard)
                            model_name="default"
                            ;;
                        gearbox)
                            model_name="gearbox"
                            current_s="${GEARBOX_SHARD_NUM:-2}"
                            current_r="${GEARBOX_REPLICA_NUM:-$r}"
                            server_bin="${GEARBOX_SERVER_BIN:-transaction_server}"
                            if [ "${GEARBOX_QUORUM_RATIO:-0}" != "0" ]; then
                                server_extra_args="-gearbox_quorum_ratio=${GEARBOX_QUORUM_RATIO}"
                            fi
                            params_prefix="gearbox_quorum_ratio=${GEARBOX_QUORUM_RATIO:-0}"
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
                        kronos_cpp|kronos|kronos_adapter)
                            if [ "${model}" = "kronos_adapter" ]; then
                                model_name="kronos_adapter"
                                server_bin="${KRONOS_ADAPTER_SERVER_BIN:-transaction_server_kronos_adapter}"
                                params_prefix="adapter=quorum"
                            else
                                model_name="kronos_cpp"
                                server_bin="${KRONOS_CPP_SERVER_BIN:-transaction_server_kronos_cpp}"
                            fi
                            current_s="${KRONOS_CPP_SHARD_NUM:-$s}"
                            current_r="${KRONOS_CPP_REPLICA_NUM:-$r}"
                            kronos_max_shards="${KRONOS_CPP_MAX_SHARDS:-2}"
                            if [ "${current_s}" -gt "${kronos_max_shards}" ]; then
                                echo "[skip] model=${model_name} requested_shards=${current_s} exceeds KRONOS_CPP_MAX_SHARDS=${kronos_max_shards}"
                                echo "       Current Kronos C++ mapping supports at most ${kronos_max_shards} shard(s) for this experiment; set KRONOS_CPP_SHARD_NUM<=${kronos_max_shards}."
                                continue
                            fi
                            kronos_f="${KRONOS_CPP_F:-$(((current_r - 1) / 3))}"
                            kronos_default_active_rounds=8
                            if [ "${current_r}" -ge 16 ]; then
                                kronos_default_active_rounds=2
                            fi
                            kronos_max_active_rounds="${KRONOS_CPP_MAX_ACTIVE_ROUNDS:-${kronos_default_active_rounds}}"
                            kronos_default_passive_rounds=2
                            kronos_default_empty_grace_ms=50
                            if [ "${current_r}" -ge 16 ]; then
                                kronos_default_passive_rounds=32
                                kronos_default_empty_grace_ms=200
                            fi
                            kronos_max_passive_rounds="${KRONOS_CPP_MAX_PASSIVE_ROUNDS:-${kronos_default_passive_rounds}}"
                            kronos_empty_grace_ms="${KRONOS_CPP_EMPTY_PARTICIPATION_GRACE_MS:-${kronos_default_empty_grace_ms}}"
                            server_extra_args="-kronos_enable_prbc=${KRONOS_CPP_ENABLE_PRBC:-true} -kronos_f=${kronos_f} -kronos_prbc_timeout_ms=${KRONOS_CPP_PRBC_TIMEOUT_MS:-3000} -kronos_network_ready_wait_ms=${KRONOS_CPP_NETWORK_READY_WAIT_MS:-1500} -kronos_ingress_workers=${KRONOS_CPP_INGRESS_WORKERS:-1} -kronos_max_active_rounds=${kronos_max_active_rounds} -kronos_max_passive_rounds=${kronos_max_passive_rounds} -kronos_epoch_interval_ms=${KRONOS_CPP_EPOCH_INTERVAL_MS:-100} -kronos_min_batch_wait_ms=${KRONOS_CPP_MIN_BATCH_WAIT_MS:-100} -kronos_empty_round_interval_ms=${KRONOS_CPP_EMPTY_ROUND_INTERVAL_MS:-100} -kronos_empty_participation_grace_ms=${kronos_empty_grace_ms}"
                            client_extra_args="-direct_peer_mode=true"
                            params_prefix="${params_prefix:+${params_prefix};}prbc=${KRONOS_CPP_ENABLE_PRBC:-true};f=${kronos_f};prbc_timeout_ms=${KRONOS_CPP_PRBC_TIMEOUT_MS:-3000};ingress_workers=${KRONOS_CPP_INGRESS_WORKERS:-1};max_active_rounds=${kronos_max_active_rounds};max_passive_rounds=${kronos_max_passive_rounds};epoch_interval_ms=${KRONOS_CPP_EPOCH_INTERVAL_MS:-100};min_batch_wait_ms=${KRONOS_CPP_MIN_BATCH_WAIT_MS:-100};empty_round_interval_ms=${KRONOS_CPP_EMPTY_ROUND_INTERVAL_MS:-100};empty_grace_ms=${kronos_empty_grace_ms}"
                            current_ec="${KRONOS_CPP_ENABLE_EC:-false}"
                            current_force_distributed_leader="false"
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
                            kronos_cpp|kronos_adapter)
                                if [ "${CALCULATE_NODE_SHARDS:-false}" != "true" ]; then
                                    current_s="${KRONOS_CPP_SHARD_NUM:-1}"
                                fi
                                kronos_max_shards="${KRONOS_CPP_MAX_SHARDS:-2}"
                                if [ "${CALCULATE_NODE_SHARDS:-false}" != "true" ] && [ "${current_s}" -gt "${kronos_max_shards}" ]; then
                                    echo "[skip] model=${model_name} requested_shards=${current_s}, exceeding KRONOS_CPP_MAX_SHARDS=${kronos_max_shards}"
                                    continue
                                fi
                                if [ $((total_nodes % current_s)) -ne 0 ]; then
                                    echo "[skip] model=${model_name} total_nodes=${total_nodes} is not divisible by Kronos shards=${current_s}"
                                    continue
                                fi
                                current_r=$((total_nodes / current_s))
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

                    if [ "${model_name}" = "kronos_cpp" ] || [ "${model_name}" = "kronos_adapter" ]; then
                        if [ "${KRONOS_CPP_AUTO_F:-false}" = "true" ]; then
                            kronos_f="$(((current_r - 1) / 3))"
                        else
                            kronos_f="${KRONOS_CPP_F:-$(((current_r - 1) / 3))}"
                        fi
                        kronos_default_active_rounds=8
                        if [ "${current_r}" -ge 16 ]; then
                            kronos_default_active_rounds=2
                        fi
                        kronos_max_active_rounds="${KRONOS_CPP_MAX_ACTIVE_ROUNDS:-${kronos_default_active_rounds}}"
                        kronos_default_passive_rounds=2
                        kronos_default_empty_grace_ms=50
                        if [ "${current_r}" -ge 16 ]; then
                            kronos_default_passive_rounds=32
                            kronos_default_empty_grace_ms=200
                        fi
                        kronos_max_passive_rounds="${KRONOS_CPP_MAX_PASSIVE_ROUNDS:-${kronos_default_passive_rounds}}"
                        kronos_empty_grace_ms="${KRONOS_CPP_EMPTY_PARTICIPATION_GRACE_MS:-${kronos_default_empty_grace_ms}}"
                        server_extra_args="-kronos_enable_prbc=${KRONOS_CPP_ENABLE_PRBC:-true} -kronos_f=${kronos_f} -kronos_prbc_timeout_ms=${KRONOS_CPP_PRBC_TIMEOUT_MS:-3000} -kronos_network_ready_wait_ms=${KRONOS_CPP_NETWORK_READY_WAIT_MS:-1500} -kronos_ingress_workers=${KRONOS_CPP_INGRESS_WORKERS:-1} -kronos_max_active_rounds=${kronos_max_active_rounds} -kronos_max_passive_rounds=${kronos_max_passive_rounds} -kronos_epoch_interval_ms=${KRONOS_CPP_EPOCH_INTERVAL_MS:-100} -kronos_min_batch_wait_ms=${KRONOS_CPP_MIN_BATCH_WAIT_MS:-100} -kronos_empty_round_interval_ms=${KRONOS_CPP_EMPTY_ROUND_INTERVAL_MS:-100} -kronos_empty_participation_grace_ms=${kronos_empty_grace_ms}"
                        if [ "${model_name}" = "kronos_adapter" ]; then
                            server_bin="${KRONOS_ADAPTER_SERVER_BIN:-transaction_server_kronos_adapter}"
                            params_prefix="adapter=quorum;prbc=${KRONOS_CPP_ENABLE_PRBC:-true};f=${kronos_f};prbc_timeout_ms=${KRONOS_CPP_PRBC_TIMEOUT_MS:-3000};ingress_workers=${KRONOS_CPP_INGRESS_WORKERS:-1};max_active_rounds=${kronos_max_active_rounds};max_passive_rounds=${kronos_max_passive_rounds};epoch_interval_ms=${KRONOS_CPP_EPOCH_INTERVAL_MS:-100};min_batch_wait_ms=${KRONOS_CPP_MIN_BATCH_WAIT_MS:-100};empty_round_interval_ms=${KRONOS_CPP_EMPTY_ROUND_INTERVAL_MS:-100};empty_grace_ms=${kronos_empty_grace_ms}"
                        else
                            params_prefix="prbc=${KRONOS_CPP_ENABLE_PRBC:-true};f=${kronos_f};prbc_timeout_ms=${KRONOS_CPP_PRBC_TIMEOUT_MS:-3000};ingress_workers=${KRONOS_CPP_INGRESS_WORKERS:-1};max_active_rounds=${kronos_max_active_rounds};max_passive_rounds=${kronos_max_passive_rounds};epoch_interval_ms=${KRONOS_CPP_EPOCH_INTERVAL_MS:-100};min_batch_wait_ms=${KRONOS_CPP_MIN_BATCH_WAIT_MS:-100};empty_round_interval_ms=${KRONOS_CPP_EMPTY_ROUND_INTERVAL_MS:-100};empty_grace_ms=${kronos_empty_grace_ms}"
                        fi
                    fi

                    if [ "${model_name}" = "gearbox" ]; then
                        gearbox_ratio="$(gearbox_quorum_ratio_for_m "${current_r}")"
                        server_extra_args="-gearbox_quorum_ratio=${gearbox_ratio}"
                        params_prefix="tdx=false;ec=false;gearbox_liveness_percent=${GEARBOX_LIVENESS_PERCENT:-20};gearbox_quorum_ratio=${gearbox_ratio};gearbox_quorum_size=$(((current_r * (100 - ${GEARBOX_LIVENESS_PERCENT:-20}) + 99) / 100))"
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
                    if ! grep -q "${CLUSTER_RUNNER_MARKER}" "${tmp}"; then
                        echo "[error] copied cluster runner is stale: ${tmp} missing ${CLUSTER_RUNNER_MARKER}"
                        exit 1
                    fi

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
                    sed -i "s|^KEY_FILE=.*|KEY_FILE=\"${ROOT_DIR}/TShard.pem\"|" "${tmp}"

                    run_tag="${model_name}_s${current_s}_r${current_r}_q${target_qps}_b${b}"
                    debug_dir="${DEBUG_DIR}"
                    mkdir -p "${debug_dir}"
                    echo "---------------------------------------------------------------------"
                    echo "[run] model=${model_name} shards=${current_s} reps=${current_r} batch=${b} target_qps=${target_qps}"
                    (
                        echo "[auto] cluster runner=${CLUSTER_RUNNER}"
                        echo "[auto] cluster runner marker=${CLUSTER_RUNNER_MARKER}"
                        MODEL_NAME="${model_name}" \
                        ROOT_DIR="${ROOT_DIR}" \
                        SERVER_BIN="${server_bin}" \
                        SERVER_EXTRA_ARGS="${server_extra_args}" \
                        CLIENT_EXTRA_ARGS="${client_extra_args}" \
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

python3 "${ROOT_DIR}/plot_tps_latency.py" \
    --csv "${RESULT_CSV}" \
    --out-dir "${RESULT_DIR}" \
    --models "$(IFS=','; echo "${MODELS[*]}")"

python3 "${ROOT_DIR}/plot_latency_breakdown.py" \
    --csv "${RESULT_CSV}" \
    --out-dir "${RESULT_DIR}" \
    --models "$(IFS=','; echo "${MODELS[*]}")" || \
    echo "[warn] latency breakdown plotting failed"
