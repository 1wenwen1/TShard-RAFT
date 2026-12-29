#!/bin/bash
# ============================================================================
# scalability/_lib.sh — scalability 实验共享函数库
# ============================================================================
# 用法: source "$(dirname "${BASH_SOURCE[0]}")/../../_lib.sh"  (从 LAN/ 或 WAN/ 下)
# 或   source "${SCRIPT_DIR}/../_lib.sh"  (从 scalability/LAN/ 或 scalability/WAN/ 下)
#
# 公开函数:
#   split_csv()             — 逗号分隔字符串转数组
#   mk_hosts_literal()      — 生成 HOSTS=(...) 赋值字面量
#   gearbox_quorum_ratio()  — 计算 gearbox quorum ratio
#   run_one_model()         — 运行单个模型的单次实验（核心复用函数）
#   init_csv()              — 统一 CSV 初始化入口，不再手写 header
# ============================================================================
set -euo pipefail

# ==================== 加载 model_config ====================
MODEL_CONFIG_FILE="${MODEL_CONFIG_FILE:-${SCALABILITY_DIR}/model_config.env}"
if [ -f "${MODEL_CONFIG_FILE}" ]; then
    source "${MODEL_CONFIG_FILE}"
fi

# 兼容性 fallback: model_config 缺失时用经典 100-node 拓扑
if [ "${MODEL_CONFIG_LOADED:-false}" != "true" ]; then
    # TEEShard 默认拓扑
    TEESHARD_SHARD_NUM="${TEESHARD_SHARD_NUM:-5}"
    TEESHARD_REPLICAS="${TEESHARD_REPLICAS:-20}"
    TEESHARD_QPS_LIST_LAN="${TEESHARD_QPS_LIST_LAN:-4000,6000,8000,10000,12000,14000,16000}"
    TEESHARD_QPS_LIST_WAN="${TEESHARD_QPS_LIST_WAN:-500,1000,1500,2000,2500,3000,3500,4000}"
    TEESHARD_SAT_QPS_LAN="${TEESHARD_SAT_QPS_LAN:-11000}"
    TEESHARD_SAT_QPS_WAN="${TEESHARD_SAT_QPS_WAN:-800}"

    # AHL 默认拓扑
    AHL_SHARD_NUM="${AHL_SHARD_NUM:-5}"
    AHL_REPLICAS="${AHL_REPLICAS:-20}"
    AHL_QPS_LIST_LAN="${AHL_QPS_LIST_LAN:-4000,6000,8000,10000,12000,14000,16000}"
    AHL_QPS_LIST_WAN="${AHL_QPS_LIST_WAN:-500,1000,1500,2000,2500,3000,3500,4000}"
    AHL_SAT_QPS_LAN="${AHL_SAT_QPS_LAN:-11000}"
    AHL_SAT_QPS_WAN="${AHL_SAT_QPS_WAN:-800}"

    # 非 SGX 拓扑 (保留向后兼容)
    GEARBOX_SHARD_NUM="${GEARBOX_SHARD_NUM:-2}"
    GEARBOX_REPLICAS="${GEARBOX_REPLICAS:-50}"
    GEARBOX_QPS_LIST_LAN="${GEARBOX_QPS_LIST_LAN:-4000,6000,8000,10000,12000,14000,16000}"
    GEARBOX_QPS_LIST_WAN="${GEARBOX_QPS_LIST_WAN:-50,100,200,300,400,500,600}"
    GEARBOX_SAT_QPS_LAN="${GEARBOX_SAT_QPS_LAN:-11000}"
    GEARBOX_SAT_QPS_WAN="${GEARBOX_SAT_QPS_WAN:-300}"
fi

# ==================== 向后兼容别名 ====================
# Lane-SGX (varying_nodes_sgx.sh)
SAT_QPS_TEESHARD="${TEESHARD_SAT_QPS_LAN:-11000}"
SAT_QPS_AHL="${AHL_SAT_QPS_LAN:-11000}"
SAT_QPS_TEESHARD_WAN="${TEESHARD_SAT_QPS_WAN:-800}"
SAT_QPS_AHL_WAN="${AHL_SAT_QPS_WAN:-800}"

# 非 SGX (run_*_nonsgx.sh)
NONSGX_SHARDS="${GEARBOX_SHARD_NUM:-2}"
NONSGX_REPLICAS="${GEARBOX_REPLICAS:-50}"
QPS_LIST_STANDARD="${GEARBOX_QPS_LIST_LAN:-4000,6000,8000,10000,12000,14000,16000}"
QPS_LIST_STANDARD_WAN="${GEARBOX_QPS_LIST_WAN:-50,100,200,300,400,500,600}"
SAT_QPS_GEARBOX="${GEARBOX_SAT_QPS_LAN:-11000}"
SAT_QPS_GEARBOX_WAN="${GEARBOX_SAT_QPS_WAN:-300}"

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

gearbox_quorum_ratio() {
    local m=$1
    local liveness_pct="${GEARBOX_LIVENESS_PERCENT:-20}"
    local q=$(((m * (100 - liveness_pct) + 99) / 100))
    python3 - "$q" "$m" <<'PY'
import sys; q=int(sys.argv[1]); m=int(sys.argv[2]); print(f"{q/m:.12g}")
PY
}

# init_csv — 统一 CSV 初始化入口 (替换原先手写 CSV header 的做法)
#
# 用法: init_csv "$RESULTS_CSV" "${RESET_RESULTS:-false}"
# - reset=true:   rm -f CSV，后续 append_csv.py 自动创建 + 写 header
# - reset=false:  仅确保父目录存在，append_csv.py 自动判断是否需要 header
#
# 注意: 不再在 shell 中手写 CSV header，所有 CSV 写入由 append_csv.py 统一负责。
#        这样避免了 shell header 与 Python HEADER 不一致导致的整表 backup/truncate 风险。
init_csv() {
    local csv_path=$1
    local reset=${2:-false}
    local csv_dir
    csv_dir="$(dirname "${csv_path}")"
    mkdir -p "${csv_dir}"
    if [ "${reset}" = "true" ]; then
        rm -f "${csv_path}"
        echo "[init_csv] reset=true, removed ${csv_path} (append_csv.py will recreate)"
    else
        if [ -f "${csv_path}" ]; then
            echo "[init_csv] reset=false, existing CSV has $(wc -l < "${csv_path}") lines"
        else
            echo "[init_csv] reset=false, ${csv_path} not present; append_csv.py will create it"
        fi
    fi
}

# ==================== WAN TC netem ====================
# WAN_USE_TC=true 且 WAN_DELAY_MS>0 时，通过 SSH 在所有 host 上 apply/clear tc netem
# NETEM_IFACE 可显式指定网口，默认自动探测 default route 网口
# 用法: 在 WAN wrapper 中 init_csv 之后调用 apply_wan_netem + trap clear_wan_netem EXIT

remote_tc_cmd() {
    local action=$1
    local delay_ms=$2
    local iface_expr
    if [ -n "${NETEM_IFACE:-}" ]; then
        iface_expr="dev='${NETEM_IFACE}'"
    else
        iface_expr="dev=\$(ip route show default 2>/dev/null | awk '/default/ {print \$5; exit}')"
    fi

    local lo_clear="" lo_apply=""
    if [ "${NETEM_INCLUDE_LO:-true}" = "true" ]; then
        lo_clear="; tc qdisc del dev lo root 2>/dev/null || true; tc qdisc show dev lo"
        lo_apply="; tc qdisc replace dev lo root netem delay ${delay_ms}ms; tc qdisc show dev lo"
    fi
    case "${action}" in
        clear)
            echo "${iface_expr}; if [ -n \"\$dev\" ]; then tc qdisc del dev \"\$dev\" root 2>/dev/null || true; tc qdisc show dev \"\$dev\"; fi${lo_clear}"
            ;;
        apply)
            echo "modprobe sch_netem 2>/dev/null; ${iface_expr}; if [ -z \"\$dev\" ]; then echo '[netem-error] no default interface' >&2; exit 1; fi; tc qdisc replace dev \"\$dev\" root netem delay ${delay_ms}ms; tc qdisc show dev \"\$dev\"${lo_apply}"
            ;;
        *)
            echo "[error] unknown tc action: ${action}" >&2
            exit 1
            ;;
    esac
}

for_each_tc_host() {
    local cmd=$1
    local hosts_csv="${2:-${HOSTS_CSV}}"
    local key="${3:-${KEY_FILE}}"
    local user="${4:-${REMOTE_USER:-root}}"
    declare -A _seen=()
    IFS=',' read -r -a _hosts <<< "${hosts_csv}"
    local tmpdir fail=0
    tmpdir=$(mktemp -d)
    for ip in "${_hosts[@]}"; do
        [ -z "${ip}" ] && continue
        [ -n "${_seen[$ip]:-}" ] && continue
        _seen[$ip]=1
        (
            if ssh -n -i "${key}" \
                -o StrictHostKeyChecking=no \
                -o UserKnownHostsFile=/dev/null \
                -o ConnectTimeout="${SSH_CONNECT_TIMEOUT:-8}" \
                "${user}@${ip}" "${cmd}" > "${tmpdir}/${ip}.out" 2>&1; then
                echo "OK ${ip}: $(head -1 ${tmpdir}/${ip}.out)" >> "${tmpdir}/${ip}.status"
            else
                echo "FAIL ${ip}" >> "${tmpdir}/${ip}.status"
            fi
        ) &
    done
    wait
    for ip in "${!_seen[@]}"; do
        local s="${tmpdir}/${ip}.status"
        if [ -f "${s}" ] && grep -q "^FAIL" "${s}"; then
            echo "[netem] FAIL ${ip}"
            fail=$((fail+1))
        fi
    done
    if [ "${fail}" -gt 0 ]; then
        echo "[netem] ${fail} host(s) failed tc command"
    fi
    rm -rf "${tmpdir}"
}

apply_wan_netem() {
    local delay="${1:-${WAN_DELAY_MS:-100}}"
    if [ "${WAN_USE_TC:-false}" != "true" ]; then
        return
    fi
    echo "=== Applying WAN netem delay: ${delay}ms to all hosts ==="
    for_each_tc_host "$(remote_tc_cmd apply "${delay}")"
}

clear_wan_netem() {
    if [ "${WAN_USE_TC:-false}" != "true" ]; then
        return
    fi
    echo "=== Clearing WAN netem delay on all hosts ==="
    for_each_tc_host "$(remote_tc_cmd clear 0)"
}

# ==================== 核心复用函数 ====================
# run_one_model <model_name> <shards> <replicas> <qps> <batch> <payload> <cross_ratio>
#
# 调用者必须事先设置:
#   ROOT_DIR, RUNNER, APPEND_CSV, HOSTS_CSV
#   MODEL_NAME, SERVER_BIN, SERVER_EXTRA_ARGS, CLIENT_EXTRA_ARGS
#   RESULTS_CSV, DEBUG_DIR
#   TARGET_QPS_IS_PER_SHARD, FORCE_DISTRIBUTED_LEADER
#   WARMUP_S, DURATION_SEC, ENABLE_EC, EC_K, EC_M, BLOCK_INT
#   CLIENT_THREAD_NUM, TIMEOUT_MS, MAX_INFLIGHT
#   BASE_PORT, PORT_STRIDE, ACCOUNT_NUM
#   SSH 相关: REMOTE_USER, REMOTE_WORK_DIR, LOCAL_WORK_DIR, CLI_BIN, KEY_FILE
#   SSH_CONNECT_TIMEOUT, SSH_CONNECTION_ATTEMPTS, WAN_DELAY_MS
#
# 环境变量 MODEL_PARAMS_PREFIX 可注入额外的 params 前缀 (如 gearbox quorum ratio)
#
# EC 规则: TEEShard (default) 默认开启，其他模型不开启
# 调用者可通过 ENABLE_EC 环境变量显式覆盖
run_one_model() {
    local model_name=$1
    local s=$2 r=$3 q=$4 b=$5 pl=$6 cr=$7

    # [Block-TPS] When -saturate_blocks_for_tps is on, padding bytes MUST track
    # -payload_size; otherwise the fixed 512B default dominates every block and a
    # payload sweep shows NO Block_TPS change. Append per-call into a LOCAL copy so
    # each payload value applies and does not accumulate across the pl loop.
    local effective_extra_args="${SERVER_EXTRA_ARGS:-}"
    # [Block-TPS ceiling] BLOCK_TPS_CEILING=1 injects saturation mode: blocks are
    # padded to a full batch and production is gated by commit, so Block_TPS
    # (= real block count x batch) becomes a load-independent capacity ceiling.
    # Default 0 = unchanged. The substring test carries no leading '-' so an
    # already-saturated argument list is never double-applied.
    if [ "${BLOCK_TPS_CEILING:-0}" = "1" ] && [[ "${effective_extra_args}" != *"saturate_blocks_for_tps"* ]]; then
        effective_extra_args="${effective_extra_args} -saturate_blocks_for_tps=true"
    fi
    if [[ "${effective_extra_args}" == *"-saturate_blocks_for_tps"* ]]; then
        effective_extra_args="${effective_extra_args} -saturate_block_pad_payload_bytes=${pl}"
    fi

    # 仅在调用者未设置 ENABLE_EC 时，根据模型名决定默认值
    local ec_value
    if [ -n "${ENABLE_EC_SET:-}" ]; then
        ec_value="${ENABLE_EC:-false}"
    else
        case "${model_name}" in
            default|teeshard) ec_value="true" ;;
            *) ec_value="false" ;;
        esac
    fi

    local total_nodes=$((s * r))
    local effective_qps=$q
    [ "${TARGET_QPS_IS_PER_SHARD:-true}" = "true" ] && effective_qps=$((q * s))

    # 构建 params 字段
    local qps_scope_str
    qps_scope_str="total"
    [ "${TARGET_QPS_IS_PER_SHARD:-true}" = "true" ] && qps_scope_str="per_shard"

    local _repeats="${REPEATS:-1}"
    if [ "${_repeats}" -lt 1 ]; then
        _repeats=1
    fi
    local _base_params="model_shards=${s};model_replicas=${r};total_nodes=${total_nodes};qps_scope=${qps_scope_str};listed_qps=${q};cross_ratio=${cr};payload=${pl};ec=${ec_value}"
    [ -n "${MODEL_PARAMS_PREFIX:-}" ] && _base_params="${MODEL_PARAMS_PREFIX};${_base_params}"

    # 模板 patching
    local tmp host_line
    tmp=$(mktemp)
    cp "${RUNNER}" "${tmp}"

    sed -i "s/^SHARD_NUM=.*/SHARD_NUM=${s}/"          "${tmp}"
    sed -i "s/^NODE_PER_SHARD=.*/NODE_PER_SHARD=${r}/" "${tmp}"
    sed -i "s/^BASE_PORT=.*/BASE_PORT=${BASE_PORT:-8100}/"   "${tmp}"
    sed -i "s/^PORT_STRIDE=.*/PORT_STRIDE=${PORT_STRIDE:-100}/" "${tmp}"
    sed -i "s/^ACCOUNT_NUM=.*/ACCOUNT_NUM=${ACCOUNT_NUM:-1000000}/" "${tmp}"
    sed -i "s/^DURATION_SEC=.*/DURATION_SEC=${DURATION_SEC:-10}/"   "${tmp}"
    sed -i "s/^PAYLOAD_SIZE=.*/PAYLOAD_SIZE=${pl}/"              "${tmp}"
    sed -i "s/^CLIENT_THREAD_NUM=.*/CLIENT_THREAD_NUM=${CLIENT_THREAD_NUM:-150}/" "${tmp}"
    sed -i "s/^TIMEOUT_MS=.*/TIMEOUT_MS=${TIMEOUT_MS:-20000}/" "${tmp}"

    host_line=$(mk_hosts_literal "${total_nodes}" "${HOSTS_CSV}")
    sed -i "s|^HOSTS=(.*)|${host_line}|"                "${tmp}"
    sed -i "s|^REMOTE_USER=.*|REMOTE_USER=\"${REMOTE_USER:-root}\"|" "${tmp}"
    sed -i "s|^WORK_DIR=.*|WORK_DIR=\"${REMOTE_WORK_DIR:-/root/braft/example/transaction}\"|"   "${tmp}"
    sed -i "s|^LOCAL_WORK_DIR=.*|LOCAL_WORK_DIR=\"${LOCAL_WORK_DIR:-${ROOT_DIR}}\"|" "${tmp}"
    sed -i "s|^CLI_BIN=.*|CLI_BIN=\"${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}\"|"      "${tmp}"
    sed -i "s|^KEY_FILE=.*|KEY_FILE=\"${KEY_FILE:-${ROOT_DIR}/TShard.pem}\"|"    "${tmp}"
    sed -i "s/^CROSS_RATIO=.*/CROSS_RATIO=${cr}/"       "${tmp}"
    chmod +x "${tmp}"

    local _rep
    for _rep in $(seq 1 "${_repeats}"); do
        local params="${_base_params};repeat=${_rep}/${_repeats}"
        local _run_tag="${model_name}_s${s}_r${r}_q${effective_qps}_b${b}_cr${cr}_pl${pl}"
        if [ "${_repeats}" -gt 1 ]; then
            _run_tag="${_run_tag}_rep${_rep}"
        fi

        echo ">>> model=${model_name} shards=${s} reps=${r} batch=${b} target_qps=${effective_qps} cross_ratio=${cr} payload=${pl} repeat=${_rep}/${_repeats}"

        (
            echo "[auto] cluster runner=${RUNNER}"
            MODEL_NAME="${model_name}" \
            ROOT_DIR="${ROOT_DIR}" \
            SERVER_BIN="${SERVER_BIN}" SERVER_EXTRA_ARGS="${effective_extra_args}" \
            CLIENT_EXTRA_ARGS="${CLIENT_EXTRA_ARGS:-}" \
            REF_NODE_COUNT="${REF_NODE_COUNT:-0}" \
            REF_GROUP="${REF_GROUP:-RefC}" \
            REF_DEBUG="${REF_DEBUG:-false}" \
            ENABLE_EC="${ec_value}" EC_K="${EC_K:-2}" EC_M="${EC_M:-1}" \
            BLOCK_INT="${BLOCK_INT:-10}" MAX_ITEMS="${b}" CROSS_RATIO="${cr}" \
            TARGET_QPS="${effective_qps}" MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}" \
            FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER:-true}" \
            WARMUP_S="${WARMUP_S:-5}" DURATION_SEC="${DURATION_SEC:-10}" \
            CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}" TIMEOUT_MS="${TIMEOUT_MS:-20000}" \
            WAN_DELAY_MS="${WAN_DELAY_MS:-0}" \
            WAN_USE_TC="${WAN_USE_TC:-false}" \
            NETEM_IFACE="${NETEM_IFACE:-}" \
            NETEM_INCLUDE_LO="${NETEM_INCLUDE_LO:-true}" \
            SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}" \
            SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}" \
            SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}" \
            SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}" \
            SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}" \
            SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}" \
            SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}" \
            ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-5000}" \
            ELECTION_SEED_MS="${ELECTION_SEED_MS:-10000}" \
            ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-10}" \
            FAULT_INJECT_LEADER_CRASH="${FAULT_INJECT_LEADER_CRASH:-false}" \
            FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-${FAULT_INJECT_SHARD:-1}}" \
            FAULT_INJECT_NODES_PER_SHARD="${FAULT_INJECT_NODES_PER_SHARD:-0}" \
            FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}" \
            FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-15}" \
            FAULT_INJECT_SHARD_RECOVERY="${FAULT_INJECT_SHARD_RECOVERY:-false}" \
            FAULT_INJECT_WIPE_DATA="${FAULT_INJECT_WIPE_DATA:-true}" \
            BTHREAD_LEADER="${BTHREAD_LEADER:-}" \
            BTHREAD_FOLLOWER="${BTHREAD_FOLLOWER:-}" \
            bash "${tmp}"
        ) 2>&1 | tee "${DEBUG_DIR}/${_run_tag}.log"
        local _cluster_status=${PIPESTATUS[0]}
        if [ "${_cluster_status}" -ne 0 ]; then
            echo "[error] cluster run failed run_tag=${_run_tag} status=${_cluster_status}"
            rm -f "${tmp}"
            exit "${_cluster_status}"
        fi
        echo "[cluster] done run_tag=${_run_tag}"

        local -a _append_args=(
            --shards "${s}" --reps "${r}" --duration "${DURATION_SEC:-10}" --warmup "${WARMUP_S:-5}"
            --client-log "${LOCAL_WORK_DIR}/runtime/client_test.log"
            --batch "${b}" --payload "${pl}" --qps "${effective_qps}"
            --ec "${ec_value}" --model "${model_name}" --params "${params}" --csv "${RESULTS_CSV}"
        )
        if [ "${FAULT_INJECT_LEADER_CRASH:-false}" = "true" ]; then
            _append_args+=(
                --per-second
                --per-second-csv "${RESULTS_CSV%.csv}_per_second.csv"
                --fault-events "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
                --fault-type leader_crash
            )
        elif [ "${FAULT_INJECT_SHARD_RECOVERY:-false}" = "true" ]; then
            _append_args+=(
                --per-second
                --per-second-csv "${RESULTS_CSV%.csv}_per_second.csv"
                --fault-events "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
                --fault-type shard_recovery
            )
        fi
        python3 "${APPEND_CSV}" "${_append_args[@]}"
    done

    rm -f "${tmp}"
    echo "[done] ${model_name} s=${s} r=${r} b=${b} q=${effective_qps} cr=${cr} pl=${pl} repeats=${_repeats}"
}

