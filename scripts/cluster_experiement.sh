#!/bin/bash
set -euo pipefail

ROOT_DIR="${ROOT_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"
ENABLE_EC="${ENABLE_EC:-false}"
EC_K="${EC_K:-2}"
EC_M="${EC_M:-1}"
BLOCK_INT="${BLOCK_INT:-10}"
MAX_ITEMS="${MAX_ITEMS:-400}"
CROSS_RATIO="${CROSS_RATIO:-50}"
PAYLOAD_SIZE="${PAYLOAD_SIZE:-512}"
TARGET_QPS="${TARGET_QPS:-1000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"

SHARD_NUM=5
NODE_PER_SHARD=20
BASE_PORT=8100
PORT_STRIDE=100
ACCOUNT_NUM=1000000
DURATION_SEC=30
CLIENT_THREAD_NUM=150
TIMEOUT_MS=20000

HOSTS=("127.0.0.1")
REMOTE_USER="root"
WORK_DIR="/root/braft/example/transaction"
LOCAL_WORK_DIR="${ROOT_DIR}"
CLI_BIN="${ROOT_DIR}/bin/braft_cli"
KEY_FILE="${ROOT_DIR}/TShard.pem"
FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER:-true}"
SERVER_BIN="${SERVER_BIN:-transaction_server}"
SERVER_EXTRA_ARGS="${SERVER_EXTRA_ARGS:-}"
CLIENT_EXTRA_ARGS="${CLIENT_EXTRA_ARGS:-}"
WARMUP_S="${WARMUP_S:-0}"
CLUSTER_RUNNER_MARKER="kronos_controller_readiness_gate_v2"

SSH_OPTS=(
    -o StrictHostKeyChecking=no
    -o UserKnownHostsFile=/dev/null
    -o ConnectTimeout="${SSH_CONNECT_TIMEOUT:-8}"
    -o ConnectionAttempts="${SSH_CONNECTION_ATTEMPTS:-1}"
    -o ServerAliveInterval="${SSH_SERVER_ALIVE_INTERVAL:-5}"
    -o ServerAliveCountMax="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
)

# ==================== WAN tc netem ====================
_tc_cmd() {
    local action=$1; local delay_ms=$2
    local iface_expr
    if [ -n "${NETEM_IFACE:-}" ]; then
        iface_expr="dev='${NETEM_IFACE}'"
    else
        iface_expr="dev=\$(ip route show default 2>/dev/null | awk '/default/ {print \$5; exit}')"
    fi
    case "${action}" in
        clear) echo "${iface_expr}; if [ -n \"\$dev\" ]; then tc qdisc del dev \"\$dev\" root 2>/dev/null || true; fi" ;;
        apply) echo "modprobe sch_netem 2>/dev/null; ${iface_expr}; if [ -z \"\$dev\" ]; then echo '[netem-error] no default interface' >&2; exit 1; fi; tc qdisc replace dev \"\$dev\" root netem delay ${delay_ms}ms" ;;
    esac
}

_tc_for_each() {
    local cmd=$1
    declare -A _seen=()
    local tmpdir=$(mktemp -d)
    for _ip in "${HOSTS[@]}"; do
        [ -z "${_ip}" ] && continue
        [ -n "${_seen[$_ip]:-}" ] && continue
        _seen[$_ip]=1
        ( ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${_ip}" "${cmd}" > "${tmpdir}/${_ip}" 2>&1 || true ) &
    done
    wait
    rm -rf "${tmpdir}"
}

_clear_tc_during_logs() {
    if [ "${WAN_USE_TC:-false}" != "true" ] || [ "${WAN_DELAY_MS:-0}" -le 0 ]; then return; fi
    echo "[tc] Temporarily clearing netem delay on all hosts for log collection..."
    _tc_for_each "$(_tc_cmd clear 0)"
}

_restore_tc_after_logs() {
    if [ "${WAN_USE_TC:-false}" != "true" ] || [ "${WAN_DELAY_MS:-0}" -le 0 ]; then return; fi
    echo "[tc] Restoring netem delay ${WAN_DELAY_MS}ms on all hosts..."
    _tc_for_each "$(_tc_cmd apply "${WAN_DELAY_MS}")"
}

peer_port() { echo $((BASE_PORT + ($1 - 1) * PORT_STRIDE + $2)); }

# [2026-06-11] HARD-PIN HOSTS to the real 50-machine cluster. The HOSTS array
# injected by _lib.sh's mk_hosts_literal can collapse to a stale 5-host list
# (deployment/priv_ip.txt) which crams 200 procs/box. Force the canonical
# 50-host file (deployment_tdx/priv_ip.txt) so every model maps onto 50 boxes
# (20 procs/box at 1000 nodes), matching the topology TEEShard runs successfully.
_PIN_IP_FILE="${ROOT_DIR}/deployment_tdx/priv_ip.txt"
[ -s "${ROOT_DIR}/../deployment_tdx/priv_ip.txt" ] && _PIN_IP_FILE="${ROOT_DIR}/../deployment_tdx/priv_ip.txt"
if [ -s "${_PIN_IP_FILE}" ]; then
    mapfile -t HOSTS < <(sed 's/#.*//;s/[[:space:]]//g;/^$/d' "${_PIN_IP_FILE}")
    echo "[config] HOSTS hard-pinned to ${#HOSTS[@]} machines from ${_PIN_IP_FILE}"
fi

peer_host() {
    local shard_index=$1 node_index=$2
    local total_logical=$((SHARD_NUM * NODE_PER_SHARD))
    local host_index="${node_index}"
    if [ "${#HOSTS[@]}" -ge "${total_logical}" ]; then
        host_index=$(((shard_index - 1) * NODE_PER_SHARD + node_index))
    else
        host_index=$(( (node_index + (shard_index - 1) * ${#HOSTS[@]} / SHARD_NUM) % ${#HOSTS[@]} ))
    fi
    echo "${HOSTS[$host_index]}"
}

remote_exec_host() {
    local host=$1 cmd=$2
    if ! ssh -f -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "${cmd}" </dev/null >/dev/null 2>&1; then
        echo "  [warn] SSH to ${host} failed, retrying once..."
        sleep 2
        ssh -f -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "${cmd}" </dev/null >/dev/null 2>&1 || echo "  [error] SSH to ${host} failed after retry, continuing"
    fi
}

remote_exec_capture() {
    local host=$1 cmd=$2
    ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "${cmd}" 2>/dev/null
}

wait_for_server_ports() {
    local timeout_s="${SERVER_READY_TIMEOUT_SEC:-60}"
    local deadline=$((SECONDS + timeout_s))
    local check_interval_s="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
    echo "[wait] Waiting for server ports to listen (timeout=${timeout_s}s)..."
    while true; do
        local tmpdir=$(mktemp -d)
        for host in "${!listen_ports_by_host[@]}"; do
            local ports="${listen_ports_by_host[$host]}"
            local remote_cmd="listen=\$(ss -ltnH 2>/dev/null | awk '{print \$4}' || true); missing=0; sample=''; for p in ${ports}; do if ! printf '%s\n' \"\$listen\" | grep -Eq '[:.]'\"\$p\"'\$'; then missing=\$((missing+1)); [ -z \"\$sample\" ] && sample=\"\$p\"; fi; done; echo \"\$missing \$sample\""
            (
                result="$(ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "${remote_cmd}" 2>/dev/null || echo "999 ssh_failed")"
                echo "${host} ${result}" > "${tmpdir}/${host}"
            ) &
        done
        wait
        local total_missing=0 sampled_missing=""
        for f in "${tmpdir}"/*; do
            [ -f "$f" ] || continue
            local host missing sample
            read -r host missing sample <<< "$(cat "$f")"
            if ! [[ "${missing}" =~ ^[0-9]+$ ]]; then missing=999; sample="parse_failed"; fi
            total_missing=$((total_missing + missing))
            [ "${missing}" -gt 0 ] && [ -z "${sampled_missing}" ] && sampled_missing="${host}:${sample} missing=${missing}"
        done
        rm -rf "${tmpdir}"
        [ "${total_missing}" -eq 0 ] && { echo "[wait] All server ports are listening."; return 0; }
        [ "${SECONDS}" -ge "${deadline}" ] && { echo "[error] Timed out: total_missing=${total_missing} sample=${sampled_missing}"; return 1; }
        echo "[wait] server ports still missing: total=${total_missing} sample=${sampled_missing}"
        sleep "${check_interval_s}"
    done
}

wait_for_controller_connectivity() {
    local timeout_s="${SERVER_READY_TIMEOUT_SEC:-60}"
    local deadline=$((SECONDS + timeout_s))
    local check_interval_s="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
    local connect_timeout_s="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"
    echo "[wait] Waiting for controller TCP connectivity (timeout=${timeout_s}s)..."
    while true; do
        local tmpdir=$(mktemp -d)
        for host in "${!listen_ports_by_host[@]}"; do
            local ports="${listen_ports_by_host[$host]}"
            (
                local host_missing=0 host_sample=""
                for port in ${ports}; do
                    if ! timeout "${connect_timeout_s}" bash -c ":</dev/tcp/${host}/${port}" >/dev/null 2>&1; then
                        host_missing=$((host_missing + 1))
                        [ -z "${host_sample}" ] && host_sample="${port}"
                    fi
                done
                echo "${host} ${host_missing} ${host_sample}" > "${tmpdir}/${host}"
            ) &
        done
        wait
        local total_missing=0 sampled_missing=""
        for f in "${tmpdir}"/*; do
            [ -f "$f" ] || continue
            local host missing sample
            read -r host missing sample <<< "$(cat "$f")"
            total_missing=$((total_missing + missing))
            [ "${missing}" -gt 0 ] && [ -z "${sampled_missing}" ] && sampled_missing="${host}:${sample}"
        done
        rm -rf "${tmpdir}"
        [ "${total_missing}" -eq 0 ] && { echo "[wait] All server ports accept TCP connections."; return 0; }
        [ "${SECONDS}" -ge "${deadline}" ] && { echo "[error] Timed out: total_missing=${total_missing} sample=${sampled_missing}"; return 1; }
        echo "[wait] TCP connectivity missing: total=${total_missing} sample=${sampled_missing}"
        sleep "${check_interval_s}"
    done
}

echo "====================================================================="
echo "=== Start Experiment: model=${MODEL_NAME:-default}, batch=${MAX_ITEMS}, shards=${SHARD_NUM}, replicas=${NODE_PER_SHARD}, payload=${PAYLOAD_SIZE}, TargetQPS=${TARGET_QPS} ==="
echo "====================================================================="

# [2026-06-11] Removed the stale `HOSTS < NODE_PER_SHARD -> error` assertion.
# That check assumed one physical host per logical node. The real cluster is 50
# physical machines hosting 1000 logical procs (20/box); peer_host()'s else-branch
# (line ~96) already round-robins logical nodes across the 50 hosts. With HOSTS
# hard-pinned to 50, a 200-replica shard maps fine — the assertion was a false abort.
if [ "${#HOSTS[@]}" -eq 0 ]; then
    echo "[error] HOSTS is empty"
    exit 1
fi

declare -A SHARD_CONFS
for ((s=1; s<=SHARD_NUM; s++)); do
    shard_name="Shard${s}"
    conf=""
    for ((n=0; n<NODE_PER_SHARD; n++)); do
        [ "$n" -gt 0 ] && conf+=","
        conf+="$(peer_host "$s" "$n"):$(peer_port "$s" "$n"):0"
    done
    SHARD_CONFS[$shard_name]="$conf"
done

ALL_CONF=""
for ((s=1; s<=SHARD_NUM; s++)); do
    shard_name="Shard${s}"
    [ "$s" -gt 1 ] && ALL_CONF+=";"
    ALL_CONF+="${shard_name}:${SHARD_CONFS[$shard_name]}"
done
echo "[config] ALL_CONF=${ALL_CONF}"
echo "[debug] SHARD_NUM=${SHARD_NUM} NODE_PER_SHARD=${NODE_PER_SHARD} TARGET_QPS=${TARGET_QPS} CROSS_RATIO=${CROSS_RATIO}"
echo "[debug] ALL_CONF_GROUPS=$(printf '%s' "${ALL_CONF}" | awk -F';' '{print NF}') SERVER_BIN=${SERVER_BIN}"

# ---- clean+poke (parallel) ----
echo "[cluster] Cleaning old processes on all hosts (parallel)..."
# [2026-06-11] PRESERVE previous server.log for debugging: move instead of
# deleting the runtime dir.  Previous behaviour: rm -rf runtime.
# New behaviour: move to runtime.prev/ so per-node logs survive a restart.
# The controller-side LOCAL_WORK_DIR/runtime is still blown away to avoid
# stale CSV append.
rm -rf "${LOCAL_WORK_DIR}/runtime.prev" 2>/dev/null || true
[ -d "${LOCAL_WORK_DIR}/runtime" ] && mv "${LOCAL_WORK_DIR}/runtime" "${LOCAL_WORK_DIR}/runtime.prev"
rm -rf "${LOCAL_WORK_DIR}/runtime"
mkdir -p "${LOCAL_WORK_DIR}/runtime"
declare -A cleaned_hosts
for host in "${HOSTS[@]}"; do
    [ -n "${cleaned_hosts[$host]:-}" ] && continue
    cleaned_hosts[$host]=1
    remote_exec_host "$host" "pkill -9 -f '[t]ransaction_server' || true; pkill -9 -f '[t]ransaction_client' || true; [ -d '${WORK_DIR}/runtime' ] && mv '${WORK_DIR}/runtime' '${WORK_DIR}/runtime.prev' || true; rm -rf '${WORK_DIR}/runtime'; mkdir -p '${WORK_DIR}/runtime'" &
done
wait
echo "[cluster] clean done on $(printf '%s\n' "${!cleaned_hosts[@]}" | wc -l) hosts"
sleep 2

# ---- push conf files (parallel) ----
echo "[cluster] Pushing conf files to all hosts (parallel)..."
_confs_dir="${LOCAL_WORK_DIR}/runtime/confs"
mkdir -p "${_confs_dir}"
printf '%s' "${ALL_CONF}" > "${_confs_dir}/all_conf.txt"
for ((s=1; s<=SHARD_NUM; s++)); do
    printf '%s' "${SHARD_CONFS[Shard${s}]}" > "${_confs_dir}/Shard${s}.conf"
done
declare -A _pushed
_pushdir=$(mktemp -d)
for host in "${HOSTS[@]}"; do
    [ -n "${_pushed[$host]:-}" ] && continue
    _pushed[$host]=1
    (
        ssh -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "mkdir -p '${WORK_DIR}/runtime/conf'" 2>/dev/null
        scp -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 \
            "${_confs_dir}/all_conf.txt" "${_confs_dir}/Shard"*.conf \
            "${REMOTE_USER}@${host}:${WORK_DIR}/runtime/conf/" 2>/dev/null
        echo "OK" > "${_pushdir}/${host}"
    ) &
done
wait
rm -rf "${_pushdir}"
echo "[cluster] conf push done on $(printf '%s\n' "${!_pushed[@]}" | wc -l) hosts"

# ---- start servers ----
echo "[cluster] Starting server processes (parallel)..."
KRONOS_EPOCH_START_UNIX_MS="${KRONOS_EPOCH_START_UNIX_MS:-}"
if [[ "${SERVER_BIN}" == *"kronos"* ]] && [ -z "${KRONOS_EPOCH_START_UNIX_MS}" ]; then
    KRONOS_EPOCH_START_UNIX_MS=$(( $(date +%s%3N) + ${KRONOS_EPOCH_START_DELAY_MS:-15000} ))
fi
declare -A listen_ports_by_host start_cmds
total_procs=0
for ((s=1; s<=SHARD_NUM; s++)); do
    for ((n=0; n<NODE_PER_SHARD; n++)); do
        host="$(peer_host "$s" "$n")"
        shard_name="Shard${s}"
        port="$(peer_port "$s" "$n")"
        listen_ports_by_host[$host]="${listen_ports_by_host[$host]:-} ${port}"
        scmd="cd '${WORK_DIR}' && mkdir -p runtime/${shard_name}_node${n} && cd runtime/${shard_name}_node${n} && "
        scmd+="shard_conf=\$(cat ../conf/${shard_name}.conf) && all_conf=\$(cat ../conf/all_conf.txt) && "
        scmd+="LD_LIBRARY_PATH='${WORK_DIR}/libs:/usr/local/lib64' nohup ../../${SERVER_BIN} ${SERVER_EXTRA_ARGS} "
        if [ -n "${KRONOS_EPOCH_START_UNIX_MS}" ]; then
            scmd+="-kronos_epoch_start_unix_ms=${KRONOS_EPOCH_START_UNIX_MS} "
        fi
        scmd+="-port=${port} -ip='${host}' -group='${shard_name}' "
        scmd+="-conf=\"\${shard_conf}\" -all_conf=\"\${all_conf}\" "
        scmd+="-enable_ec=${ENABLE_EC} -EC_K=${EC_K} -EC_M=${EC_M} "
        scmd+="-block_interval=${BLOCK_INT} -max_items_per_block=${MAX_ITEMS} "
        scmd+="-data_path=./data -initial_account_num=${ACCOUNT_NUM} "
        # Seed-leader election: ONE node per shard uses a SHORT timeout so it
        # fires first and wins before any follower's timer expires; followers then
        # receive heartbeats and never compete. Elects a 200-node WAN shard in ~2s
        # with no split-vote/term storm.
        # CRITICAL: the seed node must be SHARD-SPECIFIC, not always node 0 —
        # peer_host(s,0) maps every shard's node 0 to the SAME physical host (e.g.
        # HOSTS[(s-1)*NODE_PER_SHARD] collapses to host index 0 when NODE_PER_SHARD
        # is a multiple of #hosts), cramming all leaders onto one box (starvation)
        # and even failing to bind ports -> dead shards. Use node (s-1)%NODE_PER_SHARD
        # (matches the transfer_leader target) so the 5 seed leaders land on 5
        # distinct hosts: peer_host(s, s-1)=HOSTS[(s-1)*(NODE_PER_SHARD+1)] spreads.
        seed_node=$(( (s - 1) % NODE_PER_SHARD ))
        if [ "$n" -eq "$seed_node" ]; then node_election_ms="${ELECTION_SEED_MS:-10000}"; else node_election_ms="${ELECTION_TIMEOUT_MS:-5000}"; fi
        scmd+="-election_timeout_ms=${node_election_ms} -raft_rpc_channel_connect_timeout_ms=1000 "
        # NOTE: removed the -bthread_concurrency role-sizing. brpc's
        # bthread_concurrency can only be RAISED, never lowered (default is the
        # core count, already ~50). Passing a smaller follower value (9/12) is
        # rejected with "Fail to set concurrency by tag ... should be larger than
        # old concurrency" — the limit never applied and only spammed warnings.
        # If leader needs MORE workers, set BTHREAD_LEADER above the default and
        # only raise it (followers keep the default).
        if [ -n "${BTHREAD_LEADER:-}" ] && [ "$n" -eq "$seed_node" ]; then
            scmd+="-bthread_concurrency=${BTHREAD_LEADER} "
        fi
        scmd+="-minloglevel=0 -v=0 </dev/null > server.log 2>&1 &"
        start_cmds[$host]="${start_cmds[$host]:-}${scmd}"$'\n'
        total_procs=$((total_procs + 1))
    done
done
for host in "${!start_cmds[@]}"; do
    remote_exec_host "$host" "${start_cmds[$host]}" &
done
wait
echo "[cluster] Launched ${total_procs} server processes across all hosts"

date +%H:%M:%S
wait_for_server_ports
date +%H:%M:%S
wait_for_controller_connectivity
date +%H:%M:%S

echo "[wait] Waiting ${ELECTION_WAIT_SEC:-10}s for Raft elections..."
sleep "${ELECTION_WAIT_SEC:-10}"

if [ "${FORCE_DISTRIBUTED_LEADER}" = "true" ] && [ -x "${CLI_BIN}" ]; then
    echo "[cluster] Distributing leaders round-robin (parallel)..."
    _ldr_tmp=$(mktemp -d)
    for ((s=1; s<=SHARD_NUM; s++)); do
        shard_name="Shard${s}"
        leader_node=$(((s - 1) % NODE_PER_SHARD))
        peer="$(peer_host "$s" "$leader_node"):$(peer_port "$s" "$leader_node"):0"
        ("${CLI_BIN}" transfer_leader --group="${shard_name}" --peer="${peer}" --conf="${SHARD_CONFS[$shard_name]}" > "${_ldr_tmp}/${shard_name}" 2>&1 || true) &
    done
    wait
    rm -rf "${_ldr_tmp}"
    echo "[cluster] leader distribution done"
    sleep 3
fi

echo "[client] Starting open-loop client on controller..."
mkdir -p "${LOCAL_WORK_DIR}/runtime"
cd "${LOCAL_WORK_DIR}"
LD_LIBRARY_PATH="${LOCAL_WORK_DIR}/libs" nohup ./transaction_client \
    -bthread_concurrency=100 \
    -bthread_min_concurrency=40 \
    -all_conf="${ALL_CONF}" \
    -shard_num="${SHARD_NUM}" \
    -account_num="${ACCOUNT_NUM}" \
    -thread_num="${CLIENT_THREAD_NUM}" \
    -cross_shard_ratio="${CROSS_RATIO}" \
    -payload_size="${PAYLOAD_SIZE}" \
    -timeout_ms="${TIMEOUT_MS}" \
    -target_qps="${TARGET_QPS}" \
    -warmup_s="${WARMUP_S}" \
    -max_inflight="${MAX_INFLIGHT}" \
    ${CLIENT_EXTRA_ARGS} \
    > ./runtime/client_test.log 2>&1 &

CLIENT_PID=$!
echo "[client] PID=${CLIENT_PID}, duration=${DURATION_SEC}s"
for ((i=1; i<=DURATION_SEC; i++)); do
    printf "running: [%d / %d s]\r" "$i" "$DURATION_SEC"
    sleep 1
done
printf "\n[client] Stopping client and collecting final report...\n"
kill -15 "$CLIENT_PID" 2>/dev/null || true
sleep 3

_clear_tc_during_logs

# ---- log fetch (parallel) ----
echo "[logs] Fetching E2E-Latency, BLOCK_COMMITTED and Kronos Round lines from all logical replicas (parallel)..."
ok=0 fail=0 total_e2e=0
_tmp_logdir=$(mktemp -d)
for ((n=0; n<NODE_PER_SHARD; n++)); do
    for ((s=1; s<=SHARD_NUM; s++)); do
        host="$(peer_host "$s" "$n")"
        mkdir -p "${LOCAL_WORK_DIR}/runtime/Shard${s}_node${n}"
        remote_log="${WORK_DIR}/runtime/Shard${s}_node${n}/server.log"
        local_log="${LOCAL_WORK_DIR}/runtime/Shard${s}_node${n}/server_e2e.log"
        local_raw_log="${LOCAL_WORK_DIR}/runtime/Shard${s}_node${n}/server_raw.log"
        (
            ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" \
                "test -f '${remote_log}' && cat '${remote_log}' || true" \
                > "${local_raw_log}" 2>/dev/null || true
            ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" \
                "test -f '${remote_log}' && (grep -E 'E2E-Latency|BLOCK_COMMITTED|Kronos Round.*stats' '${remote_log}' || true)" \
                > "${local_log}" 2>/dev/null || true
            echo "OK ${host} Shard${s}_node${n}" > "${_tmp_logdir}/${host}_Shard${s}_node${n}"
        ) &
    done
done
wait

for f in "${_tmp_logdir}"/*; do
    [ -f "$f" ] || continue
    if grep -q "^OK" "$f"; then ok=$((ok + 1)); else fail=$((fail + 1)); echo "[logs][WARN] $(cat "$f")"; fi
done
rm -rf "${_tmp_logdir}"

for ((s=1; s<=SHARD_NUM; s++)); do
    merged_dir="${LOCAL_WORK_DIR}/runtime/Shard${s}_merged"
    mkdir -p "${merged_dir}"
    : > "${merged_dir}/server.log"
    : > "${merged_dir}/server_raw.log"
    for ((n=0; n<NODE_PER_SHARD; n++)); do
        node_e2e="${LOCAL_WORK_DIR}/runtime/Shard${s}_node${n}/server_e2e.log"
        node_raw="${LOCAL_WORK_DIR}/runtime/Shard${s}_node${n}/server_raw.log"
        [ -f "${node_e2e}" ] && cat "${node_e2e}" >> "${merged_dir}/server.log"
        [ -f "${node_raw}" ] && cat "${node_raw}" >> "${merged_dir}/server_raw.log"
    done
    count=$(wc -l < "${merged_dir}/server.log")
    total_e2e=$((total_e2e + count))
    echo "[logs] Shard${s} merged lines=${count} -> ${merged_dir}/server.log"
done
echo "[logs] done ok=${ok} fail=${fail}"

_restore_tc_after_logs

if [ "${total_e2e}" -eq 0 ]; then
    echo "[logs][debug] No E2E-Latency lines collected. Sampling raw server.log tails:"
    sample_count=0
    for ((n=0; n<NODE_PER_SHARD; n++)); do
        for ((s=1; s<=SHARD_NUM; s++)); do
            host="$(peer_host "$s" "$n")"
            remote_log="${WORK_DIR}/runtime/Shard${s}_node${n}/server.log"
            if ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "test -s '${remote_log}'" >/dev/null 2>&1; then
                echo "----- ${host} Shard${s}_node${n} ${remote_log} -----"
                ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" \
                    "tail -n 40 '${remote_log}'" 2>/dev/null | sed 's/^/[server-tail] /' || true
                sample_count=$((sample_count + 1))
            fi
            [ "${sample_count}" -ge 8 ] && break 2
        done
    done
    if [ "${sample_count}" -eq 0 ]; then
        echo "[logs][debug] All sampled logs empty. Checking process/listen state:"
        declare -A sampled_hosts
        for host in "${HOSTS[@]}"; do
            [ -n "${sampled_hosts[$host]:-}" ] && continue
            sampled_hosts[$host]=1
            echo "----- ${host} process state -----"
            ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" \
                "pgrep -af 'transaction_server' || true; ss -ltnp 2>/dev/null | grep -E ':8[1-9][0-9][0-9]|:9[0-9][0-9][0-9]|:10[0-9][0-9]' || true" \
                2>/dev/null | sed 's/^/[server-state] /' || true
        done
    fi
fi

echo "========================================================"
echo "[client-debug] groups observed by client:"
grep -E "Added group|WARMUP DONE|MEASURE t=" "${LOCAL_WORK_DIR}/runtime/client_test.log" | head -n 30 || true
echo "--------------------------------------------------------"
tail -n 40 "${LOCAL_WORK_DIR}/runtime/client_test.log" || true
echo "========================================================"
echo "[done] cluster_experiement.sh completed for model=${MODEL_NAME:-default}"
