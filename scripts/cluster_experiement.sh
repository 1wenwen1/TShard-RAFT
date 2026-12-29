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

# ==================== AHL reference committee (RefC) ====================
# AHL runs one binary (transaction_server_ahlref) in two roles: the data shards
# (Shard1..ShardN) and a dedicated BFT reference committee R (group "RefC").
#
# REF_NODE_COUNT=0 -- the default -- makes every RefC branch in this script
# unreachable, so conf generation, the launch loops, the readiness checks and
# log fetching stay byte-for-byte the pre-AHL behaviour for TEEShard, Gearbox
# and Kronos. Nothing below may depend on RefC being on.
REF_GROUP="${REF_GROUP:-RefC}"
REF_NODE_COUNT="${REF_NODE_COUNT:-0}"
REF_DEBUG="${REF_DEBUG:-false}"
# RefC's ports start above every data-shard port. Shard N's highest port is
# BASE_PORT + (SHARD_NUM-1)*PORT_STRIDE + NODE_PER_SHARD-1, so adding a full
# NODE_PER_SHARD clears it even when PORT_STRIDE < NODE_PER_SHARD (which is the
# case for the 1000-node 8x125 layout, where PORT_STRIDE=100 < 125).
# 1000-node AHL: 8100 + 8*100 + 125 = 9025, clear of Shard8's 8924.
REF_BASE_PORT="${REF_BASE_PORT:-$((BASE_PORT + SHARD_NUM * PORT_STRIDE + NODE_PER_SHARD))}"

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
    local lo_clear="" lo_apply=""
    if [ "${NETEM_INCLUDE_LO:-true}" = "true" ]; then
        lo_clear="; tc qdisc del dev lo root 2>/dev/null || true"
        lo_apply="; tc qdisc replace dev lo root netem delay ${delay_ms}ms"
    fi
    case "${action}" in
        clear) echo "${iface_expr}; if [ -n \"\$dev\" ]; then tc qdisc del dev \"\$dev\" root 2>/dev/null || true; fi${lo_clear}" ;;
        apply) echo "modprobe sch_netem 2>/dev/null; ${iface_expr}; if [ -z \"\$dev\" ]; then echo '[netem-error] no default interface' >&2; exit 1; fi; tc qdisc replace dev \"\$dev\" root netem delay ${delay_ms}ms${lo_apply}" ;;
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

# RefC nodes round-robin over the same HOSTS list, offset past every data node
# so the extra R procs spread across the fleet instead of stacking on the first
# few boxes. With 1000 data nodes on 50 hosts this adds ceil(125/50)=3 procs to
# some boxes (20 -> 23), which is the cost of R being a dedicated committee.
ref_peer_host() {
    local node_index=$1
    local total_data=$((SHARD_NUM * NODE_PER_SHARD))
    echo "${HOSTS[$(((total_data + node_index) % ${#HOSTS[@]}))]}"
}

ref_peer_port() { echo $((REF_BASE_PORT + $1)); }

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
if [ "${REF_NODE_COUNT}" -gt 0 ]; then
    echo "===   + RefC: group=${REF_GROUP} ref_nodes=${REF_NODE_COUNT} port_base=${REF_BASE_PORT} (total logical replicas=$((SHARD_NUM * NODE_PER_SHARD + REF_NODE_COUNT))) ==="
fi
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

# RefC's own raft configuration. Deliberately NOT folded into ALL_CONF:
#   * a data shard reads ALL_CONF to decide EC chunk placement, so R would
#     receive EC chunks;
#   * the client reads ALL_CONF to pick which groups to send user txs to, so R
#     would receive user transactions.
# R learns the data shards it must talk to from its own -all_conf, which is the
# plain data-shard ALL_CONF above -- no second string is needed.
REF_CONF=""
if [ "${REF_NODE_COUNT}" -gt 0 ]; then
    for ((n=0; n<REF_NODE_COUNT; n++)); do
        [ "$n" -gt 0 ] && REF_CONF+=","
        REF_CONF+="$(ref_peer_host "$n"):$(ref_peer_port "$n"):0"
    done
fi

echo "[config] ALL_CONF=${ALL_CONF}"
if [ "${REF_NODE_COUNT}" -gt 0 ]; then
    echo "[config] REF_GROUP=${REF_GROUP} REF_NODE_COUNT=${REF_NODE_COUNT} REF_BASE_PORT=${REF_BASE_PORT}"
    echo "[config] REF_CONF=${REF_CONF}"
    echo "[config] TOTAL_LOGICAL=$((SHARD_NUM * NODE_PER_SHARD + REF_NODE_COUNT)) (data=$((SHARD_NUM * NODE_PER_SHARD)) + RefC=${REF_NODE_COUNT})"
fi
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
# RefC's conf travels in its own file. Only written (and only pushed) when the
# committee is on, so a disabled run pushes exactly the same file set as before.
_conf_files=("${_confs_dir}/all_conf.txt" "${_confs_dir}/Shard"*.conf)
if [ "${REF_NODE_COUNT}" -gt 0 ]; then
    printf '%s' "${REF_CONF}" > "${_confs_dir}/ref_conf.txt"
    _conf_files+=("${_confs_dir}/ref_conf.txt")
fi
declare -A _pushed
_pushdir=$(mktemp -d)
for host in "${HOSTS[@]}"; do
    [ -n "${_pushed[$host]:-}" ] && continue
    _pushed[$host]=1
    (
        ssh -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" "mkdir -p '${WORK_DIR}/runtime/conf'" 2>/dev/null
        scp -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 \
            "${_conf_files[@]}" \
            "${REMOTE_USER}@${host}:${WORK_DIR}/runtime/conf/" 2>/dev/null
        echo "OK" > "${_pushdir}/${host}"
    ) &
done
wait
rm -rf "${_pushdir}"
echo "[cluster] conf push done on $(printf '%s\n' "${!_pushed[@]}" | wc -l) hosts"

# ---- start servers ----
echo "[cluster] Starting server processes (parallel)..."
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
        # Only read ref_conf when the committee exists: with REF_NODE_COUNT=0 the
        # command string stays byte-for-byte identical to the pre-AHL one.
        if [ "${REF_NODE_COUNT}" -gt 0 ]; then
            scmd+="ref_conf=\$(cat ../conf/ref_conf.txt) && "
        fi
        scmd+="LD_LIBRARY_PATH='${WORK_DIR}/libs:/usr/local/lib64' nohup ../../${SERVER_BIN} ${SERVER_EXTRA_ARGS} "
        scmd+="-port=${port} -ip='${host}' -group='${shard_name}' "
        scmd+="-conf=\"\${shard_conf}\" -all_conf=\"\${all_conf}\" "
        # AHL: the source shard hands cross-shard txs to R instead of
        # coordinating them locally. -ref_conf non-empty is what enables that
        # path; without it the binary is plain TEEShard.
        if [ "${REF_NODE_COUNT}" -gt 0 ]; then
            scmd+="-ref_conf=\"\${ref_conf}\" -ref_group='${REF_GROUP}' "
        fi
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
        # NOTE: -recover_from_ec is ONLY passed on the fault-inject RESTART (see
        # the reload_cmd below). It must NOT be passed on this steady-state start:
        # a node booting with it runs recover_shard_from_ec() before
        # RunUntilAskedToQuit(), and discover_max_height() blocks ~36s on WAN
        # (30 probes x 6 peers x 200ms RTT) — the whole 10s steady window elapses
        # while the target shard is still stuck probing, so it never produces or
        # EC-distributes a single block and recovery later finds no chunks.
        scmd+="-minloglevel=0 -v=0 </dev/null > server.log 2>&1 &"
        start_cmds[$host]="${start_cmds[$host]:-}${scmd}"$'\n'
        total_procs=$((total_procs + 1))
    done
done
# ---- AHL reference committee (RefC) ----
# R is a DEDICATED committee, not carved out of the data shards: the data
# topology stays exactly SHARD_NUM x NODE_PER_SHARD and R adds REF_NODE_COUNT
# more replicas. For the 1000-node layout that is 8x125 data + 20 R = 1020.
# The total is recorded in params; 1020 vs TEEShard's 1000 is a real difference
# (the paper grants R a dedicated extra committee) and must be annotated, not hidden.
# R=20 is a DELIBERATE deviation from the paper's one-shard's-worth (125) -- see
# ahl_ref/README_AHL_REF.md 'Deliberate deviations' item 4 before changing it.
if [ "${REF_NODE_COUNT}" -gt 0 ]; then
    # Same seed trick as the data shards: exactly one R node gets a long
    # election window so it fires first and wins before the other 19 timers
    # expire. Node SHARD_NUM%(REF_NODE_COUNT) is chosen so the seed lands on a
    # host that does not already carry a data-shard seed leader.
    ref_seed_node=$(( SHARD_NUM % REF_NODE_COUNT ))
    for ((n=0; n<REF_NODE_COUNT; n++)); do
        host="$(ref_peer_host "$n")"
        port="$(ref_peer_port "$n")"
        listen_ports_by_host[$host]="${listen_ports_by_host[$host]:-} ${port}"
        rcmd="cd '${WORK_DIR}' && mkdir -p runtime/${REF_GROUP}_node${n} && cd runtime/${REF_GROUP}_node${n} && "
        rcmd+="all_conf=\$(cat ../conf/all_conf.txt) && ref_conf=\$(cat ../conf/ref_conf.txt) && "
        rcmd+="LD_LIBRARY_PATH='${WORK_DIR}/libs:/usr/local/lib64' nohup ../../${SERVER_BIN} ${SERVER_EXTRA_ARGS} "
        rcmd+="-port=${port} -ip='${host}' -group='${REF_GROUP}' "
        # -conf, -ref_conf and -all_conf are ALL load-bearing on R:
        #   -conf     R's raft group configuration -- the group must elect a leader
        #   -ref_conf gates RefCommittee::_enabled, and submit_decision() opens
        #             with `if (!_enabled) return false;`. Without it R never
        #             delivers the decision, the source shard never applies
        #             commit/abort, and the client waits forever.
        #   -all_conf fills _shard_confs, which on_ref_begin() reads to learn the
        #             source shard's conf that submit_decision() needs in order to
        #             resolve that shard's leader.
        rcmd+="-conf=\"\${ref_conf}\" -ref_conf=\"\${ref_conf}\" -all_conf=\"\${all_conf}\" "
        rcmd+="-ref_group='${REF_GROUP}' -is_ref_committee=true -ref_debug=${REF_DEBUG} "
        # R holds no account state, so it never takes part in EC distribution.
        rcmd+="-enable_ec=false -EC_K=${EC_K} -EC_M=${EC_M} "
        rcmd+="-block_interval=${BLOCK_INT} -max_items_per_block=${MAX_ITEMS} "
        rcmd+="-data_path=./data -initial_account_num=${ACCOUNT_NUM} "
        if [ "$n" -eq "$ref_seed_node" ]; then rnode_election_ms="${ELECTION_SEED_MS:-10000}"; else rnode_election_ms="${ELECTION_TIMEOUT_MS:-5000}"; fi
        rcmd+="-election_timeout_ms=${rnode_election_ms} -raft_rpc_channel_connect_timeout_ms=1000 "
        rcmd+="-minloglevel=0 -v=0 </dev/null > server.log 2>&1 &"
        start_cmds[$host]="${start_cmds[$host]:-}${rcmd}"$'\n'
        total_procs=$((total_procs + 1))
    done
    echo "[cluster] RefC: queued ${REF_NODE_COUNT} reference-committee procs (group=${REF_GROUP}, seed node=${ref_seed_node})"
fi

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

# ==================== Fault Injection: Leader Crash ====================
# Gated entirely by env vars. Does NOT affect normal experiments.
# To trigger: set FAULT_INJECT_LEADER_CRASH=true before calling run_one_model.
#
# Timeline (controlled via env vars):
#   t=0:             client warmup ends, MEASURE begins
#   t=TRIGGER_SEC:   iptables DROP leader port → leader isolated
#   t=TRIGGER+SILENCE: iptables RESTORE → old leader rejoins as follower
#   t=DURATION_SEC:  experiment ends
#
# WAIT-FOR-MEASURE: the main loop pauses until the client prints
# [WARMUP DONE] so that the loop counter `i` == client [MEASURE t=N].
if [ "${FAULT_INJECT_LEADER_CRASH:-false}" = "true" ]; then
    echo "[fault-inject] Waiting for client warmup to finish..."
    _fi_waited=0
    while ! grep -q "WARMUP DONE" "${LOCAL_WORK_DIR}/runtime/client_test.log" 2>/dev/null; do
        sleep 1
        _fi_waited=$((_fi_waited + 1))
        if [ "${_fi_waited}" -ge 120 ]; then
            echo "[fault-inject] WARNING: WARMUP_DONE not seen after 120s, proceeding anyway"
            break
        fi
    done
    echo "[fault-inject] Warmup done. Main loop start aligned with MEASURE t=0."
fi
#   t=TRIGGER_SEC:   iptables DROP INPUT+OUTPUT leader port → leader fully isolated
#   t=TRIGGER+15s:   iptables RESTORE INPUT+OUTPUT → old leader rejoins as follower
#   t=DURATION_SEC:  experiment ends
#
# The leader is identified as seed_node = (shard-1) % NODE_PER_SHARD,
# the same node that won the initial election via short timeout.
# Crashes all shards listed in FAULT_INJECT_SHARDS (comma-separated, default "1").
# If FAULT_INJECT_SHARDS is a single positive integer N, it expands to shards 1..N.
# Each shard's leader gets its own iptables INPUT+OUTPUT DROP on its port.
if [ "${FAULT_INJECT_LEADER_CRASH:-false}" = "true" ]; then
    _fi_raw="${FAULT_INJECT_SHARDS:-${FAULT_INJECT_SHARD:-1}}"
    _fi_trigger="${FAULT_INJECT_TRIGGER_SEC:-10}"
    _fi_silence="${FAULT_INJECT_SILENCE_SEC:-15}"

    # Expand: a single positive integer N means shards 1..N; a comma list is
    # taken literally (e.g. "1,3,5" or "1..5").
    _fi_shards_csv=""
    echo "[fault-inject] DEBUG _fi_raw=[${_fi_raw}]" >&2
    if [[ "${_fi_raw}" =~ ^[1-9][0-9]*$ ]]; then
        for ((_fi_s=1; _fi_s<=_fi_raw; _fi_s++)); do
            _fi_shards_csv="${_fi_shards_csv:+${_fi_shards_csv},}${_fi_s}"
        done
        echo "[fault-inject] DEBUG expanded to [_fi_shards_csv=${_fi_shards_csv}]" >&2
    else
        _fi_shards_csv="${_fi_raw}"
        echo "[fault-inject] DEBUG literal list [_fi_shards_csv=${_fi_shards_csv}]" >&2
    fi

    # Parse into arrays of (host, port, shard).
    _fi_hosts=()
    _fi_ports=()
    _fi_shard_labels=()
    IFS=',' read -ra _fi_shard_arr <<< "${_fi_shards_csv}"
    echo "[fault-inject] DEBUG parsed ${#_fi_shard_arr[@]} shard(s): [${_fi_shard_arr[*]}]" >&2
    for _fi_s in "${_fi_shard_arr[@]}"; do
        _fi_s=$(printf '%s' "${_fi_s}" | xargs)       # trim
        [ -z "${_fi_s}" ] && continue
        _fi_n=$(( (_fi_s - 1) % NODE_PER_SHARD ))
        _fi_hosts+=("$(peer_host "$_fi_s" "$_fi_n")")
        _fi_ports+=("$(peer_port "$_fi_s" "$_fi_n")")
        _fi_shard_labels+=("Shard${_fi_s}")
    done

    echo "[fault-inject] =========================================="
    echo "[fault-inject] Leader Crash experiment: ${_fi_shard_labels[*]}"
    echo "[fault-inject]   trigger after : ${_fi_trigger}s"
    echo "[fault-inject]   silence period: ${_fi_silence}s"
    for _fi_idx in "${!_fi_shard_labels[@]}"; do
        echo "[fault-inject]   ${_fi_shard_labels[_fi_idx]}: ${_fi_hosts[_fi_idx]}:${_fi_ports[_fi_idx]}"
    done
    echo "[fault-inject] =========================================="

    # Clean up stale iptables rules from previous runs — fire-and-forget
    # with a per-ssh timeout so an unreachable host never blocks the loop.
    # IMPORTANT: save PIDs and kill ONLY those — %1 is the CLIENT process!
    _fi_cleanup_pids=()
    for _fi_idx in "${!_fi_shard_labels[@]}"; do
        _fi_h="${_fi_hosts[_fi_idx]}"
        _fi_p="${_fi_ports[_fi_idx]}"
        timeout --foreground 10 ssh -n \
            -i "${KEY_FILE}" \
            -o StrictHostKeyChecking=no \
            -o UserKnownHostsFile=/dev/null \
            -o ConnectTimeout=3 \
            -o ServerAliveInterval=3 \
            -o ServerAliveCountMax=1 \
            "${REMOTE_USER}@${_fi_h}" \
            "iptables -D INPUT -p tcp --dport ${_fi_p} -j DROP 2>/dev/null || true; \
             iptables -D OUTPUT -p tcp --sport ${_fi_p} -j DROP 2>/dev/null || true" 2>/dev/null &
        _fi_cleanup_pids+=($!)
    done
    # Brief bounded wait; kill stragglers after 5s.
    sleep 5
    for _pid in "${_fi_cleanup_pids[@]}"; do
        kill "${_pid}" 2>/dev/null || true
    done

    # Track whether inject/restore have fired (set inside the main loop).
    _fi_dropped=0
    _fi_restored=0
    # Initialise fault-events file for append_csv.py --per-second phase annotation.
    :> "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
fi

# ==================== Fault Injection: Shard Recovery ====================
# Gated by FAULT_INJECT_SHARD_RECOVERY=true. Does NOT affect normal experiments.
# Mutually exclusive with FAULT_INJECT_LEADER_CRASH.
#
# Timeline:
#   t=0:              client warmup ends, MEASURE begins
#   t=TRIGGER_SEC:    iptables DROP all target-shard ports + kill -9 processes + rm -rf data
#   t=TRIGGER+SILENCE: restart target-shard with -recover_from_ec=true
#   t=TRIGGER+SILENCE+10: iptables RESTORE
#   t=DURATION_SEC:   experiment ends
if [ "${FAULT_INJECT_SHARD_RECOVERY:-false}" = "true" ]; then
    echo "[fault-inject] Waiting for client warmup to finish..."
    _sr_waited=0
    while ! grep -q "WARMUP DONE" "${LOCAL_WORK_DIR}/runtime/client_test.log" 2>/dev/null; do
        sleep 1
        _sr_waited=$((_sr_waited + 1))
        if [ "${_sr_waited}" -ge 120 ]; then
            echo "[fault-inject] WARNING: WARMUP_DONE not seen after 120s, proceeding anyway"
            break
        fi
    done
    echo "[fault-inject] Warmup done. Main loop aligned with MEASURE t=0."

    _sr_raw="${FAULT_INJECT_SHARDS:-1}"
    _sr_nodes_per_shard="${FAULT_INJECT_NODES_PER_SHARD:-0}"
    _sr_trigger="${FAULT_INJECT_TRIGGER_SEC:-10}"
    _sr_silence="${FAULT_INJECT_SILENCE_SEC:-25}"
    _sr_wipe_data="${FAULT_INJECT_WIPE_DATA:-true}"

    # Expand shard list
    _sr_shards_csv=""
    if [[ "${_sr_raw}" =~ ^[1-9][0-9]*$ ]]; then
        for ((_s=1; _s<=_sr_raw; _s++)); do
            _sr_shards_csv="${_sr_shards_csv:+${_sr_shards_csv},}${_s}"
        done
    else
        _sr_shards_csv="${_sr_raw}"
    fi

    IFS=',' read -ra _sr_shards <<< "${_sr_shards_csv}"
    _sr_all_hosts=()
    _sr_all_ports=()
    _sr_all_shards=()
    _sr_all_nodes=()

    _sr_kill_count="${NODE_PER_SHARD}"
    if [ "${_sr_nodes_per_shard}" -gt 0 ] && [ "${_sr_nodes_per_shard}" -lt "${NODE_PER_SHARD}" ]; then
        _sr_kill_count="${_sr_nodes_per_shard}"
    fi
    for _s in "${_sr_shards[@]}"; do
        _s=$(printf '%s' "${_s}" | xargs)
        [ -z "${_s}" ] && continue
        for ((_n=0; _n<_sr_kill_count; _n++)); do
            _sr_all_hosts+=("$(peer_host "$_s" "$_n")")
            _sr_all_ports+=("$(peer_port "$_s" "$_n")")
            _sr_all_shards+=("Shard${_s}")
            _sr_all_nodes+=("${_n}")
        done
    done

    echo "[fault-inject] =========================================="
    echo "[fault-inject] Shard Recovery experiment: target shards [${_sr_shards[*]}]"
    echo "[fault-inject]   trigger after : ${_sr_trigger}s"
    echo "[fault-inject]   silence period: ${_sr_silence}s"
    echo "[fault-inject]   wipe data     : ${_sr_wipe_data}"
    echo "[fault-inject]   total targets : ${#_sr_all_hosts[@]} processes"
    echo "[fault-inject] =========================================="

    # Clean up stale iptables rules from previous runs
    # IMPORTANT: save PIDs and kill ONLY those — %1 is the CLIENT process!
    _sr_cleanup_pids=()
    for _i in "${!_sr_all_hosts[@]}"; do
        _h="${_sr_all_hosts[_i]}"
        _p="${_sr_all_ports[_i]}"
        timeout --foreground 10 ssh -n \
            -i "${KEY_FILE}" \
            -o StrictHostKeyChecking=no \
            -o UserKnownHostsFile=/dev/null \
            -o ConnectTimeout=3 \
            -o ServerAliveInterval=3 \
            -o ServerAliveCountMax=1 \
            "${REMOTE_USER}@${_h}" \
            "iptables -D INPUT -p tcp --dport ${_p} -j DROP 2>/dev/null || true; \
             iptables -D OUTPUT -p tcp --sport ${_p} -j DROP 2>/dev/null || true" 2>/dev/null &
        _sr_cleanup_pids+=($!)
    done
    sleep 5
    for _pid in "${_sr_cleanup_pids[@]}"; do
        kill "${_pid}" 2>/dev/null || true
    done
    # Regression check: ensure the CLIENT survived cleanup (kill %N bug fix).
    # fault_debug.log is the single diagnostic sink; _fd() is defined just below,
    # so write directly here (client PID check runs before the main loop).
    if kill -0 "${CLIENT_PID}" 2>/dev/null; then
        echo "[$(date '+%H:%M:%S.%3N')] client ALIVE pid=${CLIENT_PID} after iptables cleanup" >> "${LOCAL_WORK_DIR}/runtime/fault_debug.log"
    else
        echo "[$(date '+%H:%M:%S.%3N')] client DEAD pid=${CLIENT_PID} after iptables cleanup — REGRESSION?" >> "${LOCAL_WORK_DIR}/runtime/fault_debug.log"
    fi

    _sr_dropped=0
    _sr_restarted=0
    _sr_restored=0

    # Phase timing. Default (original): RESTART at trigger+silence, then RESTORE
    # 15s later — recovery runs while Shard1 OUTPUT is still iptables-DROPPED, so
    # GetChunk RPCs can't egress (discover_max_height=0, starting fresh).
    # FAULT_INJECT_RESTORE_BEFORE_RESTART=true (set only by run_shard_recovery.sh):
    #   RESTORE first (unblock), then RESTART 2s later → recovery runs on open net.
    _sr_restart_at=$((_sr_trigger + _sr_silence))
    _sr_restore_at=$((_sr_trigger + _sr_silence + 15))
    if [ "${FAULT_INJECT_RESTORE_BEFORE_RESTART:-false}" = "true" ]; then
        _sr_restore_at=$((_sr_trigger + _sr_silence))
        _sr_restart_at=$((_sr_trigger + _sr_silence + 2))
    fi

    :> "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
fi

# ==================== Fault-inject diagnostics ====================
# Every SSH in the fault-inject phases logs host + rc + elapsed_ms to
# fault_debug.log. A hang is pin-pointable: the host MISSING its DONE line
# is the culprit. _wait_pids adds a bounded wait so a dead SSH can never
# wedge the whole run — stragglers are dumped with their cmdline.
_FD_LOG="${LOCAL_WORK_DIR}/runtime/fault_debug.log"
_fd() { echo "[$(date '+%H:%M:%S.%3N')] $*" >> "${_FD_LOG}"; }

# _wait_pids <label> <pid>... — wait ≤30s for all PIDs; report stragglers.
_wait_pids() {
    local label=$1; shift
    local deadline=$(( SECONDS + 30 ))
    local alive=0 p
    while [ "${SECONDS}" -lt "${deadline}" ]; do
        alive=0
        for p in "$@"; do
            if kill -0 "${p}" 2>/dev/null; then alive=1; fi
        done
        if [ "${alive}" -eq 0 ]; then
            _fd "${label}: all $# subshells done (waited $((30 - (deadline - SECONDS)))s)"
            return 0
        fi
        sleep 1
    done
    _fd "${label}: HANG — $# subshells still running after 30s:"
    for p in "$@"; do
        if kill -0 "${p}" 2>/dev/null; then
            _fd "  ${label} HANG pid=${p} cmd=$(ps -o args= -p "${p}" 2>/dev/null | tr '\n' ' ' | head -c 250)"
        fi
    done
}

for ((i=1; i<=DURATION_SEC; i++)); do
    # ---- fault injection: Leader Crash (synced to MEASURE second count) ----
    if [ "${FAULT_INJECT_LEADER_CRASH:-false}" = "true" ]; then
        if [ "${_fi_dropped}" -eq 0 ] && [ "$i" -ge "${_fi_trigger}" ]; then
            _fi_dropped=1
            for _fi_idx in "${!_fi_shard_labels[@]}"; do
                _fi_h="${_fi_hosts[_fi_idx]}"
                _fi_p="${_fi_ports[_fi_idx]}"
                _fi_s="${_fi_shard_labels[_fi_idx]}"
                echo "[fault-inject] $(date '+%H:%M:%S') DROPPING ${_fi_s} ${_fi_h}:${_fi_p} (MEASURE t=${i}s)"
                echo "DROP ${i}" >> "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
                ssh -n -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 \
                    "${REMOTE_USER}@${_fi_h}" \
                    "iptables -A INPUT -p tcp --dport ${_fi_p} -j DROP && \
                     iptables -A OUTPUT -p tcp --sport ${_fi_p} -j DROP" &
            done
        fi
        if [ "${_fi_restored}" -eq 0 ] && [ "${_fi_dropped}" -eq 1 ] \
           && [ "$i" -ge "$((_fi_trigger + _fi_silence))" ]; then
            _fi_restored=1
            for _fi_idx in "${!_fi_shard_labels[@]}"; do
                _fi_h="${_fi_hosts[_fi_idx]}"
                _fi_p="${_fi_ports[_fi_idx]}"
                _fi_s="${_fi_shard_labels[_fi_idx]}"
                echo "[fault-inject] $(date '+%H:%M:%S') RESTORING ${_fi_s} ${_fi_h}:${_fi_p} (MEASURE t=${i}s)"
                echo "RESTORE ${i}" >> "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
                ssh -n -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 \
                    "${REMOTE_USER}@${_fi_h}" \
                    "iptables -D INPUT -p tcp --dport ${_fi_p} -j DROP 2>/dev/null || true; \
                     iptables -D OUTPUT -p tcp --sport ${_fi_p} -j DROP 2>/dev/null || true" &
            done
        fi
    fi

    # ---- fault injection: Shard Recovery (synced to MEASURE second count) ----
    if [ "${FAULT_INJECT_SHARD_RECOVERY:-false}" = "true" ]; then
        # DROP phase: kill ALL target-shard processes + wipe data
        if [ "$_sr_dropped" -eq 0 ] && [ "$i" -ge "$_sr_trigger" ]; then
            _sr_dropped=1
            echo "[fault-inject] $(date '+%H:%M:%S') SHARD RECOVERY DROP + KILL (MEASURE t=${i}s)"
            echo "DROP ${i}" >> "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
            _fd "DROP start: ${#_sr_all_hosts[@]} targets, trigger=${_sr_trigger}s silence=${_sr_silence}s wipe=${_sr_wipe_data}"
            _drop_pids=()
            for _j in "${!_sr_all_hosts[@]}"; do
                _h="${_sr_all_hosts[_j]}"
                _p="${_sr_all_ports[_j]}"
                _sh="${_sr_all_shards[_j]}"
                _nn="${_sr_all_nodes[_j]}"
                (
                    _t0=$(date +%s%3N)
                    # Combine all 3 ops into ONE SSH call to minimise hang surface.
                    # timeout --foreground kills the whole process tree.
                    _sr_wipe_cmd=""
                    if [ "${_sr_wipe_data}" = "true" ]; then
                        _sr_wipe_cmd="rm -rf '${WORK_DIR}/runtime/${_sh}_node${_nn}/data'; "
                    fi
                    _sr_kill_cmd="pkill -9 -f \"transaction_server.*-group=${_sh} \" 2>/dev/null"
                    if [ "${_sr_nodes_per_shard}" -gt 0 ] && [ "${_sr_nodes_per_shard}" -lt "${NODE_PER_SHARD}" ]; then
                        _sr_kill_cmd="pkill -9 -f \"transaction_server.*-port=${_p} \" 2>/dev/null"
                    fi
                    timeout --foreground 15 ssh -n \
                        -i "${KEY_FILE}" \
                        -o StrictHostKeyChecking=no \
                        -o UserKnownHostsFile=/dev/null \
                        -o ConnectTimeout=5 \
                        -o ServerAliveInterval=3 \
                        -o ServerAliveCountMax=2 \
                        "${REMOTE_USER}@${_h}" \
                        "iptables -A INPUT -p tcp --dport ${_p} -j DROP 2>/dev/null; \
                         iptables -A OUTPUT -p tcp --sport ${_p} -j DROP 2>/dev/null; \
                         ${_sr_kill_cmd}; \
                         ${_sr_wipe_cmd} \
                         echo ok" 2>/dev/null
                    _rc=$?
                    _t1=$(date +%s%3N)
                    if [ "${_rc}" -eq 124 ]; then
                        _fd "DROP TIMEOUT host=${_h} shard=${_sh} node=${_nn} elapsed=$((_t1-_t0))ms"
                    elif [ "${_rc}" -ne 0 ]; then
                        _fd "DROP FAIL host=${_h} shard=${_sh} node=${_nn} rc=${_rc} elapsed=$((_t1-_t0))ms"
                    else
                        _fd "DROP OK host=${_h} shard=${_sh} node=${_nn} elapsed=$((_t1-_t0))ms"
                    fi
                ) &
                _drop_pids+=($!)
            done
            _wait_pids "DROP" "${_drop_pids[@]}"
            echo "[fault-inject] $(date '+%H:%M:%S') All target shard processes killed and data wiped"
        fi

        # RESTART phase: restart with -recover_from_ec=true.
        # Default: fires at trigger+silence (original behavior).
        # With FAULT_INJECT_RESTORE_BEFORE_RESTART=true: fires only AFTER iptables
        # RESTORE has unblocked the shard, so recovery GetChunk RPCs can egress.
        if [ "$_sr_restarted" -eq 0 ] && [ "$_sr_dropped" -eq 1 ] \
           && [ "$i" -ge "$_sr_restart_at" ] \
           && { [ "${FAULT_INJECT_RESTORE_BEFORE_RESTART:-false}" != "true" ] || [ "$_sr_restored" -eq 1 ]; }; then
            _sr_restarted=1
            echo "[fault-inject] $(date '+%H:%M:%S') SHARD RECOVERY RESTART with -recover_from_ec=true (MEASURE t=${i}s)"
            _fd "RESTART start: ${#_sr_all_hosts[@]} targets"
            _restart_pids=()
            for _j in "${!_sr_all_hosts[@]}"; do
                _h="${_sr_all_hosts[_j]}"
                _p="${_sr_all_ports[_j]}"
                _sh="${_sr_all_shards[_j]}"
                _nn="${_sr_all_nodes[_j]}"
                _s_num="${_sh#Shard}"
                seed_node=$(( (_s_num - 1) % NODE_PER_SHARD ))
                if [ "$_nn" -eq "$seed_node" ]; then node_election_ms="${ELECTION_SEED_MS:-10000}"; else node_election_ms="${ELECTION_TIMEOUT_MS:-5000}"; fi
                (
                    _t0=$(date +%s%3N)
                    reload_cmd="cd '${WORK_DIR}' && mkdir -p runtime/${_sh}_node${_nn} && cd runtime/${_sh}_node${_nn} && "
                    reload_cmd+="shard_conf=\$(cat ../conf/${_sh}.conf) && all_conf=\$(cat ../conf/all_conf.txt) && "
                    reload_cmd+="LD_LIBRARY_PATH='${WORK_DIR}/libs:/usr/local/lib64' nohup ../../${SERVER_BIN} ${SERVER_EXTRA_ARGS} "
                    reload_cmd+="-port=${_p} -ip='${_h}' -group='${_sh}' "
                    reload_cmd+="-conf=\"\${shard_conf}\" -all_conf=\"\${all_conf}\" "
                    reload_cmd+="-enable_ec=${ENABLE_EC} -EC_K=${EC_K} -EC_M=${EC_M} "
                    reload_cmd+="-block_interval=${BLOCK_INT} -max_items_per_block=${MAX_ITEMS} "
                    reload_cmd+="-data_path=./data -initial_account_num=${ACCOUNT_NUM} "
                    reload_cmd+="-election_timeout_ms=${node_election_ms} -raft_rpc_channel_connect_timeout_ms=1000 "
                    reload_cmd+="-recover_from_ec=true "   # ← THE KEY FLAG
                    reload_cmd+="-minloglevel=0 -v=0 </dev/null >> server.log 2>&1 &"
                    timeout --foreground 15 ssh -n \
                        -i "${KEY_FILE}" \
                        -o StrictHostKeyChecking=no \
                        -o UserKnownHostsFile=/dev/null \
                        -o ConnectTimeout=8 \
                        -o ServerAliveInterval=3 \
                        -o ServerAliveCountMax=2 \
                        "${REMOTE_USER}@${_h}" "${reload_cmd}" 2>/dev/null
                    _rc=$?
                    _t1=$(date +%s%3N)
                    if [ "${_rc}" -eq 124 ]; then
                        _fd "RESTART TIMEOUT host=${_h} shard=${_sh} node=${_nn} elapsed=$((_t1-_t0))ms"
                    elif [ "${_rc}" -ne 0 ]; then
                        _fd "RESTART FAIL host=${_h} shard=${_sh} node=${_nn} rc=${_rc} elapsed=$((_t1-_t0))ms"
                    else
                        _fd "RESTART OK host=${_h} shard=${_sh} node=${_nn} elapsed=$((_t1-_t0))ms"
                    fi
                ) &
                _restart_pids+=($!)
            done
            _wait_pids "RESTART" "${_restart_pids[@]}"
            echo "[fault-inject] $(date '+%H:%M:%S') Recovery servers launched. EC reconstruction will run during blackout."
        fi

        # RESTORE phase: iptables RESTORE.
        # Default: fires 15s after RESTART (original behavior).
        # With FAULT_INJECT_RESTORE_BEFORE_RESTART=true: fires BEFORE RESTART (at
        # trigger+silence), unblocking the shard first — its processes are already
        # dead, so this is harmless and lets the following restart recover over a
        # working network.
        if [ "$_sr_restored" -eq 0 ] && [ "$_sr_dropped" -eq 1 ] \
           && [ "$i" -ge "$_sr_restore_at" ] \
           && { [ "${FAULT_INJECT_RESTORE_BEFORE_RESTART:-false}" = "true" ] || [ "$_sr_restarted" -eq 1 ]; }; then
            _sr_restored=1
            echo "[fault-inject] $(date '+%H:%M:%S') SHARD RECOVERY RESTORE iptables (MEASURE t=${i}s)"
            echo "RESTORE ${i}" >> "${LOCAL_WORK_DIR}/runtime/fault_events.txt"
            _fd "RESTORE start: ${#_sr_all_hosts[@]} targets"
            _restore_pids=()
            for _j in "${!_sr_all_hosts[@]}"; do
                _h="${_sr_all_hosts[_j]}"
                _p="${_sr_all_ports[_j]}"
                (
                    _t0=$(date +%s%3N)
                    timeout --foreground 15 ssh -n \
                        -i "${KEY_FILE}" \
                        -o StrictHostKeyChecking=no \
                        -o UserKnownHostsFile=/dev/null \
                        -o ConnectTimeout=5 \
                        -o ServerAliveInterval=3 \
                        -o ServerAliveCountMax=2 \
                        "${REMOTE_USER}@${_h}" \
                        "iptables -D INPUT -p tcp --dport ${_p} -j DROP 2>/dev/null || true; \
                         iptables -D OUTPUT -p tcp --sport ${_p} -j DROP 2>/dev/null || true" 2>/dev/null
                    _rc=$?
                    _t1=$(date +%s%3N)
                    _fd "RESTORE rc=${_rc} host=${_h} elapsed=$((_t1-_t0))ms"
                ) &
                _restore_pids+=($!)
            done
            _wait_pids "RESTORE" "${_restore_pids[@]}"
            echo "[fault-inject] $(date '+%H:%M:%S') Network restored, nodes rejoin Raft."
        fi
    fi

    printf "running: [%d / %d s]\r" "$i" "$DURATION_SEC"
    # Diagnose client death mid-measurement (log once). If the client died
    # without us sending SIGTERM, this is the smoking gun for "only N MEASURE rows".
    if [ "${_client_alive_logged:-0}" -eq 0 ] && ! kill -0 "${CLIENT_PID}" 2>/dev/null; then
        _client_alive_logged=1
        _fd "client DEAD mid-measurement at i=${i} pid=${CLIENT_PID}"
    fi
    sleep 1
done
printf "\n[client] Stopping client and collecting final report...\n"
kill -15 "$CLIENT_PID" 2>/dev/null || true
sleep 3

# Emergency iptables cleanup at exit (best-effort, no strict vars).
_fi_cleanup_iptables() {
    if [ "${FAULT_INJECT_LEADER_CRASH:-false}" = "true" ]; then
        # Re-derive shard list identically to the inject block above.
        set +u
        local _raw="${FAULT_INJECT_SHARDS:-${FAULT_INJECT_SHARD:-1}}"
        local _list=""
        if [[ "${_raw}" =~ ^[1-9][0-9]*$ ]]; then
            for ((_s=1; _s<=_raw; _s++)); do
                _list="${_list:+${_list},}${_s}"
            done
        else
            _list="${_raw}"
        fi
        IFS=',' read -ra _arr <<< "${_list}"
        for _s in "${_arr[@]}"; do
            _s=$(printf '%s' "${_s}" | xargs)
            [ -z "${_s}" ] && continue
            local _n=$(( (_s - 1) % NODE_PER_SHARD ))
            local _h="$(peer_host "$_s" "$_n" 2>/dev/null || true)"
            local _p="$(peer_port "$_s" "$_n" 2>/dev/null || true)"
            [ -z "${_h}" ] || [ -z "${_p}" ] && continue
            timeout --foreground 10 ssh -n \
                -i "${KEY_FILE:-${ROOT_DIR}/TShard.pem}" \
                -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=3 \
                -o ServerAliveInterval=3 -o ServerAliveCountMax=1 \
                "${REMOTE_USER:-root}@${_h}" \
                "iptables -D INPUT -p tcp --dport ${_p} -j DROP 2>/dev/null || true; \
                 iptables -D OUTPUT -p tcp --sport ${_p} -j DROP 2>/dev/null || true" 2>/dev/null &
        done
        sleep 2
        set -u
    fi

    if [ "${FAULT_INJECT_SHARD_RECOVERY:-false}" = "true" ]; then
        set +u
        local _sr_raw_c="${FAULT_INJECT_SHARDS:-1}"
        local _sr_csv_c=""
        if [[ "${_sr_raw_c}" =~ ^[1-9][0-9]*$ ]]; then
            for ((_sc=1; _sc<=_sr_raw_c; _sc++)); do
                _sr_csv_c="${_sr_csv_c:+${_sr_csv_c},}${_sc}"
            done
        else
            _sr_csv_c="${_sr_raw_c}"
        fi
        IFS=',' read -ra _sr_shards_c <<< "${_sr_csv_c}"
        for _s_c in "${_sr_shards_c[@]}"; do
            _s_c=$(printf '%s' "${_s_c}" | xargs)
            [ -z "${_s_c}" ] && continue
            for ((_n_c=0; _n_c<NODE_PER_SHARD; _n_c++)); do
                local _p=$(peer_port "$_s_c" "$_n_c" 2>/dev/null || echo "")
                local _h=$(peer_host "$_s_c" "$_n_c" 2>/dev/null || echo "")
                [ -z "$_h" ] || [ -z "$_p" ] && continue
                timeout --foreground 10 ssh -n \
                    -i "${KEY_FILE:-${ROOT_DIR}/TShard.pem}" \
                    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=3 \
                    -o ServerAliveInterval=3 -o ServerAliveCountMax=1 \
                    "${REMOTE_USER:-root}@${_h}" \
                    "iptables -D INPUT -p tcp --dport ${_p} -j DROP 2>/dev/null || true; \
                     iptables -D OUTPUT -p tcp --sport ${_p} -j DROP 2>/dev/null || true" 2>/dev/null &
            done
        done
        sleep 2
        set -u
    fi
}
trap '_fi_cleanup_iptables' EXIT INT TERM


_clear_tc_during_logs

# ---- log fetch (parallel) ----
echo "[logs] Fetching E2E-Latency, BLOCK_COMMITTED, EC/Raft stats and recovery lines from all logical replicas (parallel)..."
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
                "test -f '${remote_log}' && (grep -E 'E2E-Latency|BLOCK_COMMITTED|EC-Stats|Raft-Stats|Shard-Recovery|GetChunk|discover_max_height|reconstruct_block' '${remote_log}' || true)" \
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

# ---- RefC log fetch ----
# Deliberately NOT merged into any Shard*_merged directory, and no
# RefC_merged is ever created: append_csv.py reads only Shard{1..shards}_merged,
# so R's blocks cannot inflate the data shards' Block_TPS. These files exist for
# verification only -- whether R actually ordered Begin/Vote items, and what the
# R-side begin->prepare->vote timeline looks like.
if [ "${REF_NODE_COUNT}" -gt 0 ]; then
    echo "[logs] Fetching RefC lines (Ref-DBG / RefCommittee / BLOCK_COMMITTED) from ${REF_NODE_COUNT} R nodes..."
    for ((n=0; n<REF_NODE_COUNT; n++)); do
        host="$(ref_peer_host "$n")"
        mkdir -p "${LOCAL_WORK_DIR}/runtime/${REF_GROUP}_node${n}"
        remote_log="${WORK_DIR}/runtime/${REF_GROUP}_node${n}/server.log"
        local_ref_log="${LOCAL_WORK_DIR}/runtime/${REF_GROUP}_node${n}/server_ref.log"
        local_ref_raw="${LOCAL_WORK_DIR}/runtime/${REF_GROUP}_node${n}/server_raw.log"
        (
            ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" \
                "test -f '${remote_log}' && cat '${remote_log}' || true" \
                > "${local_ref_raw}" 2>/dev/null || true
            ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" "${REMOTE_USER}@${host}" \
                "test -f '${remote_log}' && (grep -E 'Ref-DBG|RefCommittee|BLOCK_COMMITTED|E2E-Latency' '${remote_log}' || true)" \
                > "${local_ref_log}" 2>/dev/null || true
        ) &
    done
    wait
    # Counts are the first thing to look at when AHL produces no cross-shard
    # latency: ref_dbg > 0 means R ordered items; ref_blocks > 0 means R
    # committed them. Both zero => the coordination path never engaged.
    ref_dbg=$(cat "${LOCAL_WORK_DIR}/runtime/${REF_GROUP}_node"*/server_ref.log 2>/dev/null | grep -c 'Ref-DBG' || true)
    ref_blocks=$(cat "${LOCAL_WORK_DIR}/runtime/${REF_GROUP}_node"*/server_ref.log 2>/dev/null | grep -c "BLOCK_COMMITTED shard=${REF_GROUP}" || true)
    echo "[logs] RefC: Ref-DBG lines=${ref_dbg} RefC BLOCK_COMMITTED lines=${ref_blocks}"
    [ "${ref_blocks}" -eq 0 ] && echo "[logs][WARN] RefC committed no blocks -- check the R startup flags (-ref_conf/-all_conf) and the ${REF_GROUP} leader election"
fi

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
echo "[fault-debug] fault_debug.log (SSH + client lifecycle diagnostics):"
if [ -f "${LOCAL_WORK_DIR}/runtime/fault_debug.log" ]; then
    cat "${LOCAL_WORK_DIR}/runtime/fault_debug.log"
else
    echo "(no fault_debug.log — fault injection did not run)"
fi
echo "--------------------------------------------------------"
echo "[client-debug] groups observed by client:"
grep -E "Added group|WARMUP DONE|MEASURE t=" "${LOCAL_WORK_DIR}/runtime/client_test.log" | head -n 60 || true
echo "--------------------------------------------------------"
tail -n 40 "${LOCAL_WORK_DIR}/runtime/client_test.log" || true
echo "========================================================"
echo "[done] cluster_experiement.sh completed for model=${MODEL_NAME:-default}"
