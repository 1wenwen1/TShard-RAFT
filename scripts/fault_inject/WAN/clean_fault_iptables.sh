#!/bin/bash
# ============================================================================
# clean_fault_iptables.sh — remove stale fault-injection iptables DROP rules
#
# WHY THIS EXISTS
#   cluster_experiement.sh's fault-inject block adds, on every port of the
#   targeted shards:
#       -A INPUT  -p tcp --dport <port> -j DROP
#       -A OUTPUT -p tcp --sport <port> -j DROP
#   and removes them again in its RESTORE phase. If a run is interrupted — disk
#   full during the log fetch, Ctrl-C, a hung SSH — RESTORE may not complete.
#   The leftovers then block the NEXT run, because
#   wait_for_controller_connectivity() (cluster_experiement.sh:349) tries to
#   TCP-connect those ports and loops until its timeout:
#       [wait] TCP connectivity missing: total=<target_shards x NODE_PER_SHARD>
#   The in-script cleanup that would remove them sits ~215 lines LATER and is
#   never reached.
#
#   Tell-tale symptom: the host pings and SSHes fine, but TCP to exactly the
#   target ports is dropped; "total" equals (targeted shards) x replicas.
#
# USAGE
#   FAULT_INJECT_SHARDS=1,2,3,4,5 bash clean_fault_iptables.sh
#   run_shard_recovery_25x40.sh / _1000.sh call it automatically before running.
#
#   Defaults mirror run_shard_recovery.sh, so a bare invocation cleans Shard1.
#   This script does NOT modify cluster_experiement.sh.
# ============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTROLLER_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-1}"
SHARD_NUM="${SHARD_NUM:-${FAULT_INJECT_TOTAL_SHARDS:-5}}"
NODE_PER_SHARD="${NODE_PER_SHARD:-${FAULT_INJECT_REPLICAS:-20}}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"
REMOTE_USER="${REMOTE_USER:-root}"
KEY_FILE="${KEY_FILE:-${CONTROLLER_DIR}/TShard.pem}"
SSH_OPTS=(-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null
          -o ConnectTimeout=5 -o ServerAliveInterval=3 -o ServerAliveCountMax=2)

# ---- host list: mirror cluster_experiement.sh's hard pin, which WINS over the
# ---- HOSTS array _lib.sh injects -> peer_host() takes its ELSE branch.
if [ -n "${HOSTS_CSV:-}" ]; then
    IFS=',' read -ra HOSTS <<< "${HOSTS_CSV}"
    echo "[clean] hosts from HOSTS_CSV (${#HOSTS[@]} machines)"
else
    _PIN="${CONTROLLER_DIR}/deployment_tdx/priv_ip.txt"
    [ -s "${CONTROLLER_DIR}/../deployment_tdx/priv_ip.txt" ] && \
        _PIN="${CONTROLLER_DIR}/../deployment_tdx/priv_ip.txt"
    [ -s "${_PIN}" ] || { echo "[error] host list not found (${_PIN}); set HOSTS_CSV=a,b,c"; exit 1; }
    mapfile -t HOSTS < <(sed 's/#.*//;s/[[:space:]]//g;/^$/d' "${_PIN}")
    echo "[clean] hosts from ${_PIN} (${#HOSTS[@]} machines)"
fi
NH=${#HOSTS[@]}
NODES=$(( SHARD_NUM * NODE_PER_SHARD ))

peer_host() {   # mirrors cluster_experiement.sh:101
    local s=$1 n=$2
    if [ "${NH}" -ge "${NODES}" ]; then
        echo "${HOSTS[$(( (s-1)*NODE_PER_SHARD + n ))]}"
    else
        echo "${HOSTS[$(( (n + (s-1)*NH/SHARD_NUM) % NH ))]}"
    fi
}
peer_port() { echo $(( BASE_PORT + ($1 - 1) * PORT_STRIDE + $2 )); }

# ---- expand the shard list like the fault-inject block: a single positive
# ---- integer N means shards 1..N; a comma list is taken literally.
_raw="${FAULT_INJECT_SHARDS}"
_csv=""
if [[ "${_raw}" =~ ^[1-9][0-9]*$ ]]; then
    for ((i=1; i<=_raw; i++)); do _csv="${_csv:+${_csv},}${i}"; done
else
    _csv="${_raw}"
fi
IFS=',' read -ra _shards <<< "${_csv}"

echo "[clean] target shard(s) [${_shards[*]}] x ${NODE_PER_SHARD} replicas = $(( ${#_shards[@]} * NODE_PER_SHARD )) port(s)"
echo "[clean] working... (one SSH per port, ~0.2s each)"

_tmpd=$(mktemp -d)
for _s in "${_shards[@]}"; do
    _s=$(printf '%s' "${_s}" | xargs)
    [ -z "${_s}" ] && continue
    for ((_n=0; _n<NODE_PER_SHARD; _n++)); do
        _h="$(peer_host "${_s}" "${_n}")"
        _p="$(peer_port "${_s}" "${_n}")"
        (
            _c=$(timeout --foreground 12 ssh -n -i "${KEY_FILE}" "${SSH_OPTS[@]}" \
                   "${REMOTE_USER}@${_h}" \
                   "c=0; \
                    iptables -D INPUT  -p tcp --dport ${_p} -j DROP 2>/dev/null && c=\$((c+1)); \
                    iptables -D OUTPUT -p tcp --sport ${_p} -j DROP 2>/dev/null && c=\$((c+1)); \
                    echo \$c" 2>/dev/null) || _c=ERR
            echo "${_c}" > "${_tmpd}/${_h}_${_p}"
        ) &
    done
done
wait

_cleared=0; _none=0; _err=0
for f in "${_tmpd}"/*; do
    [ -f "$f" ] || continue
    v="$(cat "$f")"
    case "${v}" in
        ERR)    _err=$((_err + 1)) ;;
        0)      _none=$((_none + 1)) ;;
        *)      _cleared=$((_cleared + 1)) ;;
    esac
done
rm -rf "${_tmpd}"

echo "[clean] ports where a rule was removed : ${_cleared}"
echo "[clean] ports with no stale rule       : ${_none}"
echo "[clean] SSH failures                    : ${_err}"

if [ "${_err}" -gt 0 ]; then
    echo "[clean][!] ${_err} host(s) unreachable -- re-run to retry them"
fi
if [ "${_cleared}" -eq 0 ] && [ "${_err}" -eq 0 ]; then
    echo "[clean] nothing to clean: these ports had no leftover DROP rule."
    echo "        If wait_for_controller_connectivity still fails, the block is NOT"
    echo "        from a stale fault-inject rule -- check for other iptables rules"
    echo "        (e.g. a firewall) or whether the servers are actually up:"
    echo "          ssh -i ${KEY_FILE} ${REMOTE_USER}@<host> 'iptables -S | grep DROP'"
else
    # quick post-clean connectivity probe on a few of the cleaned ports
    echo "[clean] post-clean TCP probe (first 3 cleaned targets):"
    _probed=0
    for _s in "${_shards[@]}"; do
        _s=$(printf '%s' "${_s}" | xargs); [ -z "${_s}" ] && continue
        for ((_n=0; _n<NODE_PER_SHARD && _probed<3; _n++)); do
            _h="$(peer_host "${_s}" "${_n}")"; _p="$(peer_port "${_s}" "${_n}")"
            if timeout 0.5 bash -c ": </dev/tcp/${_h}/${_p}" 2>/dev/null; then
                echo "        ${_h}:${_p} OK"
            else
                echo "        ${_h}:${_p} still refused/dropped (server may simply be down)"
            fi
            _probed=$((_probed + 1))
        done
        [ "${_probed}" -ge 3 ] && break
    done
fi
