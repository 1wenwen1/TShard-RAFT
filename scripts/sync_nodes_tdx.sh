#!/usr/bin/env bash
# ==============================================================================
# sync_nodes_tdx.sh — distribute TDX-built binaries + runtime .so to the guests
#
# Unlike the historical version, nothing is installed into system paths: the
# binaries receive their libraries through LD_LIBRARY_PATH=${REMOTE_DIR}/libs,
# which cluster_experiement.sh already sets for every server/client process.
# This keeps the guest image untouched and works for any glibc/OpenSSL version
# the TDX build happened to link against.
#
# Requires: scp/ssh only (no rsync, no dnf on the guest).
#
# Usage:
#   bash scripts/sync_nodes_tdx.sh
#   BIN_DIR=scripts/tdx_binaries IP_FILE=deployment_tdx/priv_ip.txt bash scripts/sync_nodes_tdx.sh
# ==============================================================================
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ -z "${BIN_DIR:-}" ]; then
    for cand in "${ROOT_DIR}/tdx_binaries" "${HOME}/controller_dist_core/tdx_binaries" "${ROOT_DIR}"; do
        if [ -d "${cand}" ]; then
            BIN_DIR="${cand}"
            break
        fi
    done
fi
REMOTE_DIR="${REMOTE_DIR:-/root/braft/example/transaction}"
SSH_USER="${SSH_USER:-root}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

if [ -z "${IP_FILE:-}" ]; then
    for candidate in \
        "${ROOT_DIR}/deployment_tdx/priv_ip.txt" \
        "${ROOT_DIR}/deployment/priv_ip.txt" \
        "${ROOT_DIR}/ip.txt"; do
        if [ -s "${candidate}" ]; then
            IP_FILE="${candidate}"
            break
        fi
    done
fi
IP_FILE="${IP_FILE:-${ROOT_DIR}/deployment_tdx/priv_ip.txt}"

SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 -o ConnectionAttempts=1 -o ServerAliveInterval=5 -o ServerAliveCountMax=2"
SSH_CHECK_TIMEOUT_SEC="${SSH_CHECK_TIMEOUT_SEC:-12}"
KILL_EXISTING="${KILL_EXISTING:-true}"
SKIPPED_IPS=()

if [ ! -f "${IP_FILE}" ] || [ ! -s "${IP_FILE}" ]; then
    echo "[error] IP file not found or empty: ${IP_FILE}" >&2
    exit 1
fi
if [ ! -f "${KEY_FILE}" ]; then
    echo "[error] SSH key not found: ${KEY_FILE}" >&2
    exit 1
fi
if [ ! -d "${BIN_DIR}" ]; then
    echo "[error] binary directory not found: ${BIN_DIR}" >&2
    exit 1
fi

BINS=()
for f in "${BIN_DIR}"/transaction_server* "${BIN_DIR}"/transaction_client*; do
    [ -f "${f}" ] && BINS+=("${f}")
done
if [ "${#BINS[@]}" -eq 0 ]; then
    echo "[error] no binaries found in ${BIN_DIR}" >&2
    exit 1
fi

echo "[sync] bin dir:    ${BIN_DIR}"
echo "[sync] IP file:    ${IP_FILE}"
echo "[sync] remote dir: ${REMOTE_DIR}"
echo "[sync] binaries:"
for b in "${BINS[@]}"; do printf '  %s\n' "$(basename "${b}")"; done
[ -d "${BIN_DIR}/libs" ] && echo "[sync] libs:       ${BIN_DIR}/libs -> ${REMOTE_DIR}/libs"

mapfile -t ips < <(sed 's/#.*//;s/[[:space:]]*$//;s/^[[:space:]]*//;/^$/d' "${IP_FILE}")

for ip in "${ips[@]}"; do
    target="${SSH_USER}@${ip}"
    echo "=== ${target} ==="

    if ! timeout "${SSH_CHECK_TIMEOUT_SEC}" ssh -i "${KEY_FILE}" ${SSH_OPTS} "${target}" "echo ok" >/dev/null 2>&1; then
        echo "  [SKIP] unreachable: ${ip}"
        SKIPPED_IPS+=("${ip}")
        continue
    fi

    do_ssh() { timeout "${SSH_CHECK_TIMEOUT_SEC}" ssh -i "${KEY_FILE}" ${SSH_OPTS} "${target}" "$@"; }
    do_scp() { timeout "${SSH_CHECK_TIMEOUT_SEC}" scp -i "${KEY_FILE}" ${SSH_OPTS} "$@"; }

    do_ssh "mkdir -p '${REMOTE_DIR}' '${REMOTE_DIR}/libs'"

    if [ "${KILL_EXISTING}" = "true" ]; then
        do_ssh "pkill -15 -f 'transaction_server|transaction_client' 2>/dev/null; sleep 1; pkill -9 -f 'transaction_server|transaction_client' 2>/dev/null; true"
    fi

    do_scp "${BINS[@]}" "${target}:${REMOTE_DIR}/"

    if [ -d "${BIN_DIR}/libs" ]; then
        do_scp -r "${BIN_DIR}/libs/"* "${target}:${REMOTE_DIR}/libs/"
        # tc (WAN netem shaper) must live in a directory on PATH.
        if [ -f "${BIN_DIR}/libs/tc" ]; then
            do_scp "${BIN_DIR}/libs/tc" "${target}:/tmp/tc"
            do_ssh "mkdir -p /usr/local/sbin && install -m 755 /tmp/tc /usr/local/sbin/tc && rm -f /tmp/tc"
        fi
    fi
    echo "  [ok] binaries + libs synced"
done

echo "[sync] completed ${#ips[@]} host(s), skipped ${#SKIPPED_IPS[@]}"
if [ "${#SKIPPED_IPS[@]}" -ne 0 ]; then
    printf '  [skip] %s\n' "${SKIPPED_IPS[@]}"
    exit 1
fi
