#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REMOTE_DIR="${REMOTE_DIR:-/root/braft/example/transaction}"
SSH_USER="${SSH_USER:-root}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"
SYNC_LIBS="${SYNC_LIBS:-true}"
KILL_EXISTING="${KILL_EXISTING:-false}"

choose_ip_file() {
    if [ -n "${IP_FILE:-}" ]; then
        echo "${IP_FILE}"
        return
    fi
    for candidate in \
        "${ROOT_DIR}/deployment/priv_ip.txt" \
        "${ROOT_DIR}/deployment/ip.txt" \
        "${ROOT_DIR}/ip.txt"; do
        if [ -s "${candidate}" ]; then
            echo "${candidate}"
            return
        fi
    done
}

dedupe_hosts() {
    declare -A seen=()
    while IFS= read -r raw; do
        raw="${raw%%#*}"
        raw="${raw//$'\r'/}"
        raw="$(printf '%s' "${raw}" | xargs)"
        [ -z "${raw}" ] && continue
        if [ -z "${seen[${raw}]:-}" ]; then
            seen["${raw}"]=1
            printf '%s\n' "${raw}"
        fi
    done
}

load_hosts() {
    if [ -n "${HOSTS_CSV:-}" ]; then
        printf '%s\n' "${HOSTS_CSV}" | tr ',' '\n' | dedupe_hosts
        return
    fi

    local file
    file="$(choose_ip_file || true)"
    if [ -z "${file}" ] || [ ! -s "${file}" ]; then
        echo "[error] set HOSTS_CSV or provide deployment/priv_ip.txt, deployment/ip.txt, or ip.txt" >&2
        exit 1
    fi
    echo "[sync] using host file: ${file}" >&2
    dedupe_hosts < "${file}"
}

models_include() {
    [[ ",${RUN_MODELS:-}," == *",$1,"* ]]
}

default_binaries() {
    local bins=("transaction_server" "transaction_client")
    local optional=()

    if [ -n "${RUN_MODELS:-}" ]; then
        models_include "ahl" && optional+=("transaction_server_ahl")
        models_include "gearbox" && optional+=("transaction_server_gearbox")
        if models_include "kronos" || models_include "kronos_cpp"; then
            optional+=("transaction_server_kronos_cpp")
        fi
    else
        optional=("transaction_server_ahl" "transaction_server_gearbox" "transaction_server_kronos_cpp")
    fi

    for bin in "${optional[@]}"; do
        [ -x "${ROOT_DIR}/${bin}" ] && bins+=("${bin}")
    done
    printf '%s\n' "${bins[@]}"
}

load_binaries() {
    if [ -n "${SYNC_BINARIES:-}" ]; then
        printf '%s\n' "${SYNC_BINARIES}" | tr ', ' '\n' | dedupe_hosts
    else
        default_binaries
    fi
}

if [ ! -f "${KEY_FILE}" ]; then
    echo "[error] SSH key not found: ${KEY_FILE}" >&2
    exit 1
fi

mapfile -t hosts < <(load_hosts)
if [ "${#hosts[@]}" -eq 0 ]; then
    echo "[error] no worker hosts found" >&2
    exit 1
fi

mapfile -t bin_names < <(load_binaries)
binaries=()
for bin in "${bin_names[@]}"; do
    path="${ROOT_DIR}/${bin}"
    if [ ! -x "${path}" ]; then
        echo "[error] required executable missing or not executable: ${path}" >&2
        exit 1
    fi
    if [ "${bin}" = "transaction_server_kronos_cpp" ] && [ "${SKIP_KRONOS_FLAG_CHECK:-false}" != "true" ]; then
        if ! grep -a -q "kronos_epoch_start_unix_ms" "${path}"; then
            echo "[error] ${path} is stale: missing kronos_epoch_start_unix_ms" >&2
            exit 1
        fi
        if ! grep -a -q "kronos_allow_pipelined_epochs" "${path}"; then
            echo "[error] ${path} is stale: missing kronos_allow_pipelined_epochs" >&2
            exit 1
        fi
    fi
    binaries+=("${path}")
done

SSH_RSH="ssh -i ${KEY_FILE} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8"
echo "[sync] remote dir: ${REMOTE_DIR}"
echo "[sync] binaries: ${bin_names[*]}"

for ip in "${hosts[@]}"; do
    target="${SSH_USER}@${ip}"
    echo "=== ${target} ==="
    ssh -n -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 \
        "${target}" "mkdir -p '${REMOTE_DIR}'"

    if [ "${KILL_EXISTING}" = "true" ]; then
        ssh -n -i "${KEY_FILE}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 \
            "${target}" "pkill -15 -f 'transaction_server|transaction_client' 2>/dev/null || true"
    fi

    rsync -az --chmod=F755 -e "${SSH_RSH}" "${binaries[@]}" "${target}:${REMOTE_DIR}/"

    if [ "${SYNC_LIBS}" = "true" ] && [ -d "${ROOT_DIR}/libs" ]; then
        rsync -az --delete -e "${SSH_RSH}" "${ROOT_DIR}/libs/" "${target}:${REMOTE_DIR}/libs/"
    fi
done

echo "[sync] completed ${#hosts[@]} host(s)"
