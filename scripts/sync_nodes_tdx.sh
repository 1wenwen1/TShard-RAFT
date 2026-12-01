#!/usr/bin/env bash
# sync_nodes_tdx.sh - scp version: distribute binaries + libs + tc to TDX instances
# Zero dnf, zero network dependencies
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Binaries come from the TDX staging dir when it exists (set by
# deployment_tdx/package_and_build_on_tdx.sh), otherwise from this checkout.
if [ -z "${BIN_DIR:-}" ]; then
    if [ -d "${HOME}/controller_dist_core/tdx_binaries" ]; then
        BIN_DIR="${HOME}/controller_dist_core/tdx_binaries"
    else
        BIN_DIR="${ROOT_DIR}"
    fi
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
IP_FILE="${IP_FILE:-${ROOT_DIR}/deployment/priv_ip.txt}"

SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 -o ConnectionAttempts=1 -o ServerAliveInterval=5 -o ServerAliveCountMax=2"
SSH_CHECK_TIMEOUT_SEC="${SSH_CHECK_TIMEOUT_SEC:-12}"
SKIPPED_IPS=()
LIBS_SYSTEM_DIR="/usr/local/lib64"
LIBS_BACKEND_DIR="/usr/local/lib64/liberasurecode"
TC_INSTALL_PATH="/usr/local/sbin"
KILL_EXISTING="${KILL_EXISTING:-true}"

declare -A RUNTIME_SOS=(
    ["libprotobuf.so.15"]="libprotobuf.so"
    ["libleveldb.so.1"]="libleveldb.so"
    ["libgflags.so.2.2"]="libgflags.so"
    ["libglog.so.0"]="libglog.so"
    ["libsnappy.so.1"]="libsnappy.so"
)

if [ ! -f "${IP_FILE}" ] || [ ! -s "${IP_FILE}" ]; then
    echo "[error] IP file not found: ${IP_FILE}"
    exit 1
fi
if [ ! -f "${KEY_FILE}" ]; then
    echo "[error] SSH key not found: ${KEY_FILE}"
    exit 1
fi
if [ ! -d "${BIN_DIR}" ]; then
    echo "[error] binary directory not found: ${BIN_DIR}"
    exit 1
fi

BINS=()
for f in "${BIN_DIR}"/transaction_server* "${BIN_DIR}"/transaction_client*; do
    [ -f "${f}" ] && BINS+=("${f}")
done
if [ "${#BINS[@]}" -eq 0 ]; then
    echo "[error] no binaries found in ${BIN_DIR}"
    exit 1
fi

echo "[sync] bin dir:    ${BIN_DIR}"
echo "[sync] IP file:    ${IP_FILE}"
echo "[sync] remote dir: ${REMOTE_DIR}"
echo "[sync] binaries:"
for b in "${BINS[@]}"; do printf '  %s\n' "$(basename "${b}")"; done
if [ -d "${BIN_DIR}/libs" ]; then
    echo "[sync] libs:       ${BIN_DIR}/libs  ->  ${LIBS_SYSTEM_DIR}"
    if [ -f "${BIN_DIR}/libs/tc" ]; then
        echo "[sync] tc:         ${BIN_DIR}/libs/tc  ->  ${TC_INSTALL_PATH}"
    fi
fi

mapfile -t ips < <(sed 's/#.*//;s/[[:space:]]*$//;s/^[[:space:]]*//;/^$/d' "${IP_FILE}")

for ip in "${ips[@]}"; do
    target="${SSH_USER}@${ip}"
    echo "=== ${target} ==="

    # Quick connectivity check with hard timeout — skip immediately on failure
    if ! timeout "${SSH_CHECK_TIMEOUT_SEC}" ssh -i "${KEY_FILE}" ${SSH_OPTS} "${target}" "echo ok" >/dev/null 2>&1; then
        echo "  [SKIP] unreachable: ${ip}"
        SKIPPED_IPS+=("${ip}")
        continue
    fi

    do_ssh() { timeout "${SSH_CHECK_TIMEOUT_SEC}" ssh -i "${KEY_FILE}" ${SSH_OPTS} "${target}" "$@"; }
    do_scp() { timeout "${SSH_CHECK_TIMEOUT_SEC}" scp -i "${KEY_FILE}" ${SSH_OPTS} "$@"; }

    do_ssh "mkdir -p '${REMOTE_DIR}'"

    if [ "${KILL_EXISTING}" = "true" ]; then
        do_ssh "pkill -15 -f 'transaction_server|transaction_client' 2>/dev/null; sleep 1; pkill -9 -f 'transaction_server|transaction_client' 2>/dev/null; true"
    fi

    do_ssh "rm -f ${REMOTE_DIR}/transaction_server ${REMOTE_DIR}/transaction_client; true"
    do_scp "${BINS[@]}" "${target}:${REMOTE_DIR}/"

    if [ -d "${BIN_DIR}/libs" ]; then
        # Check if all libs + tc already installed
        libs_check="ok"
        for soname in "${!RUNTIME_SOS[@]}"; do
            libs_check="${libs_check} && [ -f ${LIBS_SYSTEM_DIR}/${soname} ]"
        done
        libs_check="${libs_check} && [ -f ${LIBS_SYSTEM_DIR}/liberasurecode.so ]"
        libs_check="${libs_check} && [ -f ${LIBS_BACKEND_DIR}/liberasurecode_rs_vand.so ]"
        if [ -f "${BIN_DIR}/libs/tc" ]; then
            libs_check="${libs_check} && [ -f ${TC_INSTALL_PATH}/tc ]"
        fi

        libs_missing=$(do_ssh "if ${libs_check}; then echo 0; else echo 1; fi" 2>/dev/null || echo 1)
        if [ "${libs_missing}" = "0" ]; then
            echo "  [libs+tc] already installed, skip"
        else
            echo "  [libs] scp to /tmp/libs/ ..."
            do_ssh "mkdir -p /tmp/libs/"
            do_scp -r "${BIN_DIR}/libs/"* "${target}:/tmp/libs/"
            echo "  [libs] installing to system paths..."

            install_cmds="mkdir -p '${LIBS_BACKEND_DIR}'"
            for soname in "${!RUNTIME_SOS[@]}"; do
                linkname="${RUNTIME_SOS[$soname]}"
                install_cmds="${install_cmds} && install -m 755 /tmp/libs/${soname} ${LIBS_SYSTEM_DIR}/ && ln -sf ${soname} ${LIBS_SYSTEM_DIR}/${linkname}"
            done
            install_cmds="${install_cmds} && \
                install -m 755 /tmp/libs/liberasurecode.so.1.7.1 ${LIBS_SYSTEM_DIR}/ && \
                ln -sf liberasurecode.so.1.7.1 ${LIBS_SYSTEM_DIR}/liberasurecode.so.1 && \
                ln -sf liberasurecode.so.1.7.1 ${LIBS_SYSTEM_DIR}/liberasurecode.so && \
                install -m 755 /tmp/libs/liberasurecode/liberasurecode_rs_vand.so.1.0.1 ${LIBS_BACKEND_DIR}/ && \
                ln -sf liberasurecode_rs_vand.so.1.0.1 ${LIBS_BACKEND_DIR}/liberasurecode_rs_vand.so.1 && \
                ln -sf liberasurecode_rs_vand.so.1.0.1 ${LIBS_BACKEND_DIR}/liberasurecode_rs_vand.so && \
                install -m 755 /tmp/libs/liberasurecode/libnullcode.so.1.0.1 ${LIBS_BACKEND_DIR}/ && \
                ln -sf libnullcode.so.1.0.1 ${LIBS_BACKEND_DIR}/libnullcode.so.1 && \
                ln -sf libnullcode.so.1.0.1 ${LIBS_BACKEND_DIR}/libnullcode.so && \
                install -m 755 /tmp/libs/liberasurecode/libXorcode.so.1.0.1 ${LIBS_BACKEND_DIR}/ && \
                ln -sf libXorcode.so.1.0.1 ${LIBS_BACKEND_DIR}/libXorcode.so.1 && \
                ln -sf libXorcode.so.1.0.1 ${LIBS_BACKEND_DIR}/libXorcode.so && \
                echo '${LIBS_SYSTEM_DIR}' > /etc/ld.so.conf.d/liberasurecode.conf && \
                echo '${LIBS_BACKEND_DIR}' >> /etc/ld.so.conf.d/liberasurecode.conf && ldconfig"

            if [ -f "${BIN_DIR}/libs/tc" ]; then
                # tc is the WAN netem shaper (LAN runs don't need it). Tolerate a
                # missing /tmp/libs/tc so a failed copy never aborts the sync.
                install_cmds="${install_cmds} && mkdir -p '${TC_INSTALL_PATH}' && { [ -f /tmp/libs/tc ] && install -m 755 /tmp/libs/tc ${TC_INSTALL_PATH}/tc || echo '[warn] tc missing, skipped'; }"
            fi

            do_ssh "${install_cmds}"
            do_ssh "rm -rf /tmp/libs"
            echo "  [libs] installed: runtime .so + EC backends + tc"
        fi
    fi

    echo "  [OK] ${ip}"
done

SUCCEEDED=$(( ${#ips[@]} - ${#SKIPPED_IPS[@]} ))
echo "[sync] completed ${#BINS[@]} files to ${SUCCEEDED} of ${#ips[@]} host(s)"

if [ "${#SKIPPED_IPS[@]}" -gt 0 ]; then
    echo "=============================================="
    echo "=== [SKIPPED NODES] ${#SKIPPED_IPS[@]} unreachable host(s) ==="
    for ip in "${SKIPPED_IPS[@]}"; do
        echo "  ${ip}"
    done
    echo "=============================================="
fi
