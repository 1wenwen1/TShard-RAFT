#!/bin/bash
# ==============================================================================
# init.sh — one-time provisioning for a TShard-RAFT cluster node
#
# Usage (as root, on each machine):
#   bash init.sh              # install build deps, then TShard-RAFT deps
#   bash init.sh deps         # only the apt packages + setup.sh deps
#   bash init.sh runtime      # runtime-only: rsync + python3 (no compiler);
#                             # use this on nodes that receive the binaries and
#                             # their .so bundle from the controller
#   bash init.sh sgx          # additionally install the SGX stack (optional)
#
# The SGX/DCAP stack is OPTIONAL: TEEShard runs on both SGX and non-SGX/TDX
# hosts, and the benchmark binaries do not link against sgxsdk. It is only
# installed when the local packages are present next to this script, so the
# script never fails on a machine without them.
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
STAGE="${1:-all}"

log() { echo "[init] $*"; }

install_base() {
    log "installing base build dependencies"
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -qq
    apt-get install -y \
        build-essential cmake git autoconf automake libtool \
        libssl-dev libprotobuf-dev protobuf-compiler \
        libgflags-dev libgoogle-glog-dev libleveldb-dev \
        python3 python3-pip pkg-config wget curl rsync
}

install_tshard_deps() {
    log "installing liberasurecode + brpc (see setup.sh)"
    bash "${REPO_ROOT}/setup.sh" deps
}

# Nodes that receive scripts/libs/ from sync_nodes.sh need no compiler at all.
install_runtime() {
    log "installing runtime-only dependencies (rsync for sync_nodes.sh)"
    export DEBIAN_FRONTEND=noninteractive
    apt-get update -qq
    apt-get install -y rsync python3 ca-certificates
}

install_sgx_optional() {
    local sdk_bin="${SCRIPT_DIR}/sgx_linux_x64_sdk.bin"
    local psw_repo="${SCRIPT_DIR}/sgx_debian_local_repo.tar.gz"
    local sgxssl="${SCRIPT_DIR}/sgxssl.tar.gz"

    local found=0
    for asset in "${sdk_bin}" "${psw_repo}" "${sgxssl}"; do
        [ -f "${asset}" ] && found=$((found + 1))
    done

    if [ "${found}" -eq 0 ]; then
        log "SGX packages not bundled with this checkout; skipping SGX stack"
        log "  (place sgx_linux_x64_sdk*.bin, sgx_debian_local_repo.tar.gz and"
        log "   sgxssl.tar.gz next to this script to enable it)"
        return 0
    fi

    log "installing SGX SDK (${sdk_bin})"
    if [ -f "${sdk_bin}" ]; then
        echo -e "no\n/opt/intel" | bash "${sdk_bin}"
        echo 'source /opt/intel/sgxsdk/environment' >> "${HOME}/.bashrc"
    fi

    if [ -f "${psw_repo}" ]; then
        log "installing SGX PSW from local repo"
        tar -xzf "${psw_repo}"
        echo 'deb [trusted=yes arch=amd64] file:/root/sgx_debian_local_repo focal main' \
            > /etc/apt/sources.list.d/sgx-local.list
        apt-get -o Acquire::GzipIndexes=false -o APT::Sandbox::User=root update
        apt-get install -y libsgx-launch libsgx-urts libsgx-epid libsgx-quote-ex libsgx-dcap-ql
    fi

    if [ -f "${sgxssl}" ]; then
        log "installing sgxssl"
        mkdir -p /opt/intel/sgxssl/{lib64,include}
        tar -xzf "${sgxssl}" -C /tmp
        cp -prf /tmp/package/lib64/* /opt/intel/sgxssl/lib64/ 2>/dev/null || true
        cp -prf /tmp/package/include/* /opt/intel/sgxssl/include/ 2>/dev/null || true
    fi

    log "SGX stack installed"
}

case "${STAGE}" in
    all)
        install_base
        install_tshard_deps
        ;;
    deps)
        install_base
        install_tshard_deps
        ;;
    runtime)
        install_runtime
        ;;
    sgx)
        install_sgx_optional
        ;;
    *)
        echo "Usage: bash init.sh [all|deps|runtime|sgx]" >&2
        exit 1
        ;;
esac

log "done. Next: bash ${REPO_ROOT}/setup.sh build"
