#!/usr/bin/env bash
# ==============================================================================
# stage_artifacts.sh — put build outputs where the experiment scripts expect them
#
# The runners (sync_nodes.sh, run_latency_tps.sh, run_varying_batchsize.sh,
# cluster_experiment_auto.sh -> cluster_experiement.sh) all assume the binaries
# live next to the scripts, and that runtime shared libraries are in libs/:
#
#   scripts/transaction_server
#   scripts/transaction_client
#   scripts/bin/braft_cli
#   scripts/libs/liberasurecode.so*     (needed by every binary)
#   scripts/libs/*.so*                  (all ldd dependencies, so nodes do not
#                                        have to compile brpc/erasurecode)
#
# `cmake --build` writes them to build/{benchmark,tools}/ instead, so this
# script copies them across. It is idempotent and safe to re-run; missing
# sources are reported once and skipped.
#
# Usage:
#   bash scripts/stage_artifacts.sh          # copy from ../build
#   BUILD_DIR=/path/to/build bash scripts/stage_artifacts.sh
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-${REPO_ROOT}/build}"
EC_PREFIX="${EC_PREFIX:-${HOME}/.local/liberasurecode-install}"

missing=0

copy_bin() {
    local src=$1 dst=$2
    if [ ! -f "${src}" ]; then
        echo "[stage][warn] missing build output: ${src}" >&2
        missing=$((missing + 1))
        return 0
    fi
    cp -f "${src}" "${dst}"
    chmod +x "${dst}"
    echo "[stage] ${src} -> ${dst}"
}

mkdir -p "${SCRIPT_DIR}/bin" "${SCRIPT_DIR}/libs"

copy_bin "${BUILD_DIR}/benchmark/transaction_server" "${SCRIPT_DIR}/transaction_server"
copy_bin "${BUILD_DIR}/benchmark/transaction_client" "${SCRIPT_DIR}/transaction_client"
copy_bin "${BUILD_DIR}/tools/braft_cli" "${SCRIPT_DIR}/bin/braft_cli"

# AHL reference committee binary: optional (only built by the ahlref target).
if [ -f "${BUILD_DIR}/benchmark/transaction_server_ahlref" ]; then
    copy_bin "${BUILD_DIR}/benchmark/transaction_server_ahlref" "${SCRIPT_DIR}/transaction_server_ahlref"
fi

# liberasurecode is linked dynamically and setup.sh installs it outside the
# default loader path, so ship the runtime .so next to the binaries. The runners
# already put ${LOCAL_WORK_DIR}/libs and ${WORK_DIR}/libs on LD_LIBRARY_PATH.
if [ -d "${EC_PREFIX}/lib" ]; then
    find "${EC_PREFIX}/lib" -maxdepth 1 -name 'liberasurecode.so*' -exec cp -af {} "${SCRIPT_DIR}/libs/" \;
    if compgen -G "${SCRIPT_DIR}/libs/liberasurecode.so*" >/dev/null; then
        echo "[stage] liberasurecode runtime libs -> ${SCRIPT_DIR}/libs/"
    else
        echo "[stage][warn] no liberasurecode.so* found under ${EC_PREFIX}/lib" >&2
    fi
else
    echo "[stage][warn] ${EC_PREFIX}/lib not found; run: bash setup.sh deps" >&2
fi

# ---- Runtime shared libraries (ldd) ---------------------------------------
# The experiment nodes receive the binaries plus a self-contained libs/ dir.
# Without this, a node needs the full apt/liberasurecode/brpc stack installed.
# System libraries (libc/libm/libstdc++/...) are intentionally NOT shipped:
# a controller-built glibc may not match the node's and would break the ABI.
collect_ldd() {
    local bin=$1
    [ -x "${bin}" ] || return 0
    command -v ldd >/dev/null 2>&1 || return 0
    ldd "${bin}" 2>/dev/null \
        | sed -n 's/.*=> \(\/.*\) (0x.*/\1/p; s/^[[:space:]]*\(\/[^ ]*\.so[^ ]*\) (0x.*/\1/p' \
        | while read -r lib; do
        [ -n "${lib}" ] || continue
        [ -f "${lib}" ] || continue
        case "$(basename "${lib}")" in
            libc.so*|libm.so*|libmvec.so*|libpthread.so*|libdl.so*|librt.so*|libstdc++.so*|libgcc_s.so*|ld-linux*|libresolv.so*|libnss_*|libutil.so*|libcrypt.so*)
                continue ;;
        esac
        cp -af "${lib}" "${SCRIPT_DIR}/libs/" && echo "[stage] runtime lib $(basename "${lib}")"
    done
}

collect_ldd "${SCRIPT_DIR}/transaction_server"
collect_ldd "${SCRIPT_DIR}/transaction_client"
collect_ldd "${SCRIPT_DIR}/transaction_server_ahlref"

# liberasurecode loads its backend plugins with dlopen(), so ldd cannot see
# them; ship the backend directory explicitly when it exists.
if [ -d "${EC_PREFIX}/lib/liberasurecode" ]; then
    cp -a "${EC_PREFIX}/lib/liberasurecode" "${SCRIPT_DIR}/libs/" 2>/dev/null || true
    echo "[stage] liberasurecode backends -> ${SCRIPT_DIR}/libs/liberasurecode"
fi

if [ "${missing}" -gt 0 ]; then
    echo "[stage][warn] ${missing} build output(s) missing; run: bash setup.sh build" >&2
    exit 1
fi

echo "[stage] done. Binaries are in ${SCRIPT_DIR}/ and ${SCRIPT_DIR}/bin/"
