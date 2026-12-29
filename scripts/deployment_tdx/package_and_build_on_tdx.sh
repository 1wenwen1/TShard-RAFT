#!/bin/bash
# ==============================================================================
# package_and_build_on_tdx.sh — run on the CONTROLLER
#
#  1. verify the artifact source carries the expected features
#  2. package src/ + benchmark/ into the /root/braft layout the TDX CMakeLists expect
#  3. ship liberasurecode .so/headers + the build scripts to the TDX guest
#  4. build two-stage on the guest (libbraft.a, then the transaction binaries)
#  5. recover binaries + runtime .so into scripts/tdx_binaries/ and stage scripts/
#
# Usage:
#   bash scripts/deployment_tdx/package_and_build_on_tdx.sh <TDX_IP>
#
# Environment overrides:
#   KEY_FILE      SSH key            (default: <repo>/TShard.pem or scripts/TShard.pem)
#   EC_PREFIX     liberasurecode     (default: ~/.local/liberasurecode-install)
#   BRPC_SRC      brpc source dir    (default: ~/brpc; optional if the guest has
#                                     a brpc built WITHOUT glog already)
#   TDX_BIN_DIR   recovered output   (default: <repo>/scripts/tdx_binaries)
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

TDX_IP="${1:-}"
SSH_USER="${SSH_USER:-root}"
KEY_FILE="${KEY_FILE:-${REPO_ROOT}/TShard.pem}"
if [ ! -f "${KEY_FILE}" ] && [ -f "${REPO_ROOT}/scripts/TShard.pem" ]; then
    KEY_FILE="${REPO_ROOT}/scripts/TShard.pem"
fi
EC_PREFIX="${EC_PREFIX:-${HOME}/.local/liberasurecode-install}"
BRPC_SRC="${BRPC_SRC:-${HOME}/brpc}"
TDX_BIN_DIR="${TDX_BIN_DIR:-${REPO_ROOT}/scripts/tdx_binaries}"
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10"

die() { echo "[FATAL] $*" >&2; exit 1; }

[ -z "${TDX_IP}" ] && die "usage: bash scripts/deployment_tdx/package_and_build_on_tdx.sh <TDX_IP>"
[ -f "${KEY_FILE}" ] || die "SSH key missing: ${KEY_FILE} (set KEY_FILE=/path/to/key.pem)"

# ---- 1. Verify source -------------------------------------------------------
echo "[1/6] Verifying source on the controller..."
grep -q "saturate_blocks_for_tps" "${REPO_ROOT}/src/braft/block_producer.cpp" \
    || die "src/braft/block_producer.cpp missing batch-TPS support"
grep -q "__PAD__" "${REPO_ROOT}/benchmark/server.cpp" \
    || die "benchmark/server.cpp missing __PAD__"
[ -f "${REPO_ROOT}/benchmark/client.cpp" ] || die "benchmark/client.cpp missing"
[ -f "${REPO_ROOT}/benchmark/transaction.proto" ] || die "benchmark/transaction.proto missing"
echo "  [OK] source present"

# ---- 2. Stage the /root/braft layout ---------------------------------------
echo "[2/6] Staging source tree..."
STAGE="$(mktemp -d)"
trap 'rm -rf "${STAGE}"' EXIT
mkdir -p "${STAGE}/braft/src" "${STAGE}/braft/example/transaction"
cp -r "${REPO_ROOT}/src/braft" "${STAGE}/braft/src/"
cp "${REPO_ROOT}/benchmark/server.cpp" \
   "${REPO_ROOT}/benchmark/client.cpp" \
   "${REPO_ROOT}/benchmark/transaction.proto" \
   "${REPO_ROOT}/benchmark/server_ahlref.cpp" \
   "${REPO_ROOT}/benchmark/ref_committee.h" \
   "${REPO_ROOT}/benchmark/ref_committee.cpp" \
   "${STAGE}/braft/example/transaction/"
tar czf /tmp/braft_tdx_build.tar.gz -C "${STAGE}" braft
echo "  [OK] $(du -h /tmp/braft_tdx_build.tar.gz | cut -f1)"

if [ -d "${BRPC_SRC}" ]; then
    [ "$(basename "${BRPC_SRC}")" = "brpc" ] \
        || die "BRPC_SRC must be a directory named 'brpc' (got ${BRPC_SRC})"
    tar czf /tmp/brpc_src.tar.gz -C "$(dirname "${BRPC_SRC}")" brpc
    echo "  [OK] brpc source packaged"
else
    rm -f /tmp/brpc_src.tar.gz
    echo "  [warn] no brpc source at ${BRPC_SRC};"
    echo "         the guest must already have brpc built WITHOUT glog"
fi

# ---- 3. Check liberasurecode assets ----------------------------------------
echo "[3/6] Checking liberasurecode..."
LE_LIB="${EC_PREFIX}/lib"
LE_INC="${EC_PREFIX}/include"
[ -f "${LE_INC}/erasurecode/erasurecode.h" ] \
    || die "liberasurecode headers missing at ${LE_INC}; run: bash setup.sh deps"
compgen -G "${LE_LIB}/liberasurecode.so*" >/dev/null \
    || die "liberasurecode .so missing at ${LE_LIB}; run: bash setup.sh deps"

# ---- 4. Copy to the guest ---------------------------------------------------
echo "[4/6] Sending to TDX ${TDX_IP}..."
ssh -i "${KEY_FILE}" ${SSH_OPTS} "${SSH_USER}@${TDX_IP}" \
    "mkdir -p /root /usr/lib64/liberasurecode /usr/include/erasurecode"

scp -i "${KEY_FILE}" ${SSH_OPTS} /tmp/braft_tdx_build.tar.gz "${SSH_USER}@${TDX_IP}:/root/"
if [ -f /tmp/brpc_src.tar.gz ]; then
    scp -i "${KEY_FILE}" ${SSH_OPTS} /tmp/brpc_src.tar.gz "${SSH_USER}@${TDX_IP}:/root/"
fi

scp -i "${KEY_FILE}" ${SSH_OPTS} "${LE_LIB}"/liberasurecode.so* "${SSH_USER}@${TDX_IP}:/usr/lib64/"
if [ -d "${LE_LIB}/liberasurecode" ]; then
    scp -r -i "${KEY_FILE}" ${SSH_OPTS} "${LE_LIB}/liberasurecode/"* \
        "${SSH_USER}@${TDX_IP}:/usr/lib64/liberasurecode/"
fi

ssh -i "${KEY_FILE}" ${SSH_OPTS} "${SSH_USER}@${TDX_IP}" \
    "if [ -L /usr/include/erasurecode ]; then rm -f /usr/include/erasurecode; fi; \
     if [ -L /usr/include/liberasurecode ]; then rm -f /usr/include/liberasurecode; fi; \
     mkdir -p /usr/include/erasurecode"
scp -r -i "${KEY_FILE}" ${SSH_OPTS} "${LE_INC}/erasurecode/"* \
    "${SSH_USER}@${TDX_IP}:/usr/include/erasurecode/"
if [ -f "${LE_INC}/config_liberasurecode.h" ]; then
    scp -i "${KEY_FILE}" ${SSH_OPTS} "${LE_INC}/config_liberasurecode.h" \
        "${SSH_USER}@${TDX_IP}:/usr/include/"
fi

scp -i "${KEY_FILE}" ${SSH_OPTS} \
    "${SCRIPT_DIR}/build_on_tdx.sh" \
    "${SCRIPT_DIR}/CMakeLists_tdx_libbraft.txt" \
    "${SCRIPT_DIR}/CMakeLists_tdx.txt" \
    "${SSH_USER}@${TDX_IP}:/root/"

# ---- 5. Build on the guest --------------------------------------------------
echo "[5/6] Building on TDX..."
ssh -i "${KEY_FILE}" ${SSH_OPTS} "${SSH_USER}@${TDX_IP}" '
    set -e
    echo "[prep] dnf..."
    dnf install -y cmake gcc-c++ make protobuf-compiler protobuf-devel \
        gflags-devel glog-devel leveldb-devel snappy-devel openssl-devel \
        zlib-devel automake autoconf libtool 2>&1 | tail -1
    cd /root
    tar xzf /root/braft_tdx_build.tar.gz --overwrite
    if [ -f /root/brpc_src.tar.gz ]; then
        tar xzf /root/brpc_src.tar.gz --overwrite
    fi
    chmod +x /root/build_on_tdx.sh
    bash /root/build_on_tdx.sh $(nproc)
'

# ---- 6. Recover -------------------------------------------------------------
echo "[6/6] Recovering binaries..."
mkdir -p "${TDX_BIN_DIR}/libs"
scp -r -i "${KEY_FILE}" ${SSH_OPTS} \
    "${SSH_USER}@${TDX_IP}:/root/braft/build_tdx_output/libs/"* \
    "${TDX_BIN_DIR}/libs/"

mkdir -p "${REPO_ROOT}/scripts/libs"
for bin in transaction_server transaction_client transaction_server_ahlref; do
    if [ -f "${TDX_BIN_DIR}/libs/${bin}" ]; then
        cp -f "${TDX_BIN_DIR}/libs/${bin}" "${REPO_ROOT}/scripts/"
        cp -f "${TDX_BIN_DIR}/libs/${bin}" "${TDX_BIN_DIR}/"
        chmod +x "${REPO_ROOT}/scripts/${bin}"
    else
        echo "  [WARN] ${bin} not recovered"
    fi
done
for so in "${TDX_BIN_DIR}/libs/"*.so*; do
    [ -f "${so}" ] && cp -f "${so}" "${REPO_ROOT}/scripts/libs/"
done
if [ -d "${TDX_BIN_DIR}/libs/liberasurecode" ]; then
    cp -rf "${TDX_BIN_DIR}/libs/liberasurecode" "${REPO_ROOT}/scripts/libs/"
fi

echo "============================================"
echo " Build + recovery complete: ${TDX_BIN_DIR}/libs"
echo "============================================"
echo ""
echo "=== Verification ==="
if command -v strings >/dev/null 2>&1 && [ -f "${REPO_ROOT}/scripts/transaction_server" ]; then
    strings "${REPO_ROOT}/scripts/transaction_server" \
        | grep -E "saturate_blocks_for_tps|__PAD__|saturate_block_pad_payload_bytes" \
        || echo "[WARN] batch-TPS symbols NOT found"
fi
