#!/bin/bash
# build_on_tdx.sh — run on TDX build instance
# Expects: /root/braft (source), /root/brpc (source), /root/liberasurecode (source),
#          /root/CMakeLists_tdx_libbraft.txt, /root/CMakeLists_tdx.txt
set -euo pipefail

J="${1:-$(nproc)}"
BR="${BR:-/root/braft}"
OUT="${OUT:-${BR}/build_tdx_output}"

echo "============================================"
echo " TEEShard TDX Full Build (libbraft + transaction)"
echo " Jobs: ${J}  |  Source: ${BR}"
echo "============================================"

# ---- 0. System deps ----
echo "[0/4] Checking deps (skip if already installed)..."
MISSING=""
for lib in protobuf-compiler protobuf-devel gflags-devel glog-devel \
           leveldb-devel snappy-devel openssl-devel zlib-devel \
           cmake gcc-c++ make; do
    rpm -q "${lib}" &>/dev/null || MISSING="${MISSING} ${lib}"
done
[ -n "${MISSING}" ] && dnf install -y${MISSING} || echo "  [dnf] nothing missing"

# brpc — must be built WITHOUT glog (the brpc/braft native default).
# WITHOUT glog, butil/logging.cc defines FLAGS_v itself (the ONLY definition).
# We then must NOT link glog anywhere downstream (no vlog_is_on.cc), so FLAGS_v
# stays single-defined and the "flag 'v' defined more than once" fatal disappears.
# A WITH-glog brpc references google::InitGoogleLogging; detect & rebuild if so.
BRPC_A=""
[ -f /usr/local/lib64/libbrpc.a ] && BRPC_A=/usr/local/lib64/libbrpc.a
[ -z "${BRPC_A}" ] && [ -f /usr/local/lib/libbrpc.a ] && BRPC_A=/usr/local/lib/libbrpc.a
BRPC_WITH_GLOG="no"
if [ -n "${BRPC_A}" ] && nm "${BRPC_A}" 2>/dev/null | grep -q "InitGoogleLogging"; then
    BRPC_WITH_GLOG="yes"
fi
if [ -n "${BRPC_A}" ] && [ "${BRPC_WITH_GLOG}" = "no" ]; then
    echo "  [brpc] already installed WITHOUT glog (correct), skip"
else
    [ ! -d /root/brpc/src ] && { echo "[FATAL] brpc source missing"; exit 1; }
    if [ -n "${BRPC_A}" ]; then
        echo "  [brpc] installed brpc has glog (FLAGS_v conflict) — rebuilding WITHOUT glog..."
    else
        echo "  [brpc] building from /root/brpc (WITHOUT glog)..."
    fi
    cd /root/brpc
    rm -rf build
    cmake -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr/local -DWITH_GLOG=OFF -DBRPC_WITH_GLOG=OFF
    cmake --build build -j"${J}"
    cmake --install build
    # Force downstream libbraft + transaction relink against the new brpc.
    rm -rf "${BR}/build_tdx_libbraft" "${BR}/build_tdx_tx"
fi

# liberasurecode — pre-built libs from Controller tdx_binaries bak/; just symlink
ERAS_FULL="$(ls /usr/lib64/liberasurecode.so.* 2>/dev/null | head -1 || true)"
if [ -n "${ERAS_FULL}" ] && [ ! -f /usr/lib64/liberasurecode.so ]; then
    ln -sf "$(basename "${ERAS_FULL}")" /usr/lib64/liberasurecode.so
    ln -sf "$(basename "${ERAS_FULL}")" /usr/lib64/liberasurecode.so.1
    ldconfig
    echo "  [eras] pre-built libs installed ($(basename "${ERAS_FULL}"))"
elif [ -f /usr/lib64/liberasurecode.so ]; then
    echo "  [eras] already installed, skip"
else
    echo "  [FATAL] liberasurecode.so* not found in /usr/lib64"
    exit 1
fi
# liberasurecode backend plugins (libnullcode, libXorcode, rs_vand) land in
# /usr/lib64/liberasurecode/ as *.so.1.0.1.  liberasurecode.so NEEDS the
# two-level soname (e.g. libnullcode.so.1), but only the three-level file
# exists.  Create .so.1 → .so.1.0.1 and .so → .so.1.0.1 symlinks directly
# in /usr/lib64/ so ld finds them at link time.
for so_full in /usr/lib64/liberasurecode/*.so.*; do
    [ ! -f "$so_full" ] && continue
    base=$(basename "$so_full")                     # e.g. libnullcode.so.1.0.1
    soname="${base%.*}"                             # e.g. libnullcode.so.1
    linkname="${soname%.*}"                         # e.g. libnullcode.so
    [ ! -e "/usr/lib64/$soname" ]   && ln -sf "$so_full" "/usr/lib64/$soname"
    [ ! -e "/usr/lib64/$linkname" ] && ln -sf "$so_full" "/usr/lib64/$linkname"
done
ldconfig
echo "  [eras-backend] backend plugin symlinks created"
# erasurecode headers: code does #include <erasurecode/erasurecode.h>.
# The pre-built .so backup has NO headers, so do NOT symlink /usr/include/erasurecode
# to the .so backend dir. Real headers are scp'd to /usr/include/erasurecode/ by
# package_and_build_on_tdx.sh from Controller's /root/liberasurecode/include.
if [ ! -f /usr/include/erasurecode/erasurecode.h ]; then
    echo "  [FATAL] /usr/include/erasurecode/erasurecode.h missing"
    echo "          package_and_build_on_tdx.sh must scp headers from /root/liberasurecode/include"
    exit 1
fi
# stale wrong symlink from older runs (pointed at the .so dir) — remove it
[ -L /usr/include/erasurecode ] && rm -f /usr/include/erasurecode
[ -L /usr/include/liberasurecode ] && rm -f /usr/include/liberasurecode
echo "  [OK] deps ready"

# ---- 1. libbraft.a ----
LIBBRAFT="${BR}/build_tdx_libbraft/libbraft.a"
echo "[1/4] libbraft.a..."
# Always rebuild: CMakeLists_tdx_libbraft.txt may have changed (glog removal, flags).
# A cached libbraft.a that still links glog would re-introduce the FLAGS_v conflict.
rm -rf "${BR}/build_tdx_libbraft"
mkdir -p "${BR}/build_tdx_libbraft"
cp /root/CMakeLists_tdx_libbraft.txt "${BR}/build_tdx_libbraft/CMakeLists.txt"
ln -sf "${BR}/src" "${BR}/build_tdx_libbraft/src"

cd "${BR}/build_tdx_libbraft"
cmake -S . -B . -DCMAKE_BUILD_TYPE=Release
cmake --build . -j"${J}" --target braft-static

[ -f "${LIBBRAFT}" ] || { echo "[FATAL] libbraft.a not produced"; exit 1; }
echo "  [OK] libbraft.a: $(stat -c%s "${LIBBRAFT}") bytes"

# ---- 2. transaction binaries ----
echo "[2/4] Transaction binaries..."
# Always rebuild: CMakeLists may have changed (-include flags, lib paths etc.)
# The cmake cache reuses old build rules, so force a fresh configure.
rm -rf "${BR}/build_tdx_tx"
mkdir -p "${BR}/build_tdx_tx"
cp /root/CMakeLists_tdx.txt "${BR}/build_tdx_tx/CMakeLists.txt"
ln -sf "${BR}/example/transaction/transaction.proto" "${BR}/build_tdx_tx/"
ln -sf "${BR}/example/transaction/client.cpp" "${BR}/build_tdx_tx/"
ln -sf "${BR}/example/transaction/ref_committee.h" "${BR}/build_tdx_tx/"
ln -sf "${BR}/example/transaction/ref_committee.cpp" "${BR}/build_tdx_tx/"
# server.cpp is a real COPY (not symlink) so the glog patch below does not write
# through to the source tree at example/transaction/server.cpp.
cp -f "${BR}/example/transaction/server.cpp" "${BR}/build_tdx_tx/server.cpp"
cp -f "${BR}/example/transaction/server_ahlref.cpp" "${BR}/build_tdx_tx/server_ahlref.cpp"

# Append proto include dir after the /root/braft/src line.
sed -i "/include_directories(\/root\/braft\/src)/a include_directories(${BR}/build_tdx_libbraft)" \
    "${BR}/build_tdx_tx/CMakeLists.txt"
sed -i "s|/root/braft/build/output/lib/libbraft.a|${LIBBRAFT}|" \
    "${BR}/build_tdx_tx/CMakeLists.txt"

cd "${BR}/build_tdx_tx"
cmake -S . -B . -DCMAKE_BUILD_TYPE=Release

# WITHOUT-glog patch: server.cpp calls glog APIs that don't exist without glog.
# Remove google::InitGoogleLogging + FLAGS_logtostderr (brpc inits its own logging).
# Keep google::ParseCommandLineFlags — that is gflags, not glog.
for srv in server.cpp server_ahlref.cpp; do
    if grep -qE "InitGoogleLogging|FLAGS_logtostderr" "${BR}/build_tdx_tx/${srv}"; then
        echo "  [patch] without-glog: strip InitGoogleLogging + FLAGS_logtostderr from ${srv}..."
        sed -i '/google::InitGoogleLogging(argv\[0\]);/d; /FLAGS_logtostderr = true;/d' \
            "${BR}/build_tdx_tx/${srv}"
    fi
done

cmake --build . -j"${J}" --target transaction_server transaction_client transaction_server_ahlref

for bin in transaction_server transaction_client transaction_server_ahlref; do
    [ -f "${BR}/build_tdx_tx/${bin}" ] || { echo "[FATAL] ${bin} missing"; exit 1; }
    echo "  [OK] ${bin}: $(stat -c%s "${BR}/build_tdx_tx/${bin}") bytes"
done

# ---- 3. Verify symbols ----
echo "[3/4] Verifying batch-TPS symbols..."
strings "${BR}/build_tdx_tx/transaction_server" \
    | grep -E "saturate_blocks_for_tps|__PAD__|saturate_block_pad_payload_bytes" \
    || { echo "[FATAL] batch-TPS symbols MISSING"; exit 1; }
echo "  [OK] batch-TPS symbols present"

# ---- 4. Stage output ----
echo "[4/4] Staging output to ${OUT}..."
rm -rf "${OUT}"
mkdir -p "${OUT}/libs/liberasurecode"

for bin in transaction_server transaction_client transaction_server_ahlref; do
    cp "${BR}/build_tdx_tx/${bin}" "${OUT}/libs/"
    chmod +x "${OUT}/libs/${bin}"
done

# Ship every non-system shared library the binaries need. glibc itself is
# intentionally NOT copied: the nodes run the same image and a mismatched libc
# would break the ABI. ldd is used instead of a hardcoded list so the bundle
# follows the actual toolchain (OpenSSL 1.1 on Alibaba Cloud Linux 3, 3.x on
# Ubuntu).
for bin in transaction_server transaction_client transaction_server_ahlref; do
    ldd "${OUT}/libs/${bin}" 2>/dev/null \
        | awk '$2 == "=>" {print $3}' \
        | while read -r lib; do
        [ -n "${lib}" ] || continue
        case "$(basename "${lib}")" in
            libc.so*|libm.so*|libmvec.so*|libpthread.so*|libdl.so*|librt.so*|libstdc++.so*|libgcc_s.so*|ld-linux*|libresolv.so*|libnss_*|libutil.so*|libcrypt.so*)
                continue ;;
        esac
        cp -af "${lib}" "${OUT}/libs/"
    done
done

# liberasurecode backends are dlopen()ed and invisible to ldd.
if [ -d /usr/lib64/liberasurecode ]; then
    cp -r /usr/lib64/liberasurecode "${OUT}/libs/" 2>/dev/null || true
fi

[ -f /usr/local/sbin/tc ] && cp /usr/local/sbin/tc "${OUT}/libs/"

echo "============================================"
echo " Build complete! Output: ${OUT}"
echo "============================================"
ls -lh "${OUT}/libs/"
