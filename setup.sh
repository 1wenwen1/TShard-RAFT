#!/bin/bash
# ==============================================================================
# TShard-RAFT — One-shot dependency installer for Ubuntu 22.04 / 24.04
#
# Usage:
#   bash setup.sh          # Install all deps and build
#   bash setup.sh deps     # Install deps only
#   bash setup.sh build    # Build TShard-RAFT only (deps already present)
# ==============================================================================
set -euo pipefail

STAGE="${1:-all}"
NPROC="${NPROC:-$(nproc)}"
DEPS_DIR="${HOME}/.local"

install_deps() {
    echo "=== [1/4] Installing system packages ==="
    # A stale/partial index is the most common CI failure: refresh visibly and
    # retry instead of letting -qq swallow source errors.
    sudo apt-get clean
    sudo apt-get -o Acquire::Retries=3 update
    sudo apt-get install -y \
        build-essential \
        cmake \
        git \
        autoconf \
        automake \
        libtool \
        libssl-dev \
        libprotobuf-dev \
        protobuf-compiler \
        libgflags-dev \
        libunwind-dev \
        libgoogle-glog-dev \
        libleveldb-dev \
        libabsl-dev \
        rsync \
        python3 \
        python3-pip

    echo "=== [2/4] Building liberasurecode from source (~2 min) ==="
    EC_SRC="${DEPS_DIR}/liberasurecode"
    if [ ! -d "${EC_SRC}" ]; then
        git clone --depth 1 https://github.com/openstack/liberasurecode.git "${EC_SRC}"
    fi
    cd "${EC_SRC}"
    if [ ! -f configure ]; then
        ./autogen.sh
    fi
    ./configure --prefix="${DEPS_DIR}/liberasurecode-install"
    make -j"${NPROC}"
    make install
    # liberasurecode installs headers under include/liberasurecode/,
    # but source code expects include/erasurecode/erasurecode.h
    ln -sfn liberasurecode "${DEPS_DIR}/liberasurecode-install/include/erasurecode"
    # The binaries link liberasurecode dynamically, and ${DEPS_DIR} is not on the
    # default loader path. Register it once so transaction_server/client start
    # without any LD_LIBRARY_PATH gymnastics.
    sudo sh -c "echo '${DEPS_DIR}/liberasurecode-install/lib' > /etc/ld.so.conf.d/liberasurecode.conf"
    sudo ldconfig
    echo "liberasurecode installed to ${DEPS_DIR}/liberasurecode-install (registered with ldconfig)"

    echo "=== [3/4] Building brpc from source (~15 min) ==="
    BRPC_SRC="${DEPS_DIR}/brpc"
    if [ ! -d "${BRPC_SRC}" ]; then
        git clone --depth 1 https://github.com/apache/brpc.git "${BRPC_SRC}"
    fi
    cd "${BRPC_SRC}"
    cmake -B build -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j"${NPROC}"
    sudo cmake --install build
    echo "brpc installed to /usr/local"

    echo "=== [4/4] Done ==="
    echo "TShard-RAFT dependencies are ready."
    echo ""
    echo "Now build TShard-RAFT:"
    echo "  cd $(dirname "${BASH_SOURCE[0]}")"
    echo "  cmake -B build -DCMAKE_BUILD_TYPE=Release"
    echo "  cmake --build build -j\$(nproc)"
}

build_tshard() {
    echo "=== Building TShard-RAFT ==="
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    cd "${SCRIPT_DIR}"
    cmake -B build -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j"${NPROC}"
    echo ""
    echo "Build done. Binaries:"
    echo "  build/tools/braft_cli"
    echo "  build/benchmark/transaction_server"
    echo "  build/benchmark/transaction_client"
    echo ""
    # The experiment scripts expect the binaries (and the liberasurecode runtime
    # libs) next to them, not under build/. Stage a copy so `bash sync_nodes.sh`
    # and `bash run_latency_tps.sh` work straight after a build.
    bash "${SCRIPT_DIR}/scripts/stage_artifacts.sh"
    echo ""
    if [ -x "${SCRIPT_DIR}/scripts/verify_artifact.sh" ]; then
        echo "=== Verifying staged artifacts ==="
        bash "${SCRIPT_DIR}/scripts/verify_artifact.sh" || \
            echo "[warn] verify_artifact.sh reported problems; see messages above" >&2
    fi
    echo ""
    echo "Run local test:  bash run_local.sh 3 3 30"
}

case "${STAGE}" in
    all)
        install_deps
        build_tshard
        ;;
    deps|install)
        install_deps
        ;;
    build)
        build_tshard
        ;;
    *)
        echo "Usage: bash setup.sh [all|deps|build]"
        echo "  all   — install deps + build TShard-RAFT (default)"
        echo "  deps  — install system deps + liberasurecode + brpc"
        echo "  build — build TShard-RAFT only (deps already present)"
        exit 1
        ;;
esac
