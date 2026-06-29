#!/bin/bash
# ==============================================================================
# TShard-RAFT — One-shot dependency installer for Ubuntu 22.04 / 24.04
#
# Usage:
#   bash setup.sh          # Install all deps and build
#   bash setup.sh build    # Build only (deps already installed)
# ==============================================================================
set -euo pipefail

STAGE="${1:-all}"
NPROC="${NPROC:-$(nproc)}"

install_deps() {
    echo "=== [1/3] Installing system packages ==="
    sudo apt-get update -qq
    sudo apt-get install -y \
        build-essential \
        cmake \
        git \
        libssl-dev \
        libprotobuf-dev \
        protobuf-compiler \
        libgflags-dev \
        libgoogle-glog-dev \
        libleveldb-dev \
        python3 \
        python3-pip

    echo "=== [2/3] Building brpc from source (~15 min) ==="
    BRPC_SRC="${HOME}/.local/brpc"
    if [ ! -d "${BRPC_SRC}" ]; then
        git clone --depth 1 https://github.com/apache/brpc.git "${BRPC_SRC}"
    fi
    cd "${BRPC_SRC}"
    cmake -B build -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j"${NPROC}"
    sudo cmake --install build
    echo "brpc installed to /usr/local"

    echo "=== [3/3] Done ==="
    echo "TShard-RAFT dependencies are ready."
    echo ""
    echo "Now build TShard-RAFT:"
    echo "  cd /path/to/TShard-RAFT"
    echo "  cmake -B build -DCMAKE_BUILD_TYPE=Release"
    echo "  cmake --build build -j\$(nproc)"
}

build_tshard() {
    echo "=== Building TShard-RAFT ==="
    cd "$(dirname "${BASH_SOURCE[0]}")"
    cmake -B build -DCMAKE_BUILD_TYPE=Release
    cmake --build build -j"${NPROC}"
    echo ""
    echo "Build done. Binaries:"
    echo "  build/tools/braft_cli"
    echo "  build/benchmark/transaction_server"
    echo "  build/benchmark/transaction_server_gearbox"
    echo "  build/benchmark/transaction_server_ahl"
    echo "  build/benchmark/transaction_client"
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
        echo "  deps  — install system deps + brpc only"
        echo "  build — build TShard-RAFT only (deps already present)"
        exit 1
        ;;
esac
