#!/bin/bash
# ==============================================================================
# init_tdx.sh — one-time provisioning for a TDX guest (Alibaba Cloud Linux 3)
#
# Run this ON THE TDX GUEST before build_on_tdx.sh. It installs only the
# system packages; the braft/transaction source, the CMakeLists and the
# liberasurecode artifacts are pushed by package_and_build_on_tdx.sh.
#
# The historical Achilles checkout + direct cmake invocation were removed:
# they used the vcpkg-style example/transaction/CMakeLists.txt and contradicted
# the two-stage CMakeLists_tdx*.txt flow (see AGENT_DECISIONS_AND_BUILD_
# ANALYSIS.md section 3.5).
# ==============================================================================
set -e

echo "============================================"
echo " TEEShard TDX guest provisioning (Alibaba Cloud Linux 3)"
echo "============================================"

dnf update -y
dnf install -y epel-release
dnf install -y \
    gcc gcc-c++ make cmake git wget curl \
    python3 python3-pip python3-devel \
    openssl-devel protobuf-devel protobuf-compiler \
    gflags-devel boost-devel boost-system boost-thread \
    libcurl-devel leveldb-devel \
    libunwind-devel gperftools-devel \
    snappy-devel zlib-devel bzip2-devel lz4-devel \
    automake autoconf libtool patch \
    tmux unzip rsync

pip3 install matplotlib pandas pathlib || true

echo "============================================"
echo " TDX guest provisioned."
echo " Next (from the controller):"
echo "   bash scripts/deployment_tdx/package_and_build_on_tdx.sh <TDX_IP>"
echo "============================================"
