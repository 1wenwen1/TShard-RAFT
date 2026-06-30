# TShard-RAFT: TEE-based BFT Sharding with Modified braft Consensus Core

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**TShard-RAFT** is a research implementation of the TEEShard protocol — a
TEE-based Byzantine Fault-Tolerant (BFT) sharding protocol built on a modified
[braft](https://github.com/baidu/braft) consensus core (industrial-grade C++ RAFT
library based on [brpc](https://github.com/apache/brpc)).

This repository contains the complete source code, benchmarks, experiment
orchestration, and analysis tooling used in the TEEShard paper.

## Paper

> **TEEShard: Breaking the Safety–Scalability Tradeoff of BFT Sharding**
>
> *Preprint available upon request.*

Please cite this work using [`CITATION.cff`](CITATION.cff).

## Architecture

TEEShard adds the following components to braft's consensus core:

| Component | File | Description |
|-----------|------|-------------|
| **Block Producer** | `src/braft/block_producer.{h,cpp}` | Batches transactions into blocks for consensus |
| **Transaction Coordinator** | `src/braft/transaction_coordinator.{h,cpp}` | Two-phase commit (2PC) across shards |
| **EC Manager** | `src/braft/ec_manager.{h,cpp}` | Erasure coding for efficient BFT replication |
| **Gearbox** | Runtime flag `-gearbox_quorum_ratio` | Reduced quorum ratio variant (same binary as TEEShard) |
| **AHL** | Runtime flag `-ahl_enable` | Reference-committee cross-shard protocol (same binary as TEEShard) |

All protocol variants share the same `transaction_server` binary. Gearbox and AHL
are selected at runtime through command-line flags and shard/replica count
parameters — no separate build targets are needed.

The system is compared against the following baselines:

- **Vanilla braft** (crash-fault tolerant consensus only)
- **Gearbox** (quorum ratio tweak, same binary)
- **AHL** (reference-committee cross-shard protocol, same binary)

## Quick Start (One Command)

On a fresh Ubuntu 22.04 / 24.04 machine with `sudo`:

```bash
git clone https://github.com/X1angL1/TShard-RAFT.git
cd TShard-RAFT
bash setup.sh          # Install all deps + build (~20 min)
bash run_local.sh 3 3 30   # Run local experiment (3 shards × 3 nodes, 30 s)
```

That's it. `setup.sh` handles everything: system packages, liberasurecode, brpc,
and the TShard-RAFT build.

## Manual Setup (Step by Step)

If you prefer to understand each step or need to install on a different
distribution, follow the manual instructions below.

### 1. System Dependencies

```bash
sudo apt-get update -qq
sudo apt-get install -y \
    build-essential cmake git autoconf automake libtool \
    libssl-dev libprotobuf-dev protobuf-compiler \
    libgflags-dev libgoogle-glog-dev libleveldb-dev \
    python3 python3-pip
```

### 2. liberasurecode (from source, ~2 min)

Required for the Erasure Coding Manager (`src/braft/ec_manager.cpp`).

```bash
git clone --depth 1 https://github.com/openstack/liberasurecode.git /tmp/liberasurecode
cd /tmp/liberasurecode
./autogen.sh
./configure --prefix=$HOME/.local/liberasurecode-install
make -j$(nproc)
make install
# Fix header path: source expects erasurecode/erasurecode.h,
# but liberasurecode installs under liberasurecode/erasurecode.h
ln -sfn liberasurecode $HOME/.local/liberasurecode-install/include/erasurecode
```

Verify:
```bash
ls $HOME/.local/liberasurecode-install/lib/liberasurecode.so
ls $HOME/.local/liberasurecode-install/include/erasurecode/erasurecode.h
```

### 3. brpc (from source, ~15 min)

```bash
git clone --depth 1 https://github.com/apache/brpc.git /tmp/brpc
cd /tmp/brpc
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
sudo cmake --install build
sudo ldconfig
```

Verify:
```bash
ls /usr/local/lib/libbrpc.a
ls /usr/local/include/brpc/server.h
```

### 4. Build TShard-RAFT

```bash
cd TShard-RAFT
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

Build outputs:
| Binary | Path |
|--------|------|
| `transaction_server` | `build/benchmark/transaction_server` |
| `transaction_client` | `build/benchmark/transaction_client` |
| `braft_cli` | `build/tools/braft_cli` |

## Running a Local Experiment

### Quick Smoke Test

```bash
bash run_local.sh 3 3 30
```

This starts 3 shards × 3 nodes = 9 server processes plus a benchmark client
on `127.0.0.1`. Runtime: 30 seconds.

### Expected Output

```
=== TShard-RAFT Local Experiment ===
    Shards: 3, Nodes/Shard: 3, Duration: 30s
ALL_CONF=Shard1:127.0.0.1:8100:0,127.0.0.1:8101:0,127.0.0.1:8102:0;Shard2:...
Starting servers...
  Shard1_node0 :8100 pid=12345
  ...
Waiting for leader election (5s)...
Starting benchmark client...
Running 30s... (Client PID=12346)

=== Done ===
--- Server logs ---
  Shard1_node0:  5234 lines
  Shard1_node1:  4891 lines
  Shard1_node2: 20182 lines     ← leader (most log output)
  ...

--- Client output (last 20 lines) ---
FINAL REPORT: target=1000 actual=998.4 p50=11.4ms p99=21.0ms
```

### Inspecting Results

```bash
# Per-node log sizes (leader has 3-4× more lines)
wc -l /tmp/teeshard_runtime/Shard*_node*/server.log

# E2E cross-shard latency (paper's key metric)
grep "E2E-Latency" /tmp/teeshard_runtime/Shard1_node*/server.log | tail -5

# Client final report
tail -20 /tmp/teeshard_runtime/client.log

# Raft leader election
grep -i "elect\|leader\|vote" /tmp/teeshard_runtime/Shard1_node0/server.log | tail -5

# Block production stats
grep "max_items\|block_interval\|Server Stat" /tmp/teeshard_runtime/Shard1_node0/server.log | tail -5
```

### Key Runtime Flags

| Flag | Description | Default |
|------|-------------|---------|
| `-gearbox_quorum_ratio` | Quorum ratio for Gearbox mode (0.0 = TEEShard default) | `0.0` |
| `-enable_ec` | Enable erasure coding | `true` |
| `-ec_k` | Erasure coding data shards | `2` |
| `-ec_m` | Erasure coding parity shards | `1` |
| `-block_interval` | Block production interval (ms) | `10` |
| `-max_items_per_block` | Max transactions per block | `100` |
| `-election_timeout_ms` | Raft leader election timeout | `5000` |

## Running Distributed Experiments

Multi-machine experiments use the scripts in `scripts/`. See
[`scripts/README.md`](scripts/README.md) for the full pipeline.

Quick overview:
```bash
cd scripts
# 1. Configure secrets (never commit!)
cp cluster_experiment.env.example cluster_secrets.env
vim cluster_secrets.env   # Add your machine IPs, SSH user

# 2. Edit experiment parameters
vim cluster_experiment.env

# 3. Sync binaries to remote nodes
bash sync_nodes.sh

# 4. Run the experiment matrix
bash cluster_experiment_auto.sh cluster_experiment.env

# 5. Plot results
python3 analysis/plot_tps_latency.py
```

## Repository Structure

```
TShard-RAFT/
├── src/braft/              Modified braft consensus core (31 .cpp/.h files)
│   ├── block_producer.*    Transaction batching and block creation
│   ├── transaction_coordinator.*  2PC cross-shard coordination
│   ├── ec_manager.*        Erasure coding for BFT replication
│   ├── node.*              Raft node with TEEShard extensions
│   ├── ballot.*            Raft ballot and leader election
│   └── *.proto             Protobuf definitions (raft, local_storage, etc.)
├── benchmark/              Transaction benchmark
│   ├── server.cpp          TEEShard server (also serves Gearbox/AHL modes)
│   ├── client.cpp          Workload generator with cross-shard transactions
│   └── transaction.proto   Benchmark-specific protobuf
├── scripts/                Experiment orchestration and analysis
│   ├── cluster_experiment_auto.sh   Main experiment runner
│   ├── cluster_experiment.env       Experiment parameter matrix
│   ├── cluster_secrets.env.example  Secrets template (copy & fill in)
│   ├── sync_nodes.sh                Binary distribution to remote nodes
│   └── analysis/                    Plotting and data analysis scripts
├── tools/                  braft_cli administration tool
├── test/                   Unit tests (GoogleTest, optional)
├── docs/                   Original braft documentation (Chinese)
├── run_local.sh            Single-machine local experiment runner
├── setup.sh                One-shot dependency installer + build
├── CMakeLists.txt          Top-level CMake build
└── CLAUDE.md               AI-assisted development guide
```

## Troubleshooting

### Build Errors

| Symptom | Fix |
|---------|-----|
| `gflags/gflags.h: No such file` | `sudo apt-get install libgflags-dev` |
| `glog/logging.h: No such file` | `sudo apt-get install libgoogle-glog-dev` |
| `leveldb/db.h: No such file` | `sudo apt-get install libleveldb-dev` |
| `brpc/server.h: No such file` | Build brpc from source (see step 3) |
| `erasurecode/erasurecode.h: No such file` | Run the symlink fix in step 2 |
| `PROTOBUF_NAMESPACE_ID redefinition` | protobuf ≥ 3.21 defines these; remove custom defines |

### Runtime Errors

| Symptom | Fix |
|---------|-----|
| `nohup: failed to run command` | Build directory path is wrong: `BUILD_DIR` must be `build/benchmark` |
| No server log output | Check `build/benchmark/transaction_server` exists; run without `nohup` to see errors |
| Client timeout / no TPS | Increase `-election_timeout_ms` or wait longer for leader election |

## Dependencies

| Dependency | Version | Source |
|-----------|---------|--------|
| brpc | 1.x (HEAD) | Source build required |
| protobuf | ≥ 3.15 | `apt-get install libprotobuf-dev` |
| gflags | any | `apt-get install libgflags-dev` |
| glog | ≥ 0.6 | `apt-get install libgoogle-glog-dev` |
| LevelDB | any | `apt-get install libleveldb-dev` |
| OpenSSL | any | `apt-get install libssl-dev` |
| liberasurecode | 1.x (HEAD) | Source build required |

**Why source builds?** brpc and liberasurecode are fast-moving projects where
distro packages are often stale or missing. Building from source takes ~17 minutes
total and guarantees API compatibility.

## Platform Support

- **Ubuntu 22.04 LTS**: ✅ Full support (primary development platform)
- **Ubuntu 24.04 LTS**: ✅ Full support
- **Debian 12**: ✅ Should work (not regularly tested)
- **macOS**: ❌ Not supported (braft uses Linux-specific APIs)
- **Windows**: ❌ Not supported (requires Linux)

## License

This project is licensed under the Apache License 2.0 — see [LICENSE](LICENSE) for details.

The original braft code is Copyright (c) 2017 Baidu, Inc.

## Acknowledgments

- [braft](https://github.com/baidu/braft) by Baidu — industrial-grade C++ RAFT library
- [brpc](https://github.com/apache/brpc) by Apache — high-performance RPC framework
- [liberasurecode](https://github.com/openstack/liberasurecode) — erasure coding library
