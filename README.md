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

Please cite this work using `CITATION.cff`.

## Architecture

TEEShard adds the following components to braft's consensus core:

| Component | File | Description |
|-----------|------|-------------|
| **Block Producer** | `src/braft/block_producer.{h,cpp}` | Batches transactions into blocks for consensus |
| **Transaction Coordinator** | `src/braft/transaction_coordinator.{h,cpp}` | Two-phase commit (2PC) across shards |
| **EC Manager** | `src/braft/ec_manager.{h,cpp}` | Erasure coding for efficient replication |
| **AHL** | `benchmark/server_ahl.cpp` | Reference-committee cross-shard protocol |
| **Gearbox** | `benchmark/server.cpp` (GEARBOX_ENABLED) | Quorum ratio variant |

The system is compared against the following baselines:

- **Vanilla braft** (crash-fault tolerant consensus only)
- **Gearbox** (quorum ratio tweak)
- **AHL** (reference-committee cross-shard protocol)

## Getting Started

### Prerequisites

- **OS:** Linux (Ubuntu 22.04 recommended)
- **Compiler:** GCC >= 8 or Clang >= 7 (C++17 required)
- **Dependencies:**
  ```bash
  sudo apt-get install -y build-essential cmake libssl-dev libprotobuf-dev \
    protobuf-compiler libgflags-dev libgoogle-glog-dev libleveldb-dev
  ```

### Installing brpc

```bash
git clone https://github.com/apache/brpc.git /tmp/brpc
cd /tmp/brpc
cmake -B build && cmake --build build -j$(nproc)
sudo cmake --install build
```

### Building TShard-RAFT

```bash
git clone https://github.com/X1angL1/TShard-RAFT.git
cd TShard-RAFT
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

### Running a Local Experiment

```bash
# Quick smoke test (3 shards x 3 nodes, 30 seconds)
bash run_local.sh 3 3 30
```

Binaries are in `build/benchmark/`:
- `transaction_server` — TEEShard server
- `transaction_server_gearbox` — Gearbox comparison
- `transaction_server_ahl` — AHL reference-committee protocol
- `transaction_client` — Benchmark workload generator
- `braft_cli` — RAFT administration CLI

### Running Distributed Experiments

See `scripts/README.md` for the multi-machine experiment pipeline and
`scripts/cluster_secrets.env.example` for configuration.

## Repository Structure

```
TShard-RAFT/
├── src/braft/          Modified braft consensus core
├── benchmark/          Transaction benchmark (server, client, protos)
├── scripts/            Experiment orchestration and analysis
│   ├── cluster_experiment_auto.sh   Main experiment runner
│   ├── cluster_experiment.env       Experiment parameters
│   ├── analysis/                    Plotting and data analysis
│   └── deployment/                  Cloud deployment scripts
├── tools/              braft_cli administration tool
├── test/               Unit tests (GoogleTest)
├── docs/               Original braft documentation (Chinese)
├── run_local.sh        Single-machine local experiment runner
├── CMakeLists.txt      Top-level build
└── CLAUDE.md           AI-assisted development guide
```

## Documentation

- [Original braft overview (Chinese)](docs/cn/overview.md)
- [Benchmark guide](docs/cn/benchmark.md)
- [Build a braft-based service](docs/cn/server.md)

## License

This project is licensed under the Apache License 2.0 — see [LICENSE](LICENSE) for details.

The original braft code is Copyright (c) 2017 Baidu, Inc.

## Acknowledgments

- [braft](https://github.com/baidu/braft) by Baidu — industrial-grade C++ RAFT library
- [brpc](https://github.com/apache/brpc) by Apache — high-performance RPC framework
- [liberasurecode](https://github.com/openstack/liberasurecode) — erasure coding library
