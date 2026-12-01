# TShard-RAFT: TEE-based BFT Sharding with Modified braft Consensus Core

[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**TShard-RAFT** is a research implementation of the TEEShard protocol — a
TEE-based Byzantine Fault-Tolerant (BFT) sharding protocol built on a modified
[braft](https://github.com/baidu/braft) consensus core (industrial-grade C++ RAFT
library based on [brpc](https://github.com/apache/brpc)).

This repository is self-contained: clone it on a controller machine, build,
distribute to the worker nodes, and run the paper's experiment matrix. It also
ships the TDX (TEE) build chain for the trusted-execution deployments.

## Paper

> **TEEShard: Breaking the Safety–Scalability Tradeoff of BFT Sharding**
>
> *Preprint available upon request.*

Please cite this work using [`CITATION.cff`](CITATION.cff).

## Architecture

TEEShard adds the following components to braft's consensus core:

| Component | File | Description |
|-----------|------|-------------|
| **Block Producer** | `src/braft/block_producer.{h,cpp}` | Batches transactions into blocks; runs the synchronous EC barrier before a block enters the Raft log; optional saturation mode for Block_TPS |
| **Transaction Coordinator** | `src/braft/transaction_coordinator.{h,cpp}` | Two-phase commit (2PC) across shards, with a cached brpc channel per target leader |
| **EC Manager** | `src/braft/ec_manager.{h,cpp}` | Erasure coding: chunk distribution with `(term, ec_seq)` generation tags, plus shard reconstruction from remote chunks |
| **Deferred node start** | `src/braft/node.{h,cpp}` | `init()` builds the node without joining Raft; `start()` joins after recovery |
| **Gearbox quorum** | `src/braft/ballot.{h,cpp}`, `ballot_box.cpp` | Log-commit quorum `q = floor(m*ratio)+1` via `-gearbox_quorum_ratio`; elections keep the majority |
| **AHL reference committee** | `benchmark/server_ahlref.cpp`, `benchmark/ref_committee.{h,cpp}` | Dedicated BFT group `RefC` that orders the cross-shard 2PC logic; binary `transaction_server_ahlref` |

The system is compared against the following baselines:

- **Vanilla TEEShard** — 5×20 classic / 25×40 at 1000 nodes
- **Gearbox** — same `transaction_server` with `-gearbox_quorum_ratio=0.8` (2×50 classic)
- **AHL** — same binary with AHL's shard sizing (2×50 classic, EC off)
- **AHL-RefC** — real reference committee, `transaction_server_ahlref`

## Quick Start (One Command)

On a fresh Ubuntu 22.04 / 24.04 machine with `sudo` and network access:

```bash
git clone https://github.com/1wenwen1/TShard-RAFT.git
cd TShard-RAFT
bash setup.sh          # system deps + liberasurecode + brpc + build + stage (~20 min)
bash run_local.sh 3 3 30   # 3 shards x 3 nodes, 30 s
```

`setup.sh` installs everything, builds the binaries, copies them (plus their
shared libraries) into `scripts/`, and runs `scripts/verify_artifact.sh`.

## Manual Setup

### 1. System dependencies

```bash
sudo apt-get update -qq
sudo apt-get install -y \
    build-essential cmake git autoconf automake libtool \
    libssl-dev libprotobuf-dev protobuf-compiler \
    libgflags-dev libgoogle-glog-dev libleveldb-dev libabsl-dev \
    rsync python3 python3-pip
```

### 2. liberasurecode (from source, ~2 min)

```bash
git clone --depth 1 https://github.com/openstack/liberasurecode.git /tmp/liberasurecode
cd /tmp/liberasurecode && ./autogen.sh
./configure --prefix=$HOME/.local/liberasurecode-install
make -j$(nproc) && make install
ln -sfn liberasurecode $HOME/.local/liberasurecode-install/include/erasurecode
sudo sh -c "echo '$HOME/.local/liberasurecode-install/lib' > /etc/ld.so.conf.d/liberasurecode.conf"
sudo ldconfig
```

### 3. brpc (from source, ~15 min)

```bash
git clone --depth 1 https://github.com/apache/brpc.git /tmp/brpc
cd /tmp/brpc
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
sudo cmake --install build && sudo ldconfig
```

### 4. Build

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
bash scripts/stage_artifacts.sh   # binaries + all ldd .so -> scripts/ and scripts/libs/
bash scripts/verify_artifact.sh
```

| Binary | Build path | Staged to |
|--------|------------|-----------|
| `transaction_server` | `build/benchmark/transaction_server` | `scripts/transaction_server` |
| `transaction_server_ahlref` | `build/benchmark/transaction_server_ahlref` | `scripts/transaction_server_ahlref` |
| `transaction_client` | `build/benchmark/transaction_client` | `scripts/transaction_client` |
| `braft_cli` | `build/tools/braft_cli` | `scripts/bin/braft_cli` |

## Running Experiments

### Local smoke test

```bash
bash run_local.sh 3 3 30
```

Expected tail of `client.log`:

```
[MEASURE t=30s] in_flight=187 tps_1s=997 avg_tps=998 latency_avg=11400us p50=11020us p99=21050us
```

### Distributed runs

```bash
cd scripts
cp cluster_secrets.env.example cluster_secrets.env   # fill HOSTS_CSV / KEY_FILE
bash sync_nodes.sh
bash cluster_experiment_auto.sh cluster_experiment.env
python3 analysis/plot_tps_latency.py --csv runtime_stats/experiment_results.csv
```

Worker nodes only need `rsync`/`python3`: the binaries are shipped together with
their shared libraries in `scripts/libs/`, and the runners put that directory on
`LD_LIBRARY_PATH`. `bash scripts/deployment/init.sh runtime` provisions a node
accordingly.

### Experiment matrix

| Experiment | Entry point |
|---|---|
| Main latency/TPS matrix | `scripts/cluster_experiment_auto.sh scripts/cluster_experiment.env` |
| TPS–latency sweep | `scripts/run_latency_tps.sh` |
| Batch-size sweep | `scripts/run_varying_batchsize.sh` |
| Scalability (LAN/WAN) | `scripts/scalability/{LAN,WAN}/run_{tps_latency,batchsize,payload,varying_nodes}_{sgx,nonsgx}.sh` |
| Cross-shard ratio | `scripts/cross_shard/run_cross_shard.sh` |
| EC / SGX overhead | `scripts/overhead/WAN/run_{ec,ec_shardsize,sgx,sgx_shardsize}.sh` |
| EC shard recovery | `scripts/fault_inject/WAN/run_shard_recovery.sh` |
| Single model | `scripts/standalone/run_{default,gearbox,ahl}.sh` |

`_sgx` runners group TEEShard + AHL (TEE models); `_nonsgx` runners run Gearbox.

Model selection:

```bash
# TEEShard + Gearbox (quorum) + AHL (shard sizing)
MODEL_LIST=default,gearbox,ahl bash scripts/cluster_experiment_auto.sh

# AHL with the reference committee (adds transaction_server_ahlref + RefC group)
MODEL_LIST=ahl_ref AHL_REF_NODE_COUNT=20 \
    bash scripts/cluster_experiment_auto.sh scripts/cluster_experiment.env
```

## TDX (TEE) Build

The TDX chain builds the same sources on an Alibaba Cloud Linux 3 guest, with
brpc compiled **without glog** (the installed brpc must not define glog flags).

```bash
# 1. prepare the guest (dnf packages)
ssh root@<TDX_IP> bash scripts/deployment_tdx/init_tdx.sh

# 2. controller: package sources + liberasurecode, build on the guest, recover
bash scripts/deployment_tdx/package_and_build_on_tdx.sh <TDX_IP>
#    -> scripts/tdx_binaries/libs/{transaction_server,transaction_server_ahlref,...}

# 3. distribute to the TDX nodes
BIN_DIR=scripts/tdx_binaries bash scripts/sync_nodes_tdx.sh
```

`package_and_build_on_tdx.sh` accepts `BRPC_SRC` (default `~/brpc`), `EC_PREFIX`
and `TDX_BIN_DIR` overrides. The guest layout is `/root/braft`; the CMakeLists
expose `-DBRAFT_SRC_DIR` / `-DBRAFT_LIB` if a different layout is required.

## Key Runtime Flags

| Flag | Description | Default |
|------|-------------|---------|
| `-enable_ec` | Enable erasure coding (chunks are distributed before the block is proposed) | `false` |
| `-EC_K` / `-EC_M` | Erasure coding data / parity shards | `2` / `1` |
| `-ec_distribute_timeout_ms` | EC barrier wait for K holder ACKs | `2000` |
| `-ec_bound_block_inflight` | Allow at most one block in flight while EC is on | `true` |
| `-recover_from_ec` | On startup, rebuild this shard from EC chunks before joining Raft | `false` |
| `-gearbox_quorum_ratio` | Gearbox log-commit quorum, `q = floor(m*ratio)+1`; 0 = majority | `0` |
| `-block_interval` | Block production interval (ms) | `5000` |
| `-max_items_per_block` | Max transactions/items per block | `2000` |
| `-saturate_blocks_for_tps` | Pad every block to a full batch and gate production on commit | `false` |
| `-saturate_block_max_inflight` | Max uncommitted saturated blocks | `2` |
| `-election_timeout_ms` | Raft leader election timeout (ms) | `1000` |
| `-two_pc_rpc_timeout_ms` | 2PC prepare/commit/abort RPC timeout (ms) | `2000` |
| `-ref_conf` | RefC raft configuration string (`ip:port:0,...`), empty disables RefC | `""` |
| `-ref_group` | Reference committee group id | `RefC` |
| `-is_ref_committee` | Run this node as a RefC member | `false` |
| `-ref_ack_timeout_ms` | How long R waits for the tx-committee's commit ack | `2000` |
| `-ref_debug` | Emit `[Ref-DBG]` per-transaction timing on R | `false` |

## Results

`scripts/append_csv.py` writes one row per run into
`runtime_stats/experiment_results.csv`. Columns include `Real_TPS`,
`Client_Avg_TPS`, `Block_TPS`, `P90_Latency_ms`, the cross-shard phase
breakdown (`Coord_RPC_ms` … `Com_Cons_ms`), `EC_Encode_ms`, `EC_Elapsed_ms`
and `Raft_Quorum_ms`. `append_csv_cross_ratio.py` additionally splits
`P90_Intra_ms` / `P90_Cross_ms`.

`Block_TPS` counts blocks by `BlockHeader.timestamp` (`BLOCK_COMMITTED ... ts=`),
which is unique per block; commit-slot `height` is only a fallback for older
binaries. Set `BLOCK_TPS_CEILING=1` in the runner environment to measure the
saturated capacity ceiling instead of the offered load.

## Repository Structure

```
TShard-RAFT/
├── src/braft/                  Modified braft consensus core
│   ├── block_producer.*        Batching, EC barrier, saturation
│   ├── transaction_coordinator.*  2PC across shards
│   ├── ec_manager.*            Erasure coding + shard reconstruction
│   ├── ballot.*, ballot_box.cpp    Gearbox quorum
│   └── node.*                  Deferred start / recovery wiring
├── benchmark/                  Transaction benchmark
│   ├── server.cpp              TEEShard server (also Gearbox/AHL sizing)
│   ├── server_ahlref.cpp       AHL reference committee server
│   ├── ref_committee.*         RefC transport
│   ├── client.cpp              Workload generator
│   └── transaction.proto       Benchmark protobuf (incl. Ref* messages)
├── scripts/
│   ├── cluster_experiment_auto.sh / cluster_experiement.sh / .env
│   ├── sync_nodes.sh, sync_nodes_tdx.sh, stage_artifacts.sh
│   ├── verify_artifact.sh      syntax + parser + binary/symbol checks
│   ├── append_csv*.py          measurement aggregation
│   ├── scalability/            LAN/WAN matrix runners
│   ├── cross_shard/            cross-shard ratio experiments
│   ├── overhead/               EC / TEE overhead experiments
│   ├── fault_inject/WAN/       shard crash + EC recovery
│   ├── deployment/             Aliyun ECS helpers, node init
│   ├── deployment_tdx/         TDX build chain
│   └── dev/                    canonical-source sync helper
├── tools/                      braft_cli administration tool
├── test/                       Unit tests (GoogleTest, optional)
├── docs/                       Papers
├── run_local.sh                Single-machine experiment
├── setup.sh                    One-shot dependency installer + build
└── CMakeLists.txt              Non-TEE build
```

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `liberasurecode.so.1: cannot open shared object file` | `bash setup.sh deps` (registers ldconfig) or use the staged `scripts/libs/` |
| `gflags/gflags.h: No such file` | `sudo apt-get install libgflags-dev` |
| `glog/logging.h: No such file` | `sudo apt-get install libgoogle-glog-dev` |
| `brpc/server.h: No such file` | Build brpc from source and `sudo cmake --install build` |
| Undefined `absl::*` symbols | Install `libabsl-dev`; CMake links it automatically when found |
| `flag 'v' defined more than once` | The brpc in use was built WITH glog; rebuild it `-DWITH_GLOG=OFF` (TDX flow does this) |
| No server log output | Check `scripts/transaction_server` exists; run without `nohup` to see errors |
| Client timeout / no TPS | Increase `-election_timeout_ms` or wait longer for leader election |

## Platform Support

- **Ubuntu 22.04 / 24.04**: full support (CI covers both)
- **Alibaba Cloud Linux 3 (TDX guest)**: TDX build chain
- **macOS / Windows**: not supported (Linux-specific APIs; the workspace only
  performs static checks)

## License

Apache License 2.0 — see [LICENSE](LICENSE).

The original braft code is Copyright (c) 2017 Baidu, Inc.

## Acknowledgments

- [braft](https://github.com/baidu/braft) by Baidu
- [brpc](https://github.com/apache/brpc) by Apache
- [liberasurecode](https://github.com/openstack/liberasurecode)
