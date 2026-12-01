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
| **Block Producer** | `src/braft/block_producer.{h,cpp}` | Batches transactions into blocks; runs the synchronous EC barrier before a block enters the Raft log |
| **Transaction Coordinator** | `src/braft/transaction_coordinator.{h,cpp}` | Two-phase commit (2PC) across shards, with a cached brpc channel per target leader |
| **EC Manager** | `src/braft/ec_manager.{h,cpp}` | Erasure coding: chunk distribution with `(term, ec_seq)` generation tags, plus shard reconstruction from remote chunks |
| **Deferred node start** | `src/braft/node.{h,cpp}` | `init()` builds the node without joining Raft; `start()` joins after recovery |
| **Gearbox** | Committee-size variant | TEEShard with a different shard/replica split (2 × 50 on the classic 100-node budget) |
| **AHL** | Committee-size variant | TEEShard with AHL's shard sizing (2 × 50), EC off |

All protocol variants share the same `transaction_server` binary and the same
TEEShard code path. Gearbox and AHL differ only in shard count / replicas per
shard — there is no `-gearbox_quorum_ratio` or `-ahl_enable` code path and no
separate build target.

The system is compared against the following baselines:

- **Vanilla braft** (crash-fault tolerant consensus only)
- **Gearbox** (same binary, smaller committee)
- **AHL** (same binary, AHL shard sizing)

## Quick Start (One Command)

On a fresh Ubuntu 22.04 / 24.04 machine with `sudo`:

```bash
git clone https://github.com/1wenwen1/TShard-RAFT.git
cd TShard-RAFT
bash setup.sh          # Install all deps + build + stage binaries (~20 min)
bash run_local.sh 3 3 30   # Run local experiment (3 shards × 3 nodes, 30 s)
```

That's it. `setup.sh` handles everything: system packages, liberasurecode
(registered with `ldconfig`), brpc, the TShard-RAFT build, and a copy of the
binaries into `scripts/` so the experiment runners find them.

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
# Register the install prefix on the runtime loader path: transaction_server and
# transaction_client link liberasurecode dynamically and would otherwise fail
# with "liberasurecode.so.1: cannot open shared object file".
sudo sh -c "echo '$HOME/.local/liberasurecode-install/lib' > /etc/ld.so.conf.d/liberasurecode.conf"
sudo ldconfig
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
bash scripts/stage_artifacts.sh   # copy binaries + libs where the runners expect them
```

Build outputs:
| Binary | Build path | Staged to |
|--------|------------|-----------|
| `transaction_server` | `build/benchmark/transaction_server` | `scripts/transaction_server` |
| `transaction_client` | `build/benchmark/transaction_client` | `scripts/transaction_client` |
| `braft_cli` | `build/tools/braft_cli` | `scripts/bin/braft_cli` |

`stage_artifacts.sh` is idempotent. `sync_nodes.sh`, `run_latency_tps.sh` and
`run_varying_batchsize.sh` call it automatically when the staged copies are
missing.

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
...
Waiting for leader election (up to 40s, election_timeout_ms=5000)...
  all 3 shards have a leader after 7s
Starting benchmark client...
Running 30s... (Client PID=12346)

=== Done ===
--- Server logs ---
  Shard1_node0:  5234 lines
  Shard1_node1:  4891 lines
  Shard1_node2: 20182 lines     ← leader (most log output)
  ...
--- Client output (last 20 lines) ---
I1124 ... [MEASURE t=30s] in_flight=187 tps_1s=997 avg_tps=998 latency_avg=11400us p50=11020us p99=21050us
```

Per-second client throughput comes from the `[MEASURE t=Ns]` lines (that is what
`scripts/append_csv.py` parses). On a clean shutdown the client also prints a
multi-line `FINAL REPORT` banner with the same numbers in µs.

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
| `-enable_ec` | Enable erasure coding (chunks are distributed before the block is proposed) | `false` |
| `-EC_K` / `-EC_M` | Erasure coding data / parity shards | `2` / `1` |
| `-ec_distribute_timeout_ms` | How long the EC barrier waits for K holder ACKs before dropping the block | `2000` |
| `-ec_bound_block_inflight` | Allow at most one block in flight while EC is on, so the chunk key (block height) is unique | `true` |
| `-recover_from_ec` | On startup, rebuild this shard from EC chunks on other shards before joining Raft | `false` |
| `-block_interval` | Block production interval (ms) | `5000` |
| `-max_items_per_block` | Max transactions/items per block | `2000` |
| `-saturate_blocks_for_tps` | Pad every block to a full batch, so `Block_TPS` reflects saturated capacity | `false` |
| `-saturate_block_max_inflight` | Max uncommitted blocks in saturation mode | `2` |
| `-saturate_block_pad_payload_bytes` | Payload per padding tx (set to `-payload_size` for faithful block size) | `512` |
| `-election_timeout_ms` | Raft leader election timeout (ms) | `1000` |
| `-raft_disable_pre_vote` | Skip the pre-vote phase (saves one RTT, allows term inflation on partitions) | `false` |
| `-two_pc_rpc_timeout_ms` | 2PC prepare/commit/abort RPC timeout (ms) | `2000` |
| `-two_pc_retry_backoff_us` | Backoff after a transient 2PC RPC failure (µs) | `2000` |
| `-hot_map_reserve` | Reserved buckets for the benchmark's hot maps | `262144` |

Client-side flags: `-target_qps` (default `100000`), `-thread_num` (`50`),
`-cross_shard_ratio` (`0`), `-payload_size` (`0`), `-direct_peer_mode`
(`false`), `-leader_discovery_timeout_ms` (`1000`),
`-leader_discovery_backoff_ms` (`1000`).

## Running Distributed Experiments

Multi-machine experiments use the scripts in `scripts/`. See
[`scripts/README.md`](scripts/README.md) for the full pipeline.

Quick overview:
```bash
cd scripts
# 1. Configure secrets (never commit!)
cp cluster_secrets.env.example cluster_secrets.env
vim cluster_secrets.env   # HOSTS_CSV, KEY_FILE, REMOTE_USER

# 2. Edit experiment parameters
vim cluster_experiment.env

# 3. Sync binaries to remote nodes (auto-stages from ../build if needed)
bash sync_nodes.sh

# 4. Run the experiment matrix
bash cluster_experiment_auto.sh cluster_experiment.env

# 5. Plot results (needs pandas + matplotlib)
python3 -m pip install pandas matplotlib
python3 analysis/plot_tps_latency.py --csv runtime_stats/experiment_results.csv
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
├── docs/                   Paper PDFs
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
