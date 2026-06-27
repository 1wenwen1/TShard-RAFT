# TShard-RAFT

## Repository Purpose

Research implementation of TEEShard — a TEE-based BFT sharding protocol built
on a modified braft (industrial-grade C++ RAFT consensus library based on brpc).

## Build

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

Binaries: `build/benchmark/transaction_server`,
`build/benchmark/transaction_client`, `build/benchmark/braft_cli`.

## Key Directories

| Directory | Purpose |
|-----------|---------|
| `src/braft/` | Modified braft consensus core |
| `benchmark/` | Transaction benchmark source |
| `scripts/` | Experiment orchestration and analysis |
| `tools/` | braft_cli administration tool |
| `test/` | Unit tests |
| `docs/` | Original braft documentation |

## Common Commands

```bash
# Local smoke test
bash run_local.sh 3 3 30

# Distributed experiment
cd scripts
bash cluster_experiment_auto.sh cluster_experiment.env

# Plot results
python3 scripts/analysis/plot_latency.py
python3 scripts/analysis/plot_tps_latency.py
```
