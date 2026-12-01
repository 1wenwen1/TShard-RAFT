# TShard-RAFT Experiment Scripts

This directory contains the multi-machine experiment automation pipeline used
in the TEEShard paper.

## Quick Start

```bash
# 1. Stage the binaries (setup.sh already does this after a build)
bash stage_artifacts.sh

# 2. Create your secrets file (never commit this!)
cp cluster_secrets.env.example cluster_secrets.env
# Edit HOSTS_CSV, KEY_FILE (SSH private key), REMOTE_USER

# 3. Edit experiment parameters
vim cluster_experiment.env

# 4. Sync binaries to remote nodes
bash sync_nodes.sh

# 5. Run the experiment matrix
bash cluster_experiment_auto.sh cluster_experiment.env

# 6. Plot results (needs pandas + matplotlib)
python3 -m pip install pandas matplotlib
cd analysis
python3 plot_tps_latency.py --csv ../runtime_stats/experiment_results.csv
python3 plot_latency_pie.py
```

## Script Index

### Experiment Orchestration

| Script | Description |
|--------|-------------|
| `cluster_experiment_auto.sh` | **Main runner** — iterates parameter matrix, deploys, collects results |
| `cluster_experiement.sh` | Core experiment logic (called by auto.sh with sed-substituted params) |
| `cluster_experiment.env` | Parameter matrix configuration |
| `cluster_secrets.env.example` | Secrets template (SSH, host IPs) — **copy and fill in, never commit** |
| `run_latency_tps.sh` | Full latency-vs-TPS sweep experiment |
| `run_varying_batchsize.sh` | Varying batch size experiment |
| `sync_nodes.sh` | Copy binaries to remote nodes |
| `sync_nodes_tdx.sh` | Sync binaries for TDX-enabled machines |
| `stage_artifacts.sh` | Copy `build/` outputs + liberasurecode `.so` into `scripts/` (run automatically by the runners when needed) |
| `calc_node_shards.py` | Hypergeometric shard sizing: `--model gearbox --total-nodes 1000 --field shards` |
| `append_csv.py` | Aggregate per-run measurements into `experiment_results.csv` (includes `Block_TPS`, `EC_Encode_ms`, `EC_Elapsed_ms`, `Raft_Quorum_ms`) |
| `scalability/_lib.sh` | Shared `run_one_model()` helper used by the fault-injection runners |

### Model Variants

All models share one `transaction_server` binary except AHL-RefC.

| Model | Runner knob | Meaning |
|---|---|---|
| `default` | `MODEL_LIST=default` | TEEShard: 5x20 classic / 25x40 at 1000 nodes |
| `gearbox` | `GEARBOX_QUORUM_RATIO=0.8` | same binary, log-commit quorum `q=floor(m*0.8)+1`, elections unchanged |
| `ahl` | `AHL_SHARD_NUM/AHL_REPLICA_NUM` | AHL **shard sizing only** (no reference committee) |
| `ahl_ref` | `AHL_REF_*` | real AHL reference committee (`transaction_server_ahlref`, group `RefC`) |

### Scalability Matrix

`scalability/{LAN,WAN}/run_{tps_latency,batchsize,payload,varying_nodes}_{sgx,nonsgx}.sh`
— `_sgx` groups TEEShard + AHL (TEE models); `_nonsgx` runs Gearbox. Topology
defaults come from `scalability/model_config.env`.

### Cross-Shard Ratio

| Script | Description |
|---|---|
| `cross_shard/run_cross_shard.sh` | sweep `CROSS_RATIO` for TEEShard/AHL |
| `cross_shard/WAN/run.sh` | single WAN cross-shard run |
| `cross_shard/WAN/run_ahlref.sh` | cross-shard against the AHL reference committee |
| `cross_shard/WAN/run_shardsize.sh` | shard-size sensitivity |
| `cross_shard/plot_cross_shard.py` | plot intra vs cross latency |

### Overhead (EC / SGX)

| Script | Description |
|---|---|
| `overhead/WAN/run_ec.sh` | EC on/off overhead |
| `overhead/WAN/run_ec_shardsize.sh` | EC overhead vs shard size (`EC_MODE=off` disables) |
| `overhead/WAN/run_sgx.sh`, `run_sgx_shardsize.sh` | TEE model overhead |
| `overhead/plot_overhead_ec.py`, `plot_overhead_sgx.py` | plots |

### Standalone Single-Model Runs

`standalone/run_default.sh`, `run_gearbox.sh`, `run_ahl.sh` — one model, one CSV.

### TDX (TEE) Build

| Script | Runs on | Description |
|---|---|---|
| `deployment_tdx/init_tdx.sh` | TDX guest | dnf packages only |
| `deployment_tdx/package_and_build_on_tdx.sh <IP>` | controller | package, ship, build, recover into `scripts/tdx_binaries/` |
| `deployment_tdx/build_on_tdx.sh` | TDX guest | two-stage libbraft + transaction build |
| `sync_nodes_tdx.sh` | controller | distribute TDX binaries + `libs/` to the guests |

### Verification / Development

| Script | Description |
|---|---|
| `verify_artifact.sh` | syntax + parser self-test + binary/symbol checks (`--static` skips binaries) |
| `dev/sync_from_canonical.sh` | copy the C++ tree from the sibling `braft_src` (decision D1); `--apply` writes |
| `append_csv_cross_ratio.py` | parser that emits `P90_Intra_ms` + `P90_Cross_ms` |

### Fault Injection / Shard Recovery

`fault_inject/WAN/` holds the EC shard-recovery experiment (kill a whole shard,
wipe its data, restart it with `-recover_from_ec=true`, watch it rebuild from
chunks held by other shards).

| Script | Description |
|--------|-------------|
| `fault_inject/WAN/run_shard_recovery.sh` | 5x20 baseline: kill one shard, EC-reconstruct it |
| `fault_inject/WAN/run_shard_recovery_1000.sh` | 1000-node (25x40) variant |
| `fault_inject/WAN/run_shard_recovery_25x40.sh` | Full 25x40 runner with per-second CSV |
| `fault_inject/WAN/run_2shard.sh`, `run_5shard.sh` | Multi-shard kill sets (M fault budget) |
| `fault_inject/WAN/run_leader_crash.sh` | Leader-crash-only fault injection |
| `fault_inject/WAN/clean_fault_iptables.sh` | Remove stale iptables DROP rules left by an interrupted run |
| `fault_inject/WAN/hm.sh`, `gc.sh` | During-run health sampler / go-and-collect wrapper |
| `analysis/plot_fault_timeline.py` | Plot the recovered shard's TPS timeline against fault events |

### Analysis

| Script | Description |
|--------|-------------|
| `analysis/plot_latency.py` | Per-shard timeline latency chart |
| `analysis/plot_tps_latency.py` | TPS vs latency comparison across models |
| `analysis/plot_latency_pie.py` | Latency breakdown pie chart |
| `analysis/plot_paper.py` | Publication-ready paper figures |
| `analysis/calc_gearbox.py` | Hypergeometric shard-failure probability calculator |

### Deployment

`deployment/` contains scripts for Aliyun ECS cloud deployment automation.
`deployment/init.sh` provisions a node (`runtime` = rsync only, `deps` = full build deps); the
SGX/DCAP stack is installed only if the vendor packages are present locally.
All paths resolve relative to the script, so the deployment directory can live
anywhere.

## Shard Recovery Run

```bash
cd scripts/fault_inject/WAN
# Defaults: 5 shards x 20 replicas, EC K=4 M=2, kill Shard1 at t=10s.
bash run_shard_recovery.sh
# 1000-node layout (25 shards x 40 replicas):
FAULT_INJECT_TOTAL_SHARDS=25 FAULT_INJECT_REPLICAS=40 bash run_shard_recovery_1000.sh
```

Output: `fault_inject/WAN/fault_recovery_teeshard.csv` and
`..._per_second.csv` (per-second TPS timeline with the fault window marked).
Serve the killed shard's whole dataset through EC chunks: the shard restarts
from `-recover_from_ec=true` and refuses to produce blocks until recovery
finishes (`No blocks found` / `PARTIAL RECOVERY` keeps production closed).

## Runtime Directory Layout

After a run:
```
runtime/Shard1_node0/server.log    # Full server log
runtime/Shard1_merged/server.log   # E2E-Latency lines only (merged across nodes)
runtime/client_test.log            # Client TPS/FINAL REPORT output
runtime_stats/experiment_results.csv  # Aggregated results
runtime_stats/*.png                # Generated charts
```
