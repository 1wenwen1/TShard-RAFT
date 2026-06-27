# TShard-RAFT Experiment Scripts

This directory contains the multi-machine experiment automation pipeline used
in the TEEShard paper.

## Quick Start

```bash
# 1. Create your secrets file (never commit this!)
cp cluster_secrets.env.example cluster_secrets.env
# Edit: add your machine IPs, SSH username, and any SSH key path

# 2. Edit experiment parameters
vim cluster_experiment.env

# 3. Sync binaries to remote nodes
bash sync_nodes.sh

# 4. Run the experiment matrix
bash cluster_experiment_auto.sh cluster_experiment.env

# 5. Plot results
cd analysis
python3 plot_tps_latency.py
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
| `append_csv.py` | Aggregate per-run measurements into `experiment_results.csv` |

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

## Runtime Directory Layout

After a run:
```
runtime/Shard1_node0/server.log    # Full server log
runtime/Shard1_merged/server.log   # E2E-Latency lines only (merged across nodes)
runtime/client_test.log            # Client TPS/FINAL REPORT output
runtime_stats/experiment_results.csv  # Aggregated results
runtime_stats/*.png                # Generated charts
```
