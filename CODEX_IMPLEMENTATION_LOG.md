# Codex Implementation Log

Append-only record of code / script / config changes. Newest entries at the bottom.

---

## 2026-11-24 — P0/P1 runnability fixes for the TShard-RAFT artifact

Scope: make the documented build → run flow actually work on a fresh Ubuntu
22.04/24.04 checkout. Core consensus code (`src/braft/`, `benchmark/`) was NOT
touched. Verification is static only (this workspace cannot build C++): `bash -n`
on every modified shell script, `py_compile` on every modified Python file, and a
missing-reference sweep over `scripts/`.

### P0-1 — liberasurecode was not on the runtime loader path

| File | Lines | Change |
|---|---|---|
| `setup.sh` | 51-55 | After `make install`, write `/etc/ld.so.conf.d/liberasurecode.conf` and run `ldconfig`. Previously the library landed in `$HOME/.local/liberasurecode-install/lib`, which is not on the default loader path, so `transaction_server`/`transaction_client` aborted at startup with `liberasurecode.so.1: cannot open shared object file`. |
| `run_local.sh` | 28-31 | Export `LD_LIBRARY_PATH` with `scripts/libs` and `${EC_PREFIX}/lib` so the local runner works even on a machine where `ldconfig` was not run. |
| `README.md` | 84-93 | Manual setup step 2 now includes the `ldconfig` registration. |

### P0-2 — runners expected binaries at `scripts/` but `cmake` writes `build/`

| File | Lines | Change |
|---|---|---|
| `scripts/stage_artifacts.sh` | new | Copies `build/benchmark/{transaction_server,transaction_client}` and `build/tools/braft_cli` into `scripts/` and `scripts/bin/`, and the liberasurecode runtime `.so*` into `scripts/libs/`. Idempotent; reports missing build outputs and exits 1. |
| `setup.sh` | 89-92 | `setup.sh build` runs `stage_artifacts.sh` after a successful build. |
| `scripts/sync_nodes.sh` | 12-16 | Auto-stages from `../build` when `scripts/transaction_server` is absent; key-not-found error now explains `KEY_FILE`. |
| `scripts/run_latency_tps.sh` | 6-10 | Auto-stage block. |
| `scripts/run_varying_batchsize.sh` | 6-10 | Auto-stage block. |
| `scripts/cluster_experiment_auto.sh` | 51-55 | Auto-stage block. |
| `scripts/sync_nodes_tdx.sh` | 8-30 | `BIN_DIR` falls back to the checkout, `KEY_FILE` defaults to `scripts/TShard.pem`, `IP_FILE` probes `deployment_tdx/`, `deployment/`, `ip.txt`. |
| `.gitignore` | 12-15 | Ignore the staged `scripts/libs/` and `scripts/bin/`. |
| `README.md` | 122-136 | Build-output table now shows both the build path and the staged path. |

### P0-3 — `cluster_experiment_auto.sh` referenced three files that do not exist

| File | Lines | Change |
|---|---|---|
| `scripts/calc_node_shards.py` | new | Implements the hypergeometric shard-size solver the runner calls: `--model {teeshard,default,ahl,gearbox} --total-nodes N --byzantine-ratio s --target-prob p --field shards`. Thresholds follow the paper table (`teeshard 1.00/0.49`, `ahl 0.49/0.49`, `gearbox 0.35/0.32`); global confidence is `(1 - Pr[X > floor(t*m)])^(N//m)`. Pure `math`, no scipy. |
| `scripts/cluster_experiment_auto.sh` | 350-360 | `plot_tps_latency.py` now resolves to `analysis/`; the call is guarded with `[ -f ]` and no longer fails the run (measurements are already in the CSV). The `plot_latency_breakdown.py` call was deleted — that script does not exist in the tree and is not planned. |
| `CITATION.cff` | 9 | `repository-code` now points at `1wenwen1/TShard-RAFT` (confirmed as the published artifact URL), matching the `origin` remote and `README.md`. |
| `scripts/analysis/plot_tps_latency.py` | 1-110 | Rewritten with `--csv / --out-dir / --models`; groups by `Model` (was hardcoded `Shards * 3`), reads the real `Nodes` column, prints a dependency hint instead of a traceback. Keeps the no-argument behaviour (reads `./experiment_results.csv`). |
| `scripts/run_varying_batchsize.sh` | 192-203 | `plot_varying_batchsize.py` (missing) is guarded and downgraded to a warning. |

### P0-4 — deployment scripts

| File | Lines | Change |
|---|---|---|
| `scripts/deployment/init.sh` | whole file | Was UTF-16LE + BOM + CRLF, so `bash init.sh` failed with `cannot execute binary file`; it also installed the **Achilles**/resilientdb stack from tarballs that are not in the repo. Rewritten as UTF-8/LF: apt base packages + `setup.sh deps`, with the SGX stack optional and only installed when its vendor packages are present next to the script. |
| `scripts/deployment/cloud_deploy.sh` | whole file | All `/root/Achilles/deployment/...` absolute paths replaced with `SCRIPT_DIR`-relative paths; added a `config.json` precondition and a `priv_ip.txt` emptiness check. |

### P1 — config, secrets and docs

| File | Lines | Change |
|---|---|---|
| `scripts/cluster_experiment_auto.sh` | 19-49 | Sources the gitignored `cluster_secrets.env` after the env file (secrets win), fills repo-relative defaults for `LOCAL_WORK_DIR` / `CLI_BIN` / `KEY_FILE` / `REMOTE_WORK_DIR`, and fails early with actionable messages when `HOSTS_CSV` is empty or `KEY_FILE` is missing. |
| `scripts/cluster_experiment_auto.sh` | 252 | `KEY_FILE` injected into the runner copy from `${KEY_FILE}` instead of a hardcoded `${ROOT_DIR}/TShard.pem`. |
| `scripts/cluster_experiment.env` | 1-12 | `LOCAL_WORK_DIR`, `CLI_BIN`, `KEY_FILE` left empty (defaults now come from `auto.sh`); old `/root/controller_dist_core` values removed. |
| `scripts/cluster_secrets.env.example` | whole file | Documents `HOSTS_CSV`, `KEY_FILE`, `REMOTE_USER`, and the optional work-dir overrides. |
| `scripts/run_latency_tps.sh` | 11-19, 130-136, 171 | Sources `cluster_secrets.env`; `KEY_FILE`/`REMOTE_WORK_DIR` replace the hardcoded `TShard.pem` and `/root/braft/example/transaction`. |
| `scripts/run_varying_batchsize.sh` | 11-19, 130-136, 176 | Same. |
| `run_local.sh` | 21-26, 36-43, 96-115, 139-149 | Binary resolution falls back to `scripts/`; explicit "binaries not found" error; leader election is polled from the server logs (braft elects in `[T, 2T)` and the old fixed `sleep 5` with `-election_timeout_ms=5000` started the client too early); client shutdown escalates SIGTERM → SIGKILL. |
| `README.md` | 50, 56-58, 155-172, 220-243, 259 | Clone URL matches the actual remote; `setup.sh` description mentions staging; "Expected Output" shows the real `[MEASURE t=Ns]` line instead of a `FINAL REPORT:` format the client never prints; distributed quick-start uses `cluster_secrets.env.example` (was `cluster_experiment.env.example`, which does not exist); `docs/` description corrected. |
| `scripts/README.md` | 8-32, 40-50, 78-86 | Staging step added, plotting dependencies documented, `stage_artifacts.sh` and `calc_node_shards.py` added to the script index. |

### Verification status

- `bash -n`: all modified shell scripts pass.
- `python -m py_compile`: all modified Python files pass.
- `python3 scripts/calc_node_shards.py --model default --total-nodes 100 --field all`
  → `m=35 k=2 leftover=30 global=0.99997` (target reachable).
- Missing-reference sweep over `scripts/`: only intentionally absent files remain
  (`TShard.pem`, `cluster_secrets.env`, and two guarded plotting scripts).
- **Not verified**: C++ build and runtime. Run on the Linux controller:
  `bash setup.sh build && bash run_local.sh 3 3 30`.

### Open questions for the author

None. `1wenwen1/TShard-RAFT` is confirmed as the published URL (README and
CITATION now agree), and `analysis/plot_latency_breakdown.py` is dropped rather
than stubbed.
