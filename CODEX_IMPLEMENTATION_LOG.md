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

---

## 2026-12-01 — Self-contained artifact: build → distribute → run experiments

Goal: `git clone` on a controller, build (non-TEE and TDX), distribute, and run
the full paper experiment matrix from this repository alone.

### M0 — repository hygiene
- Committed the 2026-11-24 runnability fixes (staging, secrets, node init).
- `.gitattributes`: LF for `*.sh`, `*.py`, `*.env`, `*.example`, `*.yml`.
- `scripts/deployment/config.json.example`: documents the Aliyun settings
  `cloud_deploy.sh` requires (`config.json` stays gitignored).
- `scripts/dev/sync_from_canonical.sh`: one-way copy from the sibling
  `braft_src/` (decision D1), allowlisted; `--apply` writes.

### M1 — non-TEE build self-containment
- `CMakeLists.txt`: portable protoc (`protobuf::protoc` first), optional
  Abseil linkage (protobuf 3.21 on Ubuntu 24.04 needs it).
- `scripts/stage_artifacts.sh`: collects `ldd` dependencies into
  `scripts/libs/` and ships the liberasurecode dlopen backends. Nodes now need
  no compiler; system libraries (libc/libstdc++/...) are deliberately not
  shipped.
- `setup.sh`: adds `libabsl-dev` + `rsync`, runs `verify_artifact.sh`.
- `scripts/deployment/init.sh`: new `runtime` stage (rsync/python3 only).
- `scripts/verify_artifact.sh`: shell/python syntax, parser self-test,
  binary/`ldd`/symbols (`saturate_blocks_for_tps`, `__PAD__`,
  `gearbox_quorum_ratio`, `SubmitRefBegin`).
- `.github/workflows/build.yml`: ubuntu-22.04/24.04 build + local smoke test.

### M2 — TDX build chain in the artifact
- `scripts/deployment_tdx/`: `CMakeLists_tdx_libbraft.txt`,
  `CMakeLists_tdx.txt`, `build_on_tdx.sh`, `package_and_build_on_tdx.sh`,
  `init_tdx.sh`.
- The package script stages `src/braft` + `benchmark/*` into the `/root/braft`
  layout, ships liberasurecode `.so`/headers, builds, and recovers into
  `scripts/tdx_binaries/` (overridable via `TDX_BIN_DIR`).
- `build_on_tdx.sh`: ldd-based runtime-lib collection (no hardcoded sonames);
  accepts any `liberasurecode.so.*`.
- `init_tdx.sh`: dnf only; the old Achilles clone + direct cmake path is gone.
- `sync_nodes_tdx.sh`: scp binaries + `libs/` into `REMOTE_DIR/libs` and rely
  on `LD_LIBRARY_PATH`; no system installs.

### M3 — experiment entry points
- Ported `cross_shard/`, `overhead/`, `scalability/{LAN,WAN}/` (16 runners) and
  `standalone/` from the controller tree.
- Removed every Kronos code path; the dormant `Kronos_*` CSV columns stay for
  schema compatibility.
- `append_csv.py` / `append_csv_cross_ratio.py`: block identity is
  `BlockHeader.timestamp` (`ts=`), with a height fallback for old binaries.
- `scalability/_lib.sh`: `BLOCK_TPS_CEILING=1` injects
  `-saturate_blocks_for_tps=true` (+ pad bytes).
- `cluster_experiment.env`: `GEARBOX_QUORUM_RATIO`, `AHL_REF_*`,
  `BLOCK_TPS_CEILING`.
- Standalone runners no longer pre-write a stale CSV header.

### M4 — Gearbox commit quorum
- `Ballot::apply_quorum_ratio()` (`q = floor(m*ratio)+1`) and
  `-gearbox_quorum_ratio` (global scope in `ballot_box.cpp`), applied only to
  the log-commit path; elections keep the majority.
- `server.cpp` keeps the matching `DECLARE_double`.
- `cluster_experiment_auto.sh` passes the ratio and records it in the CSV.
- `verify_artifact.sh` asserts the flag is present.

### M5 — AHL reference committee (RefC)
- `ahl_ref/` was forked from an older core (no deferred start, no EC barrier,
  old commit gate), so it was NOT copied. The 18-hunk AHL delta was applied to
  the current `server.cpp`; 16 hunks applied cleanly, 2 were resolved by hand.
- **Explicitly reverted** the old tree's `_block_height.fetch_add(1)` design:
  block build keeps `load()+1` and `process_block` keeps `store()`, preserving
  EC chunk keys, snapshots and recovery.
- `BLOCK_COMMITTED` keeps `total_items=... ts=...` and appends `ref=N` after
  `ts=`, so the parser regex still matches on data shards.
- `block_producer`: fifth `ref_msgs` payload vector and pool.
- `transaction.proto`: Ref messages, `Block.ref_msgs`, four `SubmitRef*` RPCs.
- CMake targets `transaction_server_ahlref` in the normal, artifact and TDX
  builds; TDX packages the new sources and strips glog from both servers.
- Runner: replaced with the A/B merged runner (RefC + EC recovery), Kronos
  paths removed; `cluster_experiment_auto.sh` gains the `ahl_ref` model and
  `REF_*` exports; `sync_nodes.sh` ships the ahlref binary when requested.

### Verification status
- Static: `bash -n` on every shell script, `py_compile` on every Python file,
  parser self-test, `git diff --check`, `scripts/verify_artifact.sh --static`
  all pass in the Windows workspace.
- **Not verified locally**: C++ compilation and runtime (no toolchain in this
  workspace). Remote checklist:
  1. `bash setup.sh && bash run_local.sh 3 3 30` on Ubuntu 24.04 and 22.04.
  2. `bash scripts/verify_artifact.sh` (linux symbols must all pass).
  3. 3-host `MODEL_LIST=default,gearbox,ahl_ref` smoke run.
  4. `package_and_build_on_tdx.sh <TDX_IP>` then `sync_nodes_tdx.sh`.

---

## 2026-12-01 — P0: 2PC correctness (decision-first, durable, recoverable)

Scope: fix the cross-shard 2PC failures found in the reviewer gap analysis.
No protocol signatures/certificates yet (that is P1); this milestone makes the
existing 2PC safe under crashes.

### The defect
The old coordinator sent Commit to the participant, then wrote its own
self-commit record, and reported success even when commit delivery failed
(`transaction_coordinator.cpp:151-183`). Prepare/Commit RPCs were acknowledged
as soon as the record was *enqueued*, not applied; and neither the pending map
nor the decision survived a restart (`_pending_2pc_txs` was memory-only and
absent from `state.bin`).

### The new protocol (per transaction)
1. Source shard applies the tx (debit) and starts the coordinator.
2. Coordinator PREPAREs the participant. The participant answers only after
   its prepare record is APPLIED (durable).
3. The prepare outcome is the DECISION. It is written to the source shard's
   own Raft log first as a Commit/Abort record with `finalize=false`.
4. Only when that record APPLIES does the FSM call
   `TransactionCoordinator::finish()`, which delivers Commit/Abort to the
   participant until it is durably applied, then enqueues a FINALIZE record
   (`finalize=true`). The client is replied at FINALIZE.
5. Undecided pending => commit was never sent => abort is safe.
   Decided pending => re-drive the recorded outcome and never flip it.
6. `on_leader_start` re-drives every pending/decided tx; undecided ones get an
   abort decision.
7. `twopc.bin` (next to `state.bin`) persists the pending and decided maps.

### Files
- `src/braft/raft.proto`, `benchmark/transaction.proto`: `finalize` phase flag
  (field 2, shared by the wire and block payload messages).
- `src/braft/transaction_coordinator.{h,cpp}`: prepare-only coordinator;
  `finish()` + `two_pc_finish_timeout_ms`; no false success.
- `benchmark/server.cpp`, `benchmark/server_ahlref.cpp`:
  apply-before-ack waits, decision/finalize branches, leader-start re-drive,
  twopc.bin snapshot, `two_pc_apply_wait_ms`.
- `setup.sh`: apt hardening (visible update + retries + explicit libunwind-dev)
  so the CI runner cannot fail on a stale index.
- `scripts/dev/two_pc_model_test.py`: 18-scenario model test of the rules above.

### Verification
- `protoc` 29.3 compiles `raft.proto` and `transaction.proto` (the generated
  headers align the `finalize` field).
- Brace/paren balance of both servers and the coordinator is 0.
- `scripts/verify_artifact.sh --static` passes.
- `python3 scripts/dev/two_pc_model_test.py` -> 18 scenarios pass. The model
  checks: no double credit/refund, no refund after a commit decision, no credit
  after an abort decision, no false client success, exact balance conservation,
  and no pending tx after recovery, for a crash at every step of both paths.
- **Not verified locally**: C++ compilation (no toolchain here).

### Remote verification
1. `bash setup.sh && bash run_local.sh 3 3 30`.
2. Cross-shard run with `CROSS_RATIO>0`; confirm `E2E-Latency cross-commit`
   still appears and `Block_TPS` parses.
3. Kill the source-shard leader during a cross-shard burst; confirm
   `[2PC-Recovery]` logs, transactions finish, and balances are conserved
   (client success count equals receiver credit count).
4. Restart a node and confirm `twopc.bin` is written/read (snapshot interval).
