#!/bin/bash
# ============================================================================
# shard_recovery_patch/run_shard_recovery.sh
# TEEShard EC Shard Recovery Experiment — full-shard kill + EC reconstruct
#
# Timeline:
#   The times below are the script's main-loop counter `i` (what fault_events.txt
#   records). The per-second CSV's x-axis is the CLIENT's MEASURE second, which
#   runs ~4-5s LATER than `i` -- do not compare the two directly.
#     i=0..WARMUP          warmup (EC=on, K=4, M=2 by default)
#     i=TRIGGER            iptables DROP all target-shard ports + kill -9 + rm -rf data
#     i=TRIGGER+SILENCE    iptables RESTORE  (RESTORE happens BEFORE the restart;
#                          see FAULT_INJECT_RESTORE_BEFORE_RESTART below)
#     i=TRIGGER+SILENCE+2  restart with -recover_from_ec=true; EC reconstruction
#                          runs inside init, BEFORE RunUntilAskedToQuit()
#     afterwards           observation of the recovered shard
#
# Output: fault_inject/shard_recovery/WAN/fault_recovery_teeshard.csv
#         fault_inject/shard_recovery/WAN/fault_recovery_teeshard_per_second.csv
#
# Scaling to 1000 nodes (25 shards x 40 replicas): pass these as ENV VARS. The
# defaults below stay tuned for 5x20 on purpose, so existing runs are unaffected.
#   TARGET_QPS_IS_PER_SHARD=false   (or lower RECOVERY_QPS ~5x). effective_qps
#       is q * shards (_lib.sh), so 25 x 5000 = 125000 would saturate the client
#       pacing at 1.2ms/thread.
#   FAULT_INJECT_SHARDS=1,2,3,4,5   One dead shard out of 25 is only a 4%
#       throughput dip; this keeps the 20% loss the 5-shard figures assume.
#   FAULT_INJECT_SILENCE_SEC        Must exceed the measured reconstruction
#       elapsed_ms. It grows with shard size (more recovering nodes = more
#       concurrent pullers on the same chunk holders).
#   SERVER_READY_TIMEOUT_SEC=300    1000 processes, 40 nodes per shard.
#   ELECTION_WAIT_SEC=45            40-replica groups elect more slowly.
#
# Key difference from run_leader_crash.sh:
#   - Kills ALL nodes of the target shard, not just the leader
#   - Wipes data directory (simulates total shard failure)
#   - Restarts with -recover_from_ec=true to trigger EC reconstruction
#   - Recovery phase is "shard_recovery" (new Phase label), not "recovery"
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# Source paths — CONTROLLER_DIR = ROOT_DIR on the remote (/root/controller_dist_core)
CONTROLLER_DIR="${ROOT_DIR}"
SCALABILITY_DIR="${CONTROLLER_DIR}/scalability"
FAULT_INJECT_DIR="${SCRIPT_DIR}/WAN"

LIB="${SCALABILITY_DIR}/_lib.sh"
if [ -f "${LIB}" ]; then
    source "${LIB}"
else
    echo "[error] _lib.sh not found at ${LIB}"
    exit 1
fi

RUNNER="${CONTROLLER_DIR}/cluster_experiement.sh"
APPEND_CSV="${CONTROLLER_DIR}/append_csv.py"

# ==================== Experiment parameters ====================
MODEL_NAME="teeshard"
SHARDS="${FAULT_INJECT_TOTAL_SHARDS:-5}"
REPLICAS="${FAULT_INJECT_REPLICAS:-20}"
FIXED_BATCH=400
FIXED_PAYLOAD=512
CROSS_RATIO="${CROSS_RATIO:-0}"
DURATION_SEC="${DURATION_SEC:-50}"       # may be auto-adjusted below after fault-inject params are known
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
# ==================== Network condition: LAN (netem OFF by default) ==========
# [LAN] This experiment runs on the LAN. Why netem is off by default:
#   With a real WAN delay the Raft APPLY (commit) rate falls ~20x below the block
#   production rate. server.cpp:337 sets a block's height as
#   `_block_height.load() + 1`, and _block_height only advances inside on_apply --
#   so every block produced within one apply window gets the SAME height. EC
#   chunks are keyed by that height, so they overwrite each other and recovery
#   fetches a mixed set that cannot be RS-decoded.
#   Measured: WAN -> discover_max_height=136 over ~14s (~20 blocks/slot) ->
#             "PARTIAL RECOVERY: 0/136", liberasurecode rc=-207.
#             LAN -> discover_max_height=2802 over ~14s (~1 block/slot) ->
#             "Recovery complete: 2802/2802".
# Force WAN back with:  WAN_USE_TC=true WAN_DELAY_MS=100 bash run_shard_recovery.sh
WAN_DELAY_MS="${WAN_DELAY_MS:-0}"
WAN_USE_TC="${WAN_USE_TC:-false}"
ENABLE_EC="${ENABLE_EC:-true}"
EC_K="${EC_K:-4}"
EC_M="${EC_M:-2}"
BLOCK_INT="${BLOCK_INT:-0}"
MAX_ITEMS="${MAX_ITEMS:-400}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"
SERVER_BIN="${SERVER_BIN:-transaction_server}"

# Leader election — match WAN tc netem (100ms RTT)
ELECTION_SEED_MS="${ELECTION_SEED_MS:-5000}"
ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-10000}"
ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-15}"
FORCE_DISTRIBUTED_LEADER="${FORCE_DISTRIBUTED_LEADER:-true}"

# Host IP list
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${CONTROLLER_DIR}}"
CLI_BIN="${CLI_BIN:-${CONTROLLER_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${CONTROLLER_DIR}/TShard.pem}"

# SSH knobs
SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-8}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-60}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# Output paths
RESULTS_DIR="${RESULTS_DIR:-${SCRIPT_DIR}/WAN}"
RESULTS_CSV="${RESULTS_DIR}/fault_recovery_teeshard.csv"
DEBUG_DIR="${RESULTS_DIR}/debug"
RESET_RESULTS="${RESET_RESULTS:-false}"

# ==================== Fault-inject parameters ====================
# Use the SHARD_RECOVERY gate (not LEADER_CRASH)
export FAULT_INJECT_SHARD_RECOVERY=true
export FAULT_INJECT_LEADER_CRASH=false

# Target shard(s) — default Shard1
export FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-${FAULT_INJECT_SHARD:-1}}"
export FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}"
export FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-25}"      # 25s silence for EC reconstruction (~40 blocks × 400ms = 16s)
export FAULT_INJECT_WIPE_DATA="${FAULT_INJECT_WIPE_DATA:-true}"         # wipe data directory
# [2026-08-25] CRITICAL: unblock the shard's iptables BEFORE restarting it, so
# EC recovery GetChunk RPCs can egress. Without this, recovery runs while OUTPUT
# is still DROPPED -> discover_max_height=0 -> "starting fresh". This env var is
# the ONLY switch; cluster_experiement.sh defaults to its original RESTART-first
# timing when the var is unset/false (zero impact on other experiments).
export FAULT_INJECT_RESTORE_BEFORE_RESTART=true

echo "[run_shard_recovery] Shard Recovery mode: FAULT_INJECT_SHARDS=[${FAULT_INJECT_SHARDS}]" >&2
echo "[run_shard_recovery] Trigger=${FAULT_INJECT_TRIGGER_SEC}s  Silence=${FAULT_INJECT_SILENCE_SEC}s  Wipe=${FAULT_INJECT_WIPE_DATA}" >&2

# Auto-compute minimum DURATION_SEC:
#   warmup + trigger + silence + 15s(recovery before restore) + 10s(observe after restore)
# Override by explicitly setting DURATION_SEC= in env.
_AUTO_DUR_MIN=$(( WARMUP_S + FAULT_INJECT_TRIGGER_SEC + FAULT_INJECT_SILENCE_SEC + 15 + 10 ))
if [ "${DURATION_SEC}" -lt "${_AUTO_DUR_MIN}" ]; then
    echo "[auto] DURATION_SEC ${DURATION_SEC}s < ${_AUTO_DUR_MIN}s (warmup=${WARMUP_S}+trigger=${FAULT_INJECT_TRIGGER_SEC}+silence=${FAULT_INJECT_SILENCE_SEC}+15+10), adjusting"
    DURATION_SEC="${_AUTO_DUR_MIN}"
fi
echo "[run_shard_recovery] DURATION_SEC=${DURATION_SEC}s  Warmup=${WARMUP_S}s" >&2

# ==================== QPS sweep ====================
RECOVERY_QPS="${RECOVERY_QPS:-1000}"

# ==================== log-fetch scope (the ENOSPC fix) ====================
# cluster_experiement.sh's log-fetch phase writes TWO files per node and then
# concatenates BOTH again per shard, so a 1000-node run lands ~2x the whole
# cluster's log volume on the controller and dies with
#     /tmp/tmp.XXXX: line NNNN: echo: write error: No space left on device
# (that failing write is the tiny per-node marker at the END of the loop — the
# filesystem is already full by then). Shortening DURATION_SEC does not help:
# the 1000 x 40 multiplier is what fills it.
#
# NODE_PER_SHARD cannot be lowered — it is the topology. So derive_runner.sh
# emits a copy of cluster_experiement.sh whose fetch loops are scoped to
# LOG_FETCH_SHARDS x LOG_FETCH_NODES. cluster_experiement.sh itself is NEVER
# modified: _lib.sh already copies $RUNNER to a mktemp file and seds the
# topology into it (_lib.sh:266-267), so this just supplies a $RUNNER that is
# already correct. The copy is rebuilt from the original every run.
#
# ★ LOG_FETCH_NODES defaults to the LEADER of each shard, (s-1)%NODE_PER_SHARD
#   — NOT to a fixed replica index. This is the one non-obvious thing here:
#     server.cpp:902   // [关键修复: 只在Leader测算]
#                      if (is_leader() && tx.has_start_timestamp_us()) {
#   E2E-Latency is emitted by the LEADER ONLY, and the leader is pinned by
#   cluster_experiement.sh:360 (leader_node=(s-1)%NODE_PER_SHARD, applied via
#   transfer_leader). Fetching node 0 of every shard instead produces a run
#   where only Shard1 (whose leader IS node 0) has any latency samples — a
#   measured result: "Shard1 matched 50297 E2E lines", "Shards 2..6 matched 0".
#   Add more nodes (comma list) only if you want extra [EC-Stats]/[Raft-Stats]
#   samples; Block_TPS does not need them (append_csv.py:412 dedups
#   BLOCK_COMMITTED by shard+height).
# LOG_FETCH_SHARDS='' means every shard, which keeps Block_TPS cluster-wide.
# Narrow it (e.g. the 25x40 wrapper sets the killed shards + one healthy probe)
# for another ~4x at the cost of Block_TPS no longer covering the whole cluster.
export LOG_FETCH_NODES="${LOG_FETCH_NODES:-}"
export LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS:-}"

if [ "${LOG_FETCH_DERIVE:-true}" = "true" ] && [ -x "${SCRIPT_DIR}/derive_runner.sh" ]; then
    SRC="${RUNNER}" \
    DST="${SCRIPT_DIR}/.derived/cluster_experiement.sh" \
    LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS}" \
    LOG_FETCH_NODES="${LOG_FETCH_NODES}" \
        bash "${SCRIPT_DIR}/derive_runner.sh" || { echo "[error] derive_runner.sh failed — refusing to run a non-narrowed runner"; exit 1; }
    RUNNER="${SCRIPT_DIR}/.derived/cluster_experiement.sh"
fi

# ==================== Prerequisites ====================
[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }

if [ -z "${HOSTS_CSV}" ]; then
    for f in \
        "${CONTROLLER_DIR}/deployment/priv_ip.txt" \
        "${CONTROLLER_DIR}/deployment_tdx/priv_ip.txt" \
        "${CONTROLLER_DIR}/priv_ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
fi
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty — export HOSTS_CSV=a,b,c,..."; exit 1; }

mkdir -p "${DEBUG_DIR}"

if [ "${RESET_RESULTS}" = "true" ] || [ ! -f "${RESULTS_CSV}" ]; then
    echo "Model,Shards,Replicas,TotalNodes,Duration,Warmup,Batch,Payload,TargetQPS,CrossRatio,EC,Block_TPS,Transaction_TPS,TPS_1s,Latency_avg_us,Latency_p50_us,Latency_p90_us,Latency_p99_us,Latency_p999_us,Latency_max_us,Count,Params" > "${RESULTS_CSV}"
fi

echo "============================================"
echo " TEEShard EC Shard Recovery (full-shard kill + EC reconstruct)"
echo " Shards=${SHARDS} Replicas=${REPLICAS} Nodes=$((SHARDS * REPLICAS))"
echo " Target shard(s): [${FAULT_INJECT_SHARDS}]"
echo " Fault: kill ALL processes + wipe data + restart with -recover_from_ec"
echo " Duration=${DURATION_SEC}s  netem=${WAN_USE_TC}(${WAN_DELAY_MS}ms)  EC=K${EC_K}+M${EC_M}"
echo " CSV: ${RESULTS_CSV}"
echo " Debug: ${DEBUG_DIR}"
echo "============================================"

# LAN safety: force-clear any netem left behind by an earlier (possibly
# interrupted) WAN run. clear_wan_netem() is a no-op while WAN_USE_TC=false, so
# the gate is overridden -- explicitly save/restore rather than using the
# `VAR=val func` prefix form, whose assignment can persist in some bash modes and
# would then make the apply_wan_netem call below actually shape the network.
_wan_tc_saved="${WAN_USE_TC}"
WAN_USE_TC=true clear_wan_netem || true
WAN_USE_TC="${_wan_tc_saved}"
unset _wan_tc_saved
apply_wan_netem          # no-op while WAN_USE_TC=false
trap 'clear_wan_netem' EXIT INT TERM

q="${RECOVERY_QPS}"
echo ""
echo "----- Shard Recovery: QPS=${q} (per-shard) -----"
run_one_model "${MODEL_NAME}" "${SHARDS}" "${REPLICAS}" "${q}" \
    "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${CROSS_RATIO}"

# ==================== EC Recovery Diagnostic Collection ====================
# cluster_experiement.sh's log-fetch phase already pulled every shard's server
# log into $LOCAL_WORK_DIR/runtime/Shard{s}_merged/ (the grep whitelist now
# includes [Shard-Recovery] lines). This assembles a self-contained diagnostic
# report from those LOCAL files — no manual SSH to target nodes required.
collect_recovery_debug() {
    set +e
    local rt="${LOCAL_WORK_DIR}/runtime"
    local report="${DEBUG_DIR}/recovery_debug.txt"
    mkdir -p "${DEBUG_DIR}"

    # Expand target shards the same way cluster_experiement.sh does
    # (a single positive integer N => shards 1..N; comma list taken literally).
    local _dbg_shards="" _raw="${FAULT_INJECT_SHARDS:-1}" _s
    if [[ "${_raw}" =~ ^[1-9][0-9]*$ ]]; then
        for ((_s=1; _s<=_raw; _s++)); do _dbg_shards="${_dbg_shards} ${_s}"; done
    else
        _dbg_shards="$(echo "${_raw}" | tr ',' ' ')"
    fi

    {
        echo "======================================================================"
        echo "  EC Shard Recovery — Diagnostic Report  ($(date '+%F %T'))"
        echo "======================================================================"

        echo ""
        echo "---- [1] BLOCK_COMMITTED per shard (recovered shard must be >0) ----"
        # Only the shards the narrowed fetch actually pulled have a merged dir.
        local s blk _fetched
        if [ -n "${LOG_FETCH_SHARDS:-}" ]; then
            _fetched="$(echo "${LOG_FETCH_SHARDS}" | tr ',' ' ')"
        else
            _fetched="$(seq 1 "${SHARDS}")"
        fi
        echo "  (fetched shards: ${_fetched// /,}  nodes: ${LOG_FETCH_NODES:-leader (s-1)%N})"
        for s in ${_fetched}; do
            blk=$(grep -c "BLOCK_COMMITTED" "${rt}/Shard${s}_merged/server_raw.log" 2>/dev/null || true)
            blk=${blk:-0}
            echo "  Shard${s}: BLOCK_COMMITTED = ${blk}"
        done

        echo ""
        echo "---- [2] [Shard-Recovery] reconstruction trace ----"
        for s in ${_dbg_shards}; do
            local f="${rt}/Shard${s}_merged/server.log"
            if [ -f "${f}" ]; then
                local n
                n=$(grep -c "Shard-Recovery" "${f}" 2>/dev/null || true)
                echo "  Shard${s}: ${n:-0} [Shard-Recovery] lines"
                # Cap the inline dump. A full EC reconstruction emits ~5 lines per
                # block per node (Got chunk x4 + decoded x1), i.e. ~5 x N_blocks x
                # N_nodes lines -- hundreds of thousands for a real recovery. The
                # tee() at the end of this block used to push ALL of it to stdout.
                grep "Shard-Recovery" "${f}" 2>/dev/null | head -20 | sed 's/^/    /'
                if [ "${n:-0}" -gt 20 ]; then
                    echo "    ... ($((n - 20)) more lines not shown; full file: ${f})"
                fi
            else
                echo "  Shard${s}: (no merged server.log — log fetch may have failed)"
            fi
        done

        echo ""
        echo "---- [3] fault_debug.log (SSH timing + client lifecycle) ----"
        if [ -f "${rt}/fault_debug.log" ]; then
            cat "${rt}/fault_debug.log" | sed 's/^/    /'
        else
            echo "  (no fault_debug.log)"
        fi

        echo ""
        echo "---- [4] fault_events.txt (DROP/RESTORE timestamps) ----"
        if [ -f "${rt}/fault_events.txt" ]; then
            cat "${rt}/fault_events.txt" | sed 's/^/    /'
        else
            echo "  (none)"
        fi

        echo ""
        echo "---- [5] per-second CSV phase distribution ----"
        local ps_csv="${RESULTS_CSV%.csv}_per_second.csv"
        if [ -f "${ps_csv}" ]; then
            echo "  rows: $(($(wc -l < "${ps_csv}") - 1))"
            awk -F, 'NR>1 && $NF != "" {print $NF}' "${ps_csv}" | sort | uniq -c | sed 's/^/  /'
        else
            echo "  (no per-second CSV)"
        fi

        echo ""
        echo "======================================================================"
    } > "${report}" 2>&1

    # The terminal gets a SUMMARY only. The [Shard-Recovery] trace is
    # O(blocks x nodes) lines; tee-ing the whole report to stdout is what flooded
    # the run. Everything is still in ${report} for offline inspection.
    echo ""
    echo "[debug] Full recovery report saved to: ${report} ($(wc -l < "${report}") lines)"
    echo "[debug] ---- summary ----"
    grep -E "^---- |Recovery complete|PARTIAL RECOVERY|discover_max_height =|BLOCK_COMMITTED =|^  Shard[0-9]+: [0-9]+ \[Shard-Recovery\]" "${report}" | head -30
    set -e
}

collect_recovery_debug

echo ""
echo "=== Shard recovery sweep done. CSV: ${RESULTS_CSV} ==="
echo "=== To annotate and plot: ==="
echo "  python3 ${CONTROLLER_DIR}/analysis/plot_fault_timeline.py ${RESULTS_CSV%.csv}_per_second.csv"
