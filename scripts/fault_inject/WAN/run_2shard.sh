#!/bin/bash
# ============================================================================
# run_2shard.sh -- the 2-shard EC-recovery experiment, in ONE command.
#
#   bash run_2shard.sh
#
# Sibling of run_5shard.sh. Only the kill set and the observation window differ;
# everything else is the same experiment on purpose, so the two figures overlay.
#
# ---------------------------------------------------------------------------
# THE KILL SET: ANY PAIR IS SAFE
# ---------------------------------------------------------------------------
#   FAULT_INJECT_SHARDS="1,6"
#
# A killed shard S rebuilds only if at least EC_K of its EC_K+EC_M window chunks
# are still readable:
#
#       |window(S) INTERSECT KILLSET|  <=  EC_M            (6 - 4 = 2)
#
# window(S) is six DISTINCT shards, {S+2 ... S+7} cyclically, and it never
# contains S itself. With a kill set of two elements {S, X} the intersection can
# therefore hold at most ONE element -- X, and only if X happens to fall in that
# window. One is always <= two, so:
#
#       EVERY PAIR OF SHARDS IS EC-RECOVERABLE. There is no spacing rule.
#
# That is why this needs no equivalent of the 5-shard case's "every 3rd at
# minimum, we use every 5th" argument. preflight-C still recomputes it and
# refuses to start if the assumption breaks (e.g. if EC_K or EC_M change).
#
# Why {1,6} rather than {1,2}: both are equally safe (both leave 5 or 6 readable
# chunks), but {1,6} reuses the first two elements of the 5-shard set, so the
# 2-shard and 5-shard figures share two common victims and can be compared
# directly. The choice is otherwise free.
#
# ---------------------------------------------------------------------------
# OFFERED LOAD -- unchanged, so the y-axis stays comparable
# ---------------------------------------------------------------------------
# RECOVERY_QPS x SHARDS = 1000 x 25 = 25000 total, the same as the baseline.
# Two dead shards remove 2/25 = 8%, so the expected post-fault level is 23000.
# That is the pair of numbers to draw on the figure:
#       --refline "23000,25000"
#
# ---------------------------------------------------------------------------
# TIMELINE -- unchanged
# ---------------------------------------------------------------------------
#   DROP    @ t=trigger          iptables DROP (in+out) + kill -9 + rm -rf data
#   RESTORE @ t=trigger+silence  iptables -D, ports reachable again
#   RESTART @ t=trigger+silence+2  relaunch with -recover_from_ec=true
#
# RESTORE before RESTART because reconstruction has to send get_chunk RPCs out
# to the other shards; with the port still blackholed discover_max_height
# returns 0 and the code takes the "starting fresh" branch. silence=12 covers the
# blackout only -- reconstruction happens after the restart, outside the window.
#
# ---------------------------------------------------------------------------
# OBSERVATION WINDOW -- shorter than the 5-shard run, and why
# ---------------------------------------------------------------------------
# The tail must cover two SERIAL things:
#   (a) EC reconstruction. 40 replicas per shard x 2 shards = 80 nodes fetching
#       K+M chunks each -- about 2x the single-shard load. Measured single-shard:
#       2.3s, so expect ~5s here.
#   (b) Leader election. Seed node 10s, the other 39 nodes 20s, randomised by
#       braft to [T, 2T). Dominant term; single-shard runs measured
#       start, -> pre_vote = 10.7s.
# Worst case ~25s after t=24, so 90s total leaves ~46s of steady post-recovery
# observation. The 5-shard sibling uses 100s because its reconstruction is
# latency-bound and takes far longer; 2 shards do not need that.
#
# NOTE: at 5 shards the reconstruction never finished -- 200 nodes fetching
# chunk-by-chunk through a strictly serial per-block loop saturated the holders,
# and 89s was not enough to complete 100 blocks. At 2 shards the load is 2/5 of
# that, which is why this one is expected to complete. If it does not, section
# [1] of the post-run gate prints the last Progress line it reached.
# ============================================================================
set -u
cd "$(dirname "$0")" || exit 1

RUNNER="./run_shard_recovery_25x40.sh"
[ -f "${RUNNER}" ] || { echo "[2shard] ${RUNNER} not found next to this script"; exit 1; }

# --- kill set: 2 shards. Any pair is EC-safe (see the header). --------------
export FAULT_INJECT_SHARDS="1,6"

# --- offered load: identical to the baseline, so the y-axis is comparable ----
export RECOVERY_QPS="${RECOVERY_QPS:-1000}"

# --- fault timeline ---------------------------------------------------------
export FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}"
export FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-12}"

# --- per-RPC timeout: bounds the hung backlog at 2 x 1000/s x 3s = 6000 ------
export TIMEOUT_MS="${TIMEOUT_MS:-3000}"

# --- observation window -----------------------------------------------------
export DURATION_SEC="${DURATION_SEC:-90}"

# --- logs: all 25 shards, leader replica each (the other 23 are the control) --
export LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS:-}"
export LOG_FETCH_NODES="${LOG_FETCH_NODES:-}"

KILLED=$(echo "${FAULT_INJECT_SHARDS}" | tr ',' ' ' | wc -w)
TOTAL_QPS=$(( RECOVERY_QPS * 25 ))
LEVEL=$(( TOTAL_QPS * (25 - KILLED) / 25 ))

echo "=============================================================="
echo " 2-SHARD EC RECOVERY"
echo "--------------------------------------------------------------"
echo " kill set   [${FAULT_INJECT_SHARDS}]  (${KILLED} of 25 shards)"
echo " topology   25 shards x 40 replicas = 1000 nodes, LAN, EC K=4 M=2"
echo " offered    ${RECOVERY_QPS}/shard x 25 = ${TOTAL_QPS} QPS"
echo " expected   ${LEVEL} TPS while down  (${TOTAL_QPS} x $(( 25 - KILLED ))/25)"
echo " timeline   DROP@t=${FAULT_INJECT_TRIGGER_SEC}   RESTORE@t=$(( FAULT_INJECT_TRIGGER_SEC + FAULT_INJECT_SILENCE_SEC ))   RESTART@t=$(( FAULT_INJECT_TRIGGER_SEC + FAULT_INJECT_SILENCE_SEC + 2 ))"
echo " timeout    ${TIMEOUT_MS}ms   (hung backlog ~ $(( KILLED * RECOVERY_QPS * TIMEOUT_MS / 1000 )) requests)"
echo " duration   ${DURATION_SEC}s  (warmup 10 + $(( DURATION_SEC - 10 ))s measured)"
echo "--------------------------------------------------------------"
echo " plot with:  --refline \"${LEVEL},${TOTAL_QPS}\""
echo "=============================================================="
echo

exec bash "${RUNNER}"
