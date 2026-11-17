#!/bin/bash
# ============================================================================
# run_5shard.sh -- the 5-shard EC-recovery experiment, in ONE command.
#
#   bash run_5shard.sh
#
# WHY A SEPARATE ENTRY POINT
#   run_shard_recovery_25x40.sh already defaults to a 5-shard kill set, but the
#   parameters that have to MOVE WITH that kill set live in several places and
#   in two files. Splitting the reasoning across files is how a run silently
#   becomes a different experiment -- which already happened once here (a
#   5-shard figure was produced while the kill set was still 1). This file
#   pins every parameter that depends on the kill set, next to the reason.
#
# ---------------------------------------------------------------------------
# 1. THE KILL SET IS NOT FREE
# ---------------------------------------------------------------------------
#   FAULT_INJECT_SHARDS="1,6,11,16,21"
#
# A killed shard S can only rebuild if at least EC_K of its EC_K+EC_M window
# chunks are still readable:
#
#       |window(S) INTERSECT KILLSET|  <=  EC_M            (6 - 4 = 2 here)
#
# With the current server.cpp ordering -- remote_peers sorted by (node, shard),
# then rotated by rot_offset = s % ((SHARDS-1)*REPLICAS) -- the window of shard
# s is six CONSECUTIVE other shards:
#
#       window(s) = { s+2, s+3, s+4, s+5, s+6, s+7 }     (cyclic mod 25)
#
# so consecutive kills are the worst case: {1,2,3,4,5} leaves
# window(6) = {8,...,13} holding three killed shards, 3 readable < 4 needed, and
# Shard6 comes up PARTIAL RECOVERY with elapsed_ms ~0 -- a silent-looking
# failure, because "elapsed_ms ~0" reads like "no data" rather than "not enough
# chunks".
#
# The overlap bound above says the kill set must be spaced at least
# EC_M + 1 = 3 apart. Spacing 3 ({1,4,7,10,13}) is exactly at the limit
# (every window loses 2 chunks, keeping 4 -- legal but with zero margin).
# Spacing 5 gives:
#
#     Shard 1 -> holders {3,4,5,6,7,8}       INTERSECT = {6}   -> 5 of 6 readable
#     Shard 6 -> holders {8,9,...,13}        INTERSECT = {11}  -> 5 of 6
#     Shard 11 -> holders {13,...,18}        INTERSECT = {16}  -> 5 of 6
#     Shard 16 -> holders {18,...,23}        INTERSECT = {21}  -> 5 of 6
#     Shard 21 -> holders {23,24,25,1,2,3}   INTERSECT = {1}   -> 5 of 6
#
# preflight-C inside run_shard_recovery_25x40.sh recomputes this from the same
# model and REFUSES to start (exit 1) on a bad set, so a mistake costs a
# message, not an experiment run.
#
# ---------------------------------------------------------------------------
# 2. OFFERED LOAD -- DO NOT RAISE IT
# ---------------------------------------------------------------------------
# TARGET_QPS_IS_PER_SHARD is hardcoded true in run_shard_recovery.sh, so the
# client's target is RECOVERY_QPS x SHARDS = 1000 x 25 = 25000 total. That is
# exactly the 100-node baseline's total, which is the only reason the two
# curves share a y-axis. Changing RECOVERY_QPS makes the figure incomparable
# with the baseline, and it is easy to do by accident: an earlier 5-shard run
# came out at 50000 and the shape was fine, so nothing looked wrong.
#
# ---------------------------------------------------------------------------
# 3. THE FAULT TIMELINE
# ---------------------------------------------------------------------------
#   DROP    @ t = trigger            iptables DROP (in+out, by port) + kill -9
#                                    + rm -rf <node>/data   [one ssh per target]
#   RESTORE @ t = trigger+silence    iptables -D, ports reachable again
#   RESTART @ t = trigger+silence+2  relaunch with -recover_from_ec=true
#
# RESTORE comes BEFORE RESTART (FAULT_INJECT_RESTORE_BEFORE_RESTART=true, set
# inside run_shard_recovery.sh). The reversed order was the original design and
# it fails: reconstruction sends get_chunk RPCs out to the other shards, and
# with the port still blackholed discover_max_height returns 0, the code takes
# the "starting fresh" branch, and the shard never comes back -- while the log
# reads like "the peers have no data". The 2s gap is margin for the iptables
# removal to take effect on all 40 nodes.
#
# Why silence is only 12s: it must cover the BLACKOUT only (processes dead,
# ports blackholed). Reconstruction runs AFTER the restart, i.e. outside this
# window. Longer silence is not free -- during the blackout the client
# accumulates, per second, one hung request per dead shard, each held for the
# full TIMEOUT_MS:
#
#       hung = (killed / 25) x 25000 x min(silence, TIMEOUT_MS)
#
# At 5 shards and silence=12 that is 5000/s. Every extra second of silence is
# another 5000 requests held for a shard the client already knows is down --
# contamination, not fault.
#
# ---------------------------------------------------------------------------
# 4. THE TAIL AFTER RESTART
# ---------------------------------------------------------------------------
# The observation window must cover TWO SERIAL things, and with 5 shards both
# are longer than in the single-shard case:
#
#   (a) EC reconstruction. 40 replicas per shard x 5 shards fetch K+M chunks
#       each, so the chunk holders take 5x the single-shard load. Measured
#       single-shard: 2.3s. Expect 5-12s here.
#
#   (b) Leader election. Seed node 10s, the other 39 nodes 20s, randomised by
#       braft to [T, 2T). This is the DOMINANT term -- a single-shard run
#       measured node.cpp "start," -> "pre_vote" = 10.7s.
#
# Worst case ~52s after t=24. The script's auto minimum is
# warmup+trigger+silence+15+10 = 57s total, i.e. only 33s of tail, which is not
# enough. Pin DURATION_SEC so the tail is explicit.
#
# ---------------------------------------------------------------------------
# 5. WHAT IS DELIBERATELY *NOT* CHANGED
# ---------------------------------------------------------------------------
# ELECTION_TIMEOUT_MS stays at 20000 for the non-seed nodes. It is what makes
# post-restart recovery take tens of seconds, so lowering it would shorten the
# measured outage -- but it is also a correctness parameter (too small and 40
# freshly restarted nodes hold split votes and the shard never elects).
# Shortening the outage by weakening this is a different experiment; if you
# want it, change it explicitly and say so in the figure caption.
# ============================================================================
set -u
cd "$(dirname "$0")" || exit 1

RUNNER="./run_shard_recovery_25x40.sh"
[ -f "${RUNNER}" ] || { echo "[5shard] ${RUNNER} not found next to this script"; exit 1; }

# --- kill set: 5 evenly spaced shards, 1 killed holder per window -----------
export FAULT_INJECT_SHARDS="1,6,11,16,21"

# --- offered load: same per-shard rate as the baseline, so same y-axis -------
export RECOVERY_QPS="${RECOVERY_QPS:-1000}"

# --- fault timeline ---------------------------------------------------------
export FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}"
export FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-12}"

# --- per-RPC timeout: bounds the hung-request backlog at 5000 x 3s = 15000 ---
export TIMEOUT_MS="${TIMEOUT_MS:-3000}"

# --- observation window: 100s total = warmup 10 + 90 measured -----------------
# t=24 restart + ~52s worst case recovery-and-election = t~76, leaving ~24s of
# steady post-recovery observation to confirm the shard actually stayed up.
export DURATION_SEC="${DURATION_SEC:-100}"

# --- logs: all 25 shards, leader replica each -------------------------------
# All 25, not just the 5 killed: the 20 survivors are the CONTROL, and a control
# that was not collected is not a control. One replica per shard is the leader
# ((s-1) % 40), which is where E2E-Latency is logged (server.cpp:902 "leader
# only"), so nothing is lost -- ~25 logs instead of ~1000.
export LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS:-}"
export LOG_FETCH_NODES="${LOG_FETCH_NODES:-}"

echo "=============================================================="
echo " 5-SHARD EC RECOVERY"
echo "--------------------------------------------------------------"
echo " kill set   [${FAULT_INJECT_SHARDS}]  of 25 shards"
echo " topology   25 shards x 40 replicas = 1000 nodes, LAN, EC K=4 M=2"
echo " offered    ${RECOVERY_QPS}/shard x 25 = $(( RECOVERY_QPS * 25 )) QPS"
echo " timeline   DROP@t=${FAULT_INJECT_TRIGGER_SEC}   RESTORE@t=$(( FAULT_INJECT_TRIGGER_SEC + FAULT_INJECT_SILENCE_SEC ))   RESTART@t=$(( FAULT_INJECT_TRIGGER_SEC + FAULT_INJECT_SILENCE_SEC + 2 ))"
echo " timeout    ${TIMEOUT_MS}ms   (hung backlog ~ $(( 5 * RECOVERY_QPS * TIMEOUT_MS / 1000 )) requests)"
echo " duration   ${DURATION_SEC}s  (warmup 10 + $(( DURATION_SEC - 10 ))s measured)"
echo "=============================================================="
echo

exec bash "${RUNNER}"
