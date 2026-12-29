#!/bin/bash
# ============================================================================
# derive_runner.sh — emit a LOG-FETCH-NARROWED copy of cluster_experiement.sh
#
# WHY THIS EXISTS
#   cluster_experiement.sh's log-fetch phase writes TWO files per node and then
#   concatenates BOTH of them again, per shard:
#
#     ssh ... "cat server.log"            > Shard{s}_node{n}/server_raw.log   (FULL log)
#     ssh ... "grep -E <whitelist> ..."   > Shard{s}_node{n}/server_e2e.log   (filtered)
#     cat all NODE_PER_SHARD node copies  >> Shard{s}_merged/server{,_raw}.log
#
#   On a 1000-node run that is roughly TWICE the whole cluster's log volume
#   landing on the controller's filesystem. The run then dies with
#
#     /tmp/tmp.XXXX: line NNNN: echo: write error: No space left on device
#
#   That failing write is the tiny per-node marker at the END of the fetch loop
#   (cluster_experiement.sh:929). It fails because the filesystem is ALREADY
#   full — the raw logs filled it. (The /tmp/tmp.XXXX script is itself just
#   _lib.sh's copy of $RUNNER: see _lib.sh:266-267.)
#
#   Shortening DURATION_SEC is NOT a fix: the 1000 x 40 multiplier is the term
#   that fills the disk, and shortening only scales the whole thing down.
#
# ★ WHICH REPLICA TO FETCH — THE ONE THING THAT IS NOT OBVIOUS
#   "One replica per shard" is NOT "replica index 0 for every shard". The
#   server-side metrics are not logged by every replica:
#
#     server.cpp:902-903   // [关键修复: 只在Leader测算]
#                          if (is_leader() && tx.has_start_timestamp_us()) {
#
#   E2E-Latency is emitted by the LEADER ONLY. And the leader is fixed by
#   construction, not by election:
#
#     cluster_experiement.sh:360   leader_node=$(((s - 1) % NODE_PER_SHARD))
#     cluster_experiement.sh:362   cli transfer_leader --group=Shard{s} --peer=<that node>
#
#   (the same index is the election seed at :315, so it also wins an ordinary
#   election). Therefore shard s's metrics live on node (s-1)%N.
#
#   A first attempt fetched node 0 of every shard and produced a run where
#   "Shard1 matched 50297 E2E lines" and "Shards 2..6 matched 0" — because only
#   Shard1's leader IS node 0. Hence LOG_FETCH_NODES defaults to (s-1)%N.
#
# HOW THE PATCH IS APPLIED — GUARDS, NOT LOOP REWRITES
#   The obvious approach (rewrite the two loop headers) is fragile: the fetch
#   and merge loops both contain `for ((n=0; n<NODE_PER_SHARD; n++)); do`, they
#   differ only in indentation, and the controller's cluster_experiement.sh is
#   not the same length as any local copy. A first attempt at that silently
#   inverted the loop nesting and evaluated `(s-1)` before `s` existed.
#
#   So this script does NOT touch any loop header. It inserts a 4-line guard as
#   the first statement of each loop body:
#
#       _lf_s=" ${LOG_FETCH_SHARDS//,/ } "; [ -n "${_lf_s// /}" ] || _lf_s=" $(seq -s' ' 1 $SHARD_NUM) "
#       case "${_lf_s}" in *" ${s} "*) ;; *) continue ;; esac
#       _lf_n=" ${LOG_FETCH_NODES//,/ } "; [ -n "${_lf_n// /}" ] || _lf_n=" $(( (s - 1) % NODE_PER_SHARD )) "
#       case "${_lf_n}" in *" ${n} "*) ;; *) continue ;; esac
#
#   Both lists are normalised to a SPACE-delimited form wrapped in spaces, so a
#   comma list and a `seq` string match identically. (A first cut matched
#   ",${s}," against an unnormalised list and silently selected nothing when the
#   list came from `seq`, i.e. silently fetched zero logs.)
#
#   The loops still walk all 1000 (s,n) pairs; 994 of them `continue` before any
#   ssh/mkdir happens, so the cost is a shell comparison. Empty LOG_FETCH_SHARDS
#   means every shard; empty LOG_FETCH_NODES means the per-shard leader.
#
# WHAT IS LOSSY AND WHAT IS NOT
#     * Block_TPS  — append_csv.py dedups BLOCK_COMMITTED by (shard,height)
#                    (append_csv.py:412 "dedup_block_count"), so extra replica
#                    copies of a shard collapse anyway.
#     * Latency    — comes from the leader and only the leader, so fetching the
#                    leader loses NOTHING; fetching anyone else loses everything.
#     * EC-Stats / Raft-Stats — per-node. A follower's numbers are a different
#                    sample of the same quantity; add nodes to LOG_FETCH_NODES
#                    (comma list) if you want more of those samples.
#   Narrowing LOG_FETCH_SHARDS costs cluster-wide Block_TPS. Leaving it empty
#   (all shards) costs nothing but disk.
#
# WHY A COPY AND NOT AN EDIT
#   cluster_experiement.sh is NEVER modified by this script. _lib.sh already
#   works this way — it copies $RUNNER to a mktemp file and seds the topology
#   variables into it (SHARD_NUM=, NODE_PER_SHARD=, HOSTS=(...)). This script
#   simply hands it a $RUNNER that is already correct. The copy is rebuilt from
#   the original on every run, so it cannot drift, and every anchor below is
#   content-based; if one stops matching this script ABORTS rather than emitting
#   a half-patched runner.
#
# USAGE
#   SRC=<orig> DST=<out> LOG_FETCH_SHARDS=1,2,3,4,5,6 LOG_FETCH_NODES=0,1 \
#       bash derive_runner.sh
#   run_shard_recovery.sh calls this automatically; you should not need to.
# ============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTROLLER_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

SRC="${SRC:-${CONTROLLER_DIR}/cluster_experiement.sh}"
DST="${DST:-${SCRIPT_DIR}/.derived/cluster_experiement.sh}"
LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS:-}"
LOG_FETCH_NODES="${LOG_FETCH_NODES:-}"

[ -f "${SRC}" ] || { echo "[derive][error] source not found: ${SRC}"; exit 1; }

mkdir -p "$(dirname "${DST}")"
cp -f "${SRC}" "${DST}"

# ---- content anchors (never line numbers: the controller's copy of this file
# ---- is not the same length as any local one) ------------------------------
_start=$(grep -n '^echo "\[logs\] Fetching E2E-Latency' "${DST}" 2>/dev/null | head -1 | cut -d: -f1)
_end=$(grep -n '^echo "\[logs\] done ok='                "${DST}" 2>/dev/null | head -1 | cut -d: -f1)
[ -n "${_end}" ] || _end=$(grep -n '^_restore_tc_after_logs' "${DST}" 2>/dev/null | head -1 | cut -d: -f1)

if [ -z "${_start}" ] || [ -z "${_end}" ] || [ "${_end}" -le "${_start}" ]; then
    echo "[derive][error] cannot bound the fetch block in ${SRC}"
    echo "                (anchors: 'echo \"[logs] Fetching E2E-Latency' / 'echo \"[logs] done ok=')"
    echo "                Refusing to emit a runner that was not actually narrowed."
    exit 1
fi

_ln_A=$(awk -v f="${_start}" 'NR>=f && /for \(\(s=1; s<=SHARD_NUM; s\+\+\)\); do/ {print NR; exit}' "${DST}")
_ln_m=$(awk -v f="${_start}" 'NR>=f && /rm -rf "\$\{_tmp_logdir\}"/                     {print NR; exit}' "${DST}")
_ln_B=$(awk -v f="${_ln_m:-999999}" 'NR>=f && /for \(\(n=0; n<NODE_PER_SHARD; n\+\+\)\); do/ {print NR; exit}' "${DST}")
_ln_p=$(awk -v f="${_ln_m:-999999}" 'NR>=f && /echo "\[logs\] Shard\$\{s\} merged lines=/  {print NR; exit}' "${DST}")

for _a in _ln_A:${_ln_A:-} _ln_m:${_ln_m:-} _ln_B:${_ln_B:-} _ln_p:${_ln_p:-}; do
    case "${_a#*:}" in ''|*[!0-9]*)
        echo "[derive][error] anchor not found: ${_a%%:*} — the fetch block changed shape."
        echo "                start=${_start} end=${_end}"
        exit 1 ;;
    esac
done
if [ "${_ln_A}" -ge "${_ln_m}" ] || [ "${_ln_m}" -ge "${_ln_B}" ] || [ "${_ln_B}" -ge "${_ln_p}" ]; then
    echo "[derive][error] anchors are out of order: A=${_ln_A} m=${_ln_m} B=${_ln_B} p=${_ln_p}"
    exit 1
fi

# ---- the texts to insert (single-quoted: $VAR must stay literal) -----------
_g1="        _lf_s=\" \${LOG_FETCH_SHARDS//,/ } \"; [ -n \"\${_lf_s// /}\" ] || _lf_s=\" \$(seq -s' ' 1 \$SHARD_NUM) \""
_g2='        case "${_lf_s}" in *" ${s} "*) ;; *) continue ;; esac'
_g3="        _lf_n=\" \${LOG_FETCH_NODES//,/ } \"; [ -n \"\${_lf_n// /}\" ] || _lf_n=\" \$(( (s - 1) % NODE_PER_SHARD )) \""
_g4='        case "${_lf_n}" in *" ${n} "*) ;; *) continue ;; esac'
_purge="    rm -rf \"\${LOCAL_WORK_DIR}/runtime/Shard\${s}_node\"* 2>/dev/null || true   # [derived] free this shard node dirs"

# ---- one pass, guards into both loops and the purge after the merge echo ----
awk -v a="${_ln_A}" -v b="${_ln_B}" -v p="${_ln_p}" \
    -v g1="${_g1}" -v g2="${_g2}" -v g3="${_g3}" -v g4="${_g4}" -v pg="${_purge}" '
    { print }
    NR==a { print g1; print g2; print g3; print g4 }
    NR==b { print g1; print g2; print g3; print g4 }
    NR==p { print pg }
' "${DST}" > "${DST}.tmp" && mv -f "${DST}.tmp" "${DST}" || {
    echo "[derive][error] awk patch pass failed"; exit 1; }

# ---- widen the log-fetch whitelist ----------------------------------------
# cluster_experiement.sh's fetch greps each remote log through a whitelist. The
# single most diagnostic line of the whole recovery path does NOT match it:
#     erasure_coder.cpp:75  decode] liberasurecode decode failed, rc=-207
# so it was silently dropped from every merged server.log -- a run whose recovery
# died inside the decoder looked exactly like one that died with no stated
# reason, and that cost a whole round trip to notice. Same for the holder-side
# records: the whitelist carries "GetChunk" with a capital G while the code logs
# "get_chunk".
# server_raw.log is unfiltered so nothing is lost permanently, but the filtered
# file is the one that gets read first, and it should not lie by omission.
_wl_ln=$(grep -n "grep -E 'E2E-Latency|BLOCK_COMMITTED" "${DST}" 2>/dev/null | head -1 | cut -d: -f1)
if [ -n "${_wl_ln}" ]; then
    sed -i "${_wl_ln}s#|reconstruct_block'#|reconstruct_block|Shard-Recovery|liberasurecode|get_chunk|store_chunk|StoreChunk|EC Distribution Failed'#" "${DST}"
    if grep -q 'liberasurecode' "${DST}"; then
        echo "[derive] widened log whitelist (line ${_wl_ln}): +Shard-Recovery|liberasurecode|get_chunk|store_chunk|StoreChunk|EC Distribution Failed"
    else
        echo "[derive][warn] whitelist anchor matched but the substitution did not land"
    fi
else
    echo "[derive][warn] log-fetch whitelist anchor not found -- merged server.log will stay"
    echo "               blind to 'liberasurecode decode failed, rc='. Read server_raw.log instead."
fi

# ---- anchor the fault-injection pkill on the PORT, and STOP IT KILLING ITSELF
# The DROP phase kills a target node with
#     pkill -9 -f "transaction_server.*-group=ShardN "
# Two separate defects in that one line, and the FIRST one is not cosmetic:
#
# (1) THE PATTERN MATCHES THE SHELL THAT RUNS IT. All the ops are sent as ONE
#     ssh command string, so the remote `bash -c` process carries that whole
#     text -- including the literal pattern -- in ITS OWN cmdline. `pkill -f`
#     matches any process whose FULL cmdline matches, so pkill -9 reaches its
#     own parent shell and kills it a moment before the commands that FOLLOW
#     the pkill in that same string get to run. The wipe is the command right
#     after the pkill, so THE WIPE NEVER RUNS. The server itself still dies
#     (it matches the pattern too), so the port frees up and the restart looks
#     healthy -- the failure is completely silent.
#     Measured consequence (25 shards x 40 replicas, silence=12s, wipe=true):
#         server_raw.log: node ... init, term: 2 last_log_id: (index=3294,term=2)
#     i.e. the node came back with BOTH its raft log and its snapshot intact
#     (on_snapshot_load=1). The EC replay then applied 1..3293 on top of live
#     raft state, and when the node later won an election braft committed the
#     surviving log suffix [1562..3294] on top AGAIN. Every height in
#     [1562..3292] got BLOCK_COMMITTED three times, and all three carried an
#     IDENTICAL block-header ts -- the same block re-applied, not a collision.
#     The bracket trick is the standard fix: the regex [t]ransaction_server
#     matches the "transaction_server" in the SERVER's cmdline, while the
#     shell's own cmdline contains the literal "[t]ransaction_server", which
#     that regex does not match. The shell survives, so the wipe runs.
#
# (2) THE ANCHOR IS FRAGILE. -group=ShardN is only disambiguated by the trailing
#     space ("Shard1 " cannot match "Shard14 "), and every server cmdline embeds
#     -all_conf, which names ALL shards. -port= is unique per node and cannot
#     collide across shards.
#
# NOTE: match only UNCOMMENTED lines. The controller's cluster_experiement.sh is
# longer than my local reference copy and carries a commented-out copy of this
# pkill at an earlier line -- a `head -1` match patches the comment and silently
# changes nothing. The `^[^#]*` anchor skips comments and keeps working if the
# two copies drift further apart.
sed -i '/^[^#]*pkill -9 -f .*transaction_server\.\*-group=/ s#transaction_server\.\*-group=\${_sh} #[t]ransaction_server.*-port=\${_p} #' "${DST}"
if grep -q '\[t\]ransaction_server\.\*-port=' "${DST}"; then
    echo "[derive] pkill retargeted to -port= AND bracketed (self-kill fix) on live line(s): $(grep -n '\[t\]transaction_server\.\*-port=' "${DST}" | cut -d: -f1 | tr '\n' ' ')"
else
    echo "[derive][warn] no LIVE pkill line matched -- the DROP phase may still kill its own shell,"
    echo "               in which case the wipe silently never runs. check:"
    echo "               grep -nE '^[^#]*pkill' <the runner actually in use>"
fi

# ---- make the wipe's success OBSERVABLE ------------------------------------
# With the pkill fixed the wipe should run. But the remote command string ends in
# "echo ok", whose exit status is 0 no matter what ran before it, so the DROP
# phase reports OK even when the wipe was a no-op -- which is exactly how the
# failure above stayed invisible. Replace that terminator with a real check so a
# silent wipe failure shows up in the run log as DATA_STILL_PRESENT.
_n_wipe_chk=$(grep -c '^[[:space:]]*echo ok" 2>/dev/null' "${DST}")
if [ "${_n_wipe_chk}" -eq 1 ]; then
    sed -i 's#^\([[:space:]]*\)echo ok" 2>/dev/null#\1if [ -e "${WORK_DIR}/runtime/${_sh}_node${_nn}/data" ]; then echo DATA_STILL_PRESENT; else echo ok; fi" 2>/dev/null#' "${DST}"
    if grep -q 'DATA_STILL_PRESENT' "${DST}"; then
        echo "[derive] DROP phase now prints DATA_STILL_PRESENT when the wipe did not take"
    else
        echo "[derive][warn] wipe verification did not land -- it stays unverified"
    fi
else
    echo "[derive][warn] expected 1 uncommented 'echo ok\" 2>/dev/null' anchor, found ${_n_wipe_chk}"
    echo "               wipe stays unverified; check: grep -n 'echo ok' <the runner actually in use>"
fi

# ---- make TIMEOUT_MS overridable -------------------------------------------
# cluster_experiement.sh ends its config block with an UNCONDITIONAL
#     TIMEOUT_MS=20000
# and hands it straight to the client as -timeout_ms="${TIMEOUT_MS}". Because the
# assignment is unconditional, an `export TIMEOUT_MS=3000` from the caller is
# silently overwritten -- so every run has used a 20s per-RPC timeout no matter
# what the wrapper asked for.
#
# Why 20s is the wrong value here: with shard s dead and the client offering
# 25000 QPS over 25 shards, s absorbs 1000 req/s, and each of those hangs for the
# full timeout. The steady-state backlog is therefore 1000/s * timeout:
#     timeout = 20s  -> 20000 requests stuck in the client (measured: InFlight 20593)
#     timeout = 3s   ->  3000 requests
# Nothing about the fault changes between those two; only how much of the
# client's state is held hostage by a shard that is known to be down. It also
# stretches every leader-rediscovery window for that shard by the same factor.
# Rewriting it as "${TIMEOUT_MS:-20000}" keeps the original default when nothing
# is exported and lets the wrapper choose otherwise.
_n_tmo=$(grep -c '^TIMEOUT_MS=20000\b' "${DST}")
if [ "${_n_tmo}" -eq 1 ]; then
    sed -i 's#^\(TIMEOUT_MS=\)20000\b#\1"${TIMEOUT_MS:-20000}"#' "${DST}"
    if grep -q '^TIMEOUT_MS="\${TIMEOUT_MS:-20000}"' "${DST}"; then
        echo "[derive] TIMEOUT_MS is now overridable (default 20000); the wrapper can set e.g. 3000"
    else
        echo "[derive][warn] TIMEOUT_MS rewrite did not land"
    fi
else
    echo "[derive][warn] expected exactly 1 unconditional 'TIMEOUT_MS=20000', found ${_n_tmo}"
    echo "               the client timeout stays pinned at the script's value."
    echo "               check: grep -n '^TIMEOUT_MS=' <the runner actually in use>"
fi

# ---- inject a DURING-RUN health monitor ------------------------------------
# Post-hoc forensics on this experiment keep being invalidated: the run ends, the
# next run's clean phase does `mv runtime runtime.prev; rm -rf runtime` on every
# host, and the window we wanted to inspect is gone. That is exactly how a whole
# session got spent on a 4-shard outage that could no longer be measured.
# So sample it while it happens: one line every 5s recording which shards have an
# UNREACHABLE pinned leader (node (s-1)%N, the node transfer_leader pins and the
# client targets) and which shards the client is currently failing on. A shard
# that shows up as unreachable for many consecutive samples is the outage; the
# first sample it appears in is the instant it started.
# ---- during-run health monitor: NOT injected any more -----------------------
# Earlier revisions injected a backgrounded sampler into the runner with sed,
# placed right after CLIENT_PID=$!. It produced an EMPTY FILE three runs in a
# row: the subshell was created and truncated the log, then died before its
# first echo. That injected context is hostile -- the runner may run with set -e,
# and peer_host/peer_port are not guaranteed to be callable from a subshell
# forked at that point -- so any failure aborted the loop body with no trace. A
# monitor that fails silently is worse than no monitor, because it looks like
# "nothing happened", and that cost three round trips.
#
# The sampler is now a STANDALONE script, hm.sh, started separately:
#     bash hm.sh /root/controller_dist_core/runtime &
# It finds the client with pgrep and depends on NO runner variable, so nothing
# in the runner can break it, and its own failure mode (client not found) is
# written to the log rather than being silent.
echo "[derive] during-run health monitor is NOT injected -- run hm.sh separately (see its header)"

# ---- deprioritise the per-target ssh fan-out (the CAP is gone, and why) -----
# DROP / RESTART / RESTORE / stale-cleanup each fork ONE ssh PER TARGET PROCESS
# at once, and the client runs on the SAME controller. `nice -n 19` yields CPU
# to the client without changing how long a phase takes, costs nothing and
# carries no risk, so it stays.
#
# THE CONCURRENCY CAP THAT USED TO LIVE HERE IS REMOVED. It was added for the
# theory that the ssh fan-out starved the client of CPU. That theory was later
# disproved: the zero-throughput window was the client's own busy-wait in
# pace_advance(), which burned about 12.5 cores by itself (see the comment
# there -- the controller's loadavg settled at 12.4, matching that arithmetic).
# With the motivation gone the cap was pure liability, and it had two defects
# that a `set -euo pipefail` script cannot absorb:
#
#   1. `wait "${arr[0]}"` was UNGUARDED. `wait <pid>` returns 127 once the pid is
#      no longer a known job, and under `set -e` that aborts the whole runner.
#      The cap fires when the pid array reaches 64, by which point the first ssh
#      of the batch has often already finished and been reaped -- so the very
#      first firing could kill the script.
#      Measured signature: fault_debug.log ends at "RESTART start: N targets"
#      with no per-host completion lines, the client is left orphaned and
#      running, and every later phase -- including the log fetch -- never runs,
#      so the validity gate reports "(no server_raw.log)" for every shard.
#   2. It shifted pids OUT of the array after waiting, so the loop's own
#      `_wait_pids "$label" "${arr[@]}"` no longer covered every target.
#      Observed directly in the log: "RESTORE: all 63 subshells done" on a run
#      with 80 targets -- a 17-pid shortfall, exactly the number of firings.
#
# Both defects are invisible below the cap, which is why the 1-shard run (40
# targets) was unaffected and 2 shards (80) and 5 shards (200) were not.
sed -i 's#timeout --foreground \([0-9][0-9]*\) ssh#nice -n 19 timeout --foreground \1 ssh#g' "${DST}"
echo "[derive] nice -n 19 applied to $(grep -c 'nice -n 19 timeout --foreground' "${DST}") ssh invocation(s)"
echo "[derive] ssh concurrency cap REMOVED (unguarded wait under set -e aborted the runner)"
if grep -q 'FAULT_INJECT_SSH_CONCURRENCY' "${DST}"; then
    echo "[derive][warn] a throttle line is still present -- inspect: grep -n FAULT_INJECT_SSH_CONCURRENCY <the runner>"
fi

# ---- verify ----------------------------------------------------------------
_n_guard=$(grep -c '_lf_s=' "${DST}")
if [ "${_n_guard}" -ne 2 ]; then
    echo "[derive][error] expected 2 guard blocks, found ${_n_guard}"
    exit 1
fi
if [ "$(grep -c '\[derived\] free this shard' "${DST}")" -ne 1 ]; then
    echo "[derive][error] per-shard purge line was not inserted"
    exit 1
fi
if ! bash -n "${DST}" 2>/dev/null; then
    echo "[derive][error] the derived runner does not parse:"
    bash -n "${DST}" || true
    exit 1
fi

# ---- report ----------------------------------------------------------------
if [ -n "${LOG_FETCH_SHARDS}" ]; then _scope="shards=[${LOG_FETCH_SHARDS}]"
else                                  _scope="shards=ALL (1..\$SHARD_NUM)"; fi
if [ -n "${LOG_FETCH_NODES}" ];  then _nodes="nodes=[${LOG_FETCH_NODES}]"
else                                  _nodes="nodes=leader (s-1)%NODE_PER_SHARD  <-- where E2E-Latency is logged"; fi

echo "[derive] src=${SRC} ($(wc -l < "${SRC}") lines)"
echo "[derive] fetch block lines ${_start}-${_end}: guards at ${_ln_A} and ${_ln_B}, purge at ${_ln_p}"
echo "[derive] scope: ${_scope}  x  ${_nodes}"
echo "[derive] dst=${DST}   (guard blocks=${_n_guard}, bash -n OK)"
