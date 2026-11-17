#!/bin/bash
# ============================================================================
# hm.sh — during-run health sampler for the shard-recovery experiment
#
# WHY THIS IS A SEPARATE SCRIPT
#   Earlier revisions injected this monitor INTO cluster_experiement.sh with sed,
#   as a backgrounded subshell placed right after CLIENT_PID=$!. That produced an
#   EMPTY FILE three runs in a row: the subshell was created and truncated the
#   log, then died before its first echo. The injected context is hostile -- the
#   runner may run with set -e, peer_host/peer_port are not guaranteed to be
#   callable from a subshell forked at that point, and any failure there aborts
#   the loop body with no trace. A monitor that fails silently is worse than no
#   monitor, because it looks like "nothing happened".
#
#   So this version is NOT injected into anything. It is a standalone script that
#   finds the client by itself and depends on NO runner variable. Start it in a
#   second terminal before the run. It cannot be broken by the runner, and the
#   one thing that could go wrong (client not found) is itself written to the log.
#
# WHAT IT ANSWERS
#   The remaining open question about the ~4s zero-TPS window is whether the
#   CONTROLLER is starved of CPU (the fault-injection ssh fan-out competes with
#   the client, which runs on the same box) or whether the CLIENT is up but
#   blocked in its own retry/timeout logic. Those two need opposite fixes, and
#   only these columns separate them:
#
#     loadavg    - if this spikes during the window, the controller is starved
#     cli_vctx   - voluntary context switches; a client making progress keeps
#                  incrementing this. Flat = the client is not running.
#     cli_alive  - pgrep found the client process
#     log_last   - timestamp of the last line in client_test.log; if this stops
#                  advancing, the client itself stopped emitting
#     fails/groups - how many SubmitTx failures and for which shards, from the
#                  tail of the client log
#
#   Judgement:
#     loadavg spikes AND cli_vctx flat   -> controller CPU starvation  (move the
#                                           client to its own host)
#     loadavg normal AND cli_vctx climbs -> the client is alive and just waiting
#                                           (its own timeout / leader-rediscovery)
#
# USAGE
#   bash hm.sh [runtime_dir] [interval_s]
#   runtime_dir defaults to /root/controller_dist_core/runtime
#   Stop it with Ctrl-C; it also exits on its own once the client is gone for
#   GRACE consecutive samples.
# ============================================================================
set -u

RT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/runtime}"
INTERVAL="${2:-2}"
GRACE=15          # consecutive client_gone samples before giving up
OUT="${RT}/health_monitor.log"

mkdir -p "${RT}"
: > "${OUT}"      # truncate: one file per run

echo "hm.sh: runtime=${RT} interval=${INTERVAL}s -> ${OUT}"
echo "hm.sh: waiting for the client (pgrep -f transaction_client)..."

gone=0
while :; do
    pid="$(pgrep -f 'transaction_client' 2>/dev/null | head -1)"

    if [ -z "${pid}" ]; then
        gone=$((gone + 1))
        echo "$(date +%H:%M:%S) client_gone (${gone}/${GRACE}) loadavg=$(cut -d' ' -f1-3 /proc/loadavg)" >> "${OUT}"
        if [ "${gone}" -ge "${GRACE}" ]; then
            echo "$(date +%H:%M:%S) [hm] exit: no client for ${GRACE} samples -- run is over" >> "${OUT}"
            echo "hm.sh: client not seen for ${GRACE} samples, exiting. Log: ${OUT}"
            exit 0
        fi
        sleep "${INTERVAL}"
        continue
    fi
    gone=0

    # voluntary context switches: a client doing work keeps incrementing this.
    # /proc/<pid>/status is per-thread for the main thread, which is what we want
    # as a liveness+progress proxy.
    vctx="$(awk '/^voluntary_ctxt_switches:/{print $2; exit}' "/proc/${pid}/status" 2>/dev/null)"
    [ -n "${vctx}" ] || vctx="?"

    # tail of the client log: is it still advancing, and what is failing
    log_last="$(tail -1 "${RT}/client_test.log" 2>/dev/null | cut -c1-15)"
    [ -n "${log_last}" ] || log_last="-"
    fails="$(tail -400 "${RT}/client_test.log" 2>/dev/null | grep -c 'SubmitTx failed')"
    grp="$(tail -400 "${RT}/client_test.log" 2>/dev/null | grep -oE 'group=Shard[0-9]+' | sort -u | paste -sd, -)"
    tot="$(tail -400 "${RT}/client_test.log" 2>/dev/null | grep -oE 'count=[0-9]+' | tail -1)"

    echo "$(date +%H:%M:%S) loadavg=$(cut -d' ' -f1-3 /proc/loadavg) client_pid=${pid} cli_vctx=${vctx} log_last=${log_last} ${tot:-count=-} fail_lines=${fails} failing=[${grp%,}]" >> "${OUT}"

    sleep "${INTERVAL}"
done
