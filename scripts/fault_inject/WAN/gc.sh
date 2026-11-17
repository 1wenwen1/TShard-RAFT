#!/bin/bash
# ============================================================================
# gc.sh — GO + COLLECT for the shard-recovery experiment, in ONE command.
#
# WHY THIS FILE EXISTS
#   The run-and-collect sequence used to be handed over as a multi-line block to
#   paste into the terminal. Multi-line pastes get mangled (bracketed paste
#   reflow, overlapping lines), which cost a whole experiment run. A script file
#   cannot be mangled: it is transferred once and then just runs.
#
# USAGE
#   bash gc.sh          start the sampler, run the experiment, then report
#   bash gc.sh show     report only (use this if the run is already going or done)
#
# The sampler is started with setsid so it is in its own session and cannot be
# taken down by the runner's own cleanup phases (pkill/iptables sweeps).
# ============================================================================
set -u
cd "$(dirname "$0")" || exit 1

RT="${RT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/runtime}"
L="${RT}/health_monitor.log"
MODE="${1:-run}"

start_sampler() {
    pkill -f '[b]ash hm.sh' 2>/dev/null
    sleep 1
    rm -f "${L}"
    setsid nohup bash hm.sh "${RT}" 2 >/dev/null 2>&1 < /dev/null &
    sleep 1
    local p
    p="$(pgrep -af '[b]ash hm.sh' | head -1)"
    if [ -n "${p}" ]; then
        echo "[go] sampler running: ${p}"
    else
        echo "[go] WARNING: sampler did not start -- health_monitor.log will be missing"
    fi
}

run_experiment() {
    echo "[go] starting run_shard_recovery_25x40.sh (this takes minutes)..."
    bash run_shard_recovery_25x40.sh > /tmp/run.log 2>&1
    echo "[go] experiment finished, exit=$?  (log: /tmp/run.log)"
}

report() {
    echo "===== 1. sampler ====="
    if [ -f "${L}" ]; then
        echo "lines=$(wc -l < "${L}")"
        head -2 "${L}"
        echo "  ..."
        tail -2 "${L}"
    else
        echo "MISSING -- the sampler never produced a file"
        pkill -f '[b]ash hm.sh' 2>/dev/null
        echo "  (no sampler is running either: $(pgrep -c -f '[b]ash hm.sh' 2>/dev/null || echo 0))"
    fi

    echo "===== 2. every 4th sample (~8s granularity) ====="
    [ -f "${L}" ] && awk 'NR%4==1' "${L}" | head -18

    echo "===== 3. loadavg (1-min column) min/max ====="
    [ -f "${L}" ] && awk '{for(i=1;i<=NF;i++) if($i ~ /^loadavg=/){split($i,a,"=");print a[2]}}' "${L}" \
        | sort -n | awk 'NR==1{m=$1} {M=$1} END{if(m==""){print "no data"}else{print "min="m"  max="M}}'

    echo "===== 4. Shard1 height multiplicity (expect only 1 and 2) ====="
    local SR="${RT}/Shard1_merged/server_raw.log"
    if [ -f "${SR}" ]; then
        grep -o 'BLOCK_COMMITTED shard=Shard1 height=[0-9]*' "${SR}" | grep -o '[0-9]*$' \
            | sort -n | uniq -c | awk '{print $1}' | sort -n | uniq -c | tr '\n' ' '
        echo
    else
        echo "no Shard1_merged/server_raw.log"
    fi

    echo "===== 5. seconds with TPS=0 ====="
    local PS
    PS="$(ls -t "${RT}"/*per_second*.csv 2>/dev/null | head -1)"
    if [ -n "${PS}" ]; then
        echo "csv=${PS##*/}"
        awk -F, 'NR>1 && $3==0 {printf "t=%s ", $1}' "${PS}" | head -c 240
        echo
    else
        echo "no per-second csv under ${RT}"
    fi
}

case "${MODE}" in
    show) report ;;
    *)    start_sampler; run_experiment; report ;;
esac
