#!/bin/bash
# ============================================================================
# run_shard_recovery_1000.sh — 1000-node EC shard-recovery experiment
#
# Thin wrapper around run_shard_recovery.sh. It only:
#   1. sets the 1000-node parameters,
#   2. runs a pre-flight topology check (host mapping + port uniqueness),
#   3. after the run, judges whether the produced data is VALID.
#
# Step 3 exists because the EC height-collision bug can produce a run that
# LOOKS fine (shard rejoins, TPS comes back) while recovery actually
# reconstructed nothing. Never read the TPS curve without reading the gate.
#
# ---------------------------------------------------------------------------
# Topology: 5 shards x 200 replicas = 1000 nodes on 50 hosts (20 procs/host).
#   Chosen because it is the topology this repo already uses for 1000-node
#   scalability runs (the generated all_conf has 200 peers in Shard1), so it is
#   already proven to allocate without port/host collisions. Keeping 5 shards
#   means the fault still removes exactly 1 of 5 shards -- the same 20% loss as
#   the 100-node figures -- so the two curves are directly comparable.
#
# Fault: kill Shard1 (all 200 nodes) + wipe data + restart with -recover_from_ec.
#
# Network: LAN (netem OFF). With a real WAN delay the Raft apply rate falls ~20x
#   below the block production rate; ~20 blocks then share one block height, EC
#   chunks keyed by that height overwrite each other, and recovery cannot decode
#   (measured: PARTIAL RECOVERY 0/136, liberasurecode rc=-207). See the header of
#   run_shard_recovery.sh. Force WAN back with WAN_USE_TC=true WAN_DELAY_MS=100.
# ============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTROLLER_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RUNNER="${SCRIPT_DIR}/run_shard_recovery.sh"
[ -f "${RUNNER}" ] || { echo "[error] ${RUNNER} not found"; exit 1; }

# ==================== 1000-node parameters (all env-overridable) ============
export FAULT_INJECT_TOTAL_SHARDS="${FAULT_INJECT_TOTAL_SHARDS:-5}"
export FAULT_INJECT_REPLICAS="${FAULT_INJECT_REPLICAS:-200}"
SHARDS="${FAULT_INJECT_TOTAL_SHARDS}"
REPLICAS="${FAULT_INJECT_REPLICAS}"
NODES=$(( SHARDS * REPLICAS ))

# Kill exactly ONE shard -> 1/5 = 20% throughput loss, same as the 100-node
# figures. A single integer N expands to shards 1..N, so NEVER pass 5 here.
export FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-1}"

# LAN (see header). WAN_USE_TC=false also makes apply_wan_netem a no-op.
export WAN_USE_TC="${WAN_USE_TC:-false}"
export WAN_DELAY_MS="${WAN_DELAY_MS:-0}"

# EC + workload identical to the 100-node baseline so the curves overlay.
export EC_K="${EC_K:-4}"
export EC_M="${EC_M:-2}"
export ENABLE_EC="${ENABLE_EC:-true}"
export RECOVERY_QPS="${RECOVERY_QPS:-5000}"
export WARMUP_S="${WARMUP_S:-10}"
export BLOCK_INT="${BLOCK_INT:-0}"
export MAX_ITEMS="${MAX_ITEMS:-400}"

# Fault timeline. SILENCE must exceed the measured reconstruction elapsed_ms.
# 200 recovering nodes all pull from the same 6 chunk holders, so reconstruction
# here is far slower than the 100-node run -- the gate checks it afterwards.
export FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}"
export FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-90}"
export FAULT_INJECT_WIPE_DATA="${FAULT_INJECT_WIPE_DATA:-true}"

# ==================== log-fetch scope (same ENOSPC fix as 25x40) =============
# This topology has the identical 1000-node fetch blow-up (the fetch writes 2
# files per node and concatenates both again per shard, ~2x the cluster's whole
# log volume). The fix fetches ONE node per shard -- but it must be the LEADER,
# node (s-1)%NODE_PER_SHARD, because server.cpp:902 emits E2E-Latency only when
# is_leader() ("只在Leader测算") and cluster_experiement.sh:360 pins the leader to
# that index. That is what derive_runner.sh defaults to when LOG_FETCH_NODES is
# empty. All 5 shards are still fetched, so Block_TPS stays cluster-wide and the
# gate's blocks/slot can be read on a healthy shard.
export LOG_FETCH_NODES="${LOG_FETCH_NODES:-}"
export LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS:-}"

# 1000 processes and 200-replica shards need more slack than the 100-node
# defaults (60s / 15s).
export SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-300}"
export ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-45}"
export ELECTION_SEED_MS="${ELECTION_SEED_MS:-10000}"
export ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-20000}"

# Start from a clean CSV so the per-second timeline is not appended to old data.
export RESET_RESULTS=true

# ==================== host list ====================
if [ -z "${HOSTS_CSV:-}" ]; then
    for f in "${CONTROLLER_DIR}/deployment_tdx/priv_ip.txt" \
             "${CONTROLLER_DIR}/deployment/priv_ip.txt" \
             "${CONTROLLER_DIR}/priv_ip.txt"; do
        [ -s "$f" ] || continue
        HOSTS_CSV="$(sed 's/#.*//;s/[[:space:]]//g;/^$/d' "$f" | paste -sd, -)"
        echo "[auto] HOSTS_CSV from ${f} (${HOSTS_CSV//,/,} )"
        break
    done
fi
[ -z "${HOSTS_CSV:-}" ] && { echo "[error] HOSTS_CSV is empty -- export HOSTS_CSV=a,b,c,..."; exit 1; }
export HOSTS_CSV

echo "=============================================================="
echo " 1000-node EC Shard Recovery"
echo "   Shards=${SHARDS}  Replicas=${REPLICAS}  Nodes=${NODES}"
echo "   Fault : kill shard(s) [${FAULT_INJECT_SHARDS}] + wipe + EC reconstruct"
echo "   Net   : LAN (netem=${WAN_USE_TC}, delay=${WAN_DELAY_MS}ms)"
echo "   EC    : K${EC_K}+M${EC_M}   QPS=${RECOVERY_QPS}/shard   silence=${FAULT_INJECT_SILENCE_SEC}s"
echo "=============================================================="

# ==================== pre-flight: host mapping + port uniqueness ============
# Mirrors peer_host()/peer_port() in cluster_experiement.sh EXACTLY. Two details
# matter and are easy to get wrong:
#   * HOSTS is HARD-PINNED from deployment_tdx/priv_ip.txt (50 machines) and is
#     NOT expanded to one entry per node, so peer_host takes its ELSE branch
#     (host_index = (n + (s-1)*NH/SHARD_NUM) % NH), not the "one node per host"
#     branch.
#   * With 200 replicas the per-shard port windows overlap (Shard1 8100-8299,
#     Shard2 8200-8399); uniqueness then depends entirely on that rotation.
# Verified for 5x200 on 50 hosts: 1000 unique (host,port), 0 duplicates.
IFS=',' read -ra _H <<< "${HOSTS_CSV}"
NH=${#_H[@]}
[ "${NH}" -gt 0 ] || { echo "[error] empty host list"; exit 1; }
echo "[preflight] hosts=${NH}  procs/host=$(( NODES / NH ))  port range=8100-$(( 8100 + (SHARDS-1)*100 + REPLICAS - 1 ))"

declare -A _seen=()
_dups=0
for ((s=1; s<=SHARDS; s++)); do
    for ((n=0; n<REPLICAS; n++)); do
        if [ "${NH}" -ge "${NODES}" ]; then
            _hi=$(( (s-1)*REPLICAS + n ))
        else
            _hi=$(( (n + (s-1)*NH/SHARDS) % NH ))
        fi
        _key="${_H[${_hi}]}:$(( 8100 + (s-1)*100 + n ))"
        if [ -n "${_seen[${_key}]:-}" ]; then
            _dups=$(( _dups + 1 ))
            [ "${_dups}" -le 3 ] && echo "[preflight][!] duplicate ${_key}"
        fi
        _seen[${_key}]=1
    done
done
echo "[preflight] duplicate (host,port) = ${_dups}"
if [ "${_dups}" -ne 0 ]; then
    echo "[error] ${_dups} port/host collisions -- aborting before touching the cluster"
    exit 1
fi

# ==================== run ====================
rm -rf "${CONTROLLER_DIR}/runtime" 2>/dev/null || true
bash "${RUNNER}"
_run_rc=$?

# ==================== post-run result-validity gate ====================
RT="${CONTROLLER_DIR}/runtime"
echo ""
echo "=============================================================="
echo " RESULT VALIDITY GATE  (read this before trusting any number)"
echo "=============================================================="

echo "--- [1] recovery completeness: want \"Recovery complete: N/N\", no PARTIAL ---"
if [ -f "${RT}/Shard1_merged/server.log" ]; then
    grep -E "Recovery complete|PARTIAL RECOVERY|decode failed" "${RT}/Shard1_merged/server.log" | tail -3
else
    echo "  (no Shard1 server.log -- log fetch failed?)"
fi

echo "--- [2] reconstruction cost: elapsed_ms must be < silence=$(( FAULT_INJECT_SILENCE_SEC * 1000 ))ms ---"
grep -o "elapsed_ms=[0-9]*" "${RT}/Shard1_merged/server.log" 2>/dev/null | tail -2 || echo "  (none)"

echo "--- [3] blocks per height slot: MUST be ~1 (>>1 = height-collision bug) ---"
for s in $(seq 1 "${SHARDS}"); do
    _f="${RT}/Shard${s}_merged/server_raw.log"
    [ -f "${_f}" ] || continue
    _n=$(grep -c "BLOCK_COMMITTED" "${_f}" 2>/dev/null || echo 0)
    _h=$(grep "BLOCK_COMMITTED" "${_f}" 2>/dev/null | grep -o "height=[0-9]*" | sed 's/height=//' | sort -n | tail -1)
    if [ -n "${_h:-}" ] && [ "${_h}" -gt 0 ]; then
        echo "  Shard${s}: blocks=${_n}  max_height=${_h}  => $(( _n / _h )) blocks/slot"
    else
        echo "  Shard${s}: blocks=${_n}  (no height found)"
    fi
done

echo "--- [4] client liveness + throughput tail ---"
if [ -f "${RT}/client_test.log" ]; then
    echo "  MEASURE rows: $(grep -c 'MEASURE t=' "${RT}/client_test.log")"
    grep "MEASURE t=" "${RT}/client_test.log" | tail -4
else
    echo "  (no client_test.log)"
fi

echo "--- [5] netem really off (LAN) ---"
grep -m1 "netem=" "${RT}/../"*.log 2>/dev/null || echo "  (see the banner above: netem should read 'false')"

cat <<'EOF'

--------------------------------------------------------------
 HOW TO READ THE GATE
--------------------------------------------------------------
 [1] "Recovery complete: N/N" + NO "PARTIAL RECOVERY"
       -> recovery really ran. Any PARTIAL line means the shard came back with
          an incomplete state machine and the run is a failure, not a result.

 [3] "blocks/slot" must be ~1.
       -> >>1 means many blocks shared one _block_height slot, so their EC chunks
          overwrote each other and recovery fetched a mixed set. In that case
          even [1] can look plausible while the data is meaningless.
          If you see >>1, the LAN workaround did not hold at this scale: stop
          interpreting performance and fix the chunk key (per-block sequence
          instead of the shared commit slot, server.cpp:337).

 [2] elapsed_ms must stay below silence. If it does not, raise
     FAULT_INJECT_SILENCE_SEC and re-run -- otherwise RESTORE fires while the
     shard is still rebuilding and the timeline is not measuring recovery.
--------------------------------------------------------------
EOF

exit "${_run_rc}"
