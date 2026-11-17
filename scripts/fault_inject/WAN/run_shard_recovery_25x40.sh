#!/bin/bash
# ============================================================================
# run_shard_recovery_25x40.sh — 25 shards x 40 replicas = 1000 nodes
#
# Thin wrapper around run_shard_recovery.sh: sets parameters, runs two
# pre-flight checks, and afterwards judges whether the data is VALID.
#
# ---------------------------------------------------------------------------
# Why 25x40 (vs the 5x200 variant):
#   * Ports are STRUCTURALLY collision-free: each shard spans
#     BASE+ (s-1)*100 + [0,40) and 40 < PORT_STRIDE(100), so the per-shard
#     windows never overlap -- unlike 5x200 where 200 > 100 makes them overlap
#     and uniqueness depends on the host-rotation formula.
#   * But: ports reach 10539 (5 digits, not exercised by any earlier run), and
#     the EC chunk window concentration is much worse (see pre-flight B).
#
# Fault: kills FIVE shards (1,2,3,4,5) so the throughput loss is 1/5 = 20%,
#   the same as the 100-node figures. Killing only ONE shard of 25 is a 4% dip
#   and is not visually presentable.
#
# Network: LAN (netem OFF). With a real WAN delay the Raft apply rate falls ~20x
#   below the block production rate, ~20 blocks share one block height, EC
#   chunks keyed by that height overwrite each other, and recovery cannot decode
#   (measured: PARTIAL RECOVERY 0/136, liberasurecode rc=-207). See the header of
#   run_shard_recovery.sh. Force WAN with WAN_USE_TC=true WAN_DELAY_MS=100.
# ============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTROLLER_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RUNNER="${SCRIPT_DIR}/run_shard_recovery.sh"
[ -f "${RUNNER}" ] || { echo "[error] ${RUNNER} not found"; exit 1; }

# ==================== 25x40 parameters (all env-overridable) ================
export FAULT_INJECT_TOTAL_SHARDS="${FAULT_INJECT_TOTAL_SHARDS:-25}"
export FAULT_INJECT_REPLICAS="${FAULT_INJECT_REPLICAS:-40}"
SHARDS="${FAULT_INJECT_TOTAL_SHARDS}"
REPLICAS="${FAULT_INJECT_REPLICAS}"
NODES=$(( SHARDS * REPLICAS ))

# Kill exactly ONE shard out of 25 -> 1/25 = 4% throughput loss.
# ---------------------------------------------------------------------------
# Why one and not five. The five-shard version (1,2,3,4,5) was measured four
# times and every run produced the same unusable shape:
#   * at t=17-34 TPS sat at 16000 = 25000 x 16/25 -> NINE shards were down, not
#     five: four untouched shards (14..17) lost their leaders at the injection
#     instant and never re-elected;
#   * after recovery TPS sat at 21000 = 25000 x 21/25 -> the plateau measures the
#     four dead shards, not the recovery;
#   * t=38..68 the client stopped submitting entirely (InFlight pinned at 37 for
#     12 straight seconds while TPS was 0 -- an open-loop client with
#     max_inflight=200000000 cannot do that unless its submission path is
#     blocked), which put a 30s zero-throughput hole in the curve against a
#     4.2-5.0s actual reconstruction (elapsed_ms).
# The stall scales with the number of unreachable addresses, so one dead shard
# leaves 24/25 of the client's targets healthy and should give the same clean
# dip-and-recover shape the 100-node runs produce.
#
# Shard1 keeps the curve directly comparable with the 100-node baseline, which
# also kills Shard1. With the cross-shard EC placement any single shard recovers
# (its six holders always live on six OTHER shards), so the choice is free.
#
# ── MULTI-SHARD KILLS: THE SET IS NOT FREE ─────────────────────────────────
# A single integer N expands to shards 1..N, so 1 means exactly {Shard1}. Never
# write 5 here meaning "one shard" -- that expands to 1,2,3,4,5.
#
# Once more than one shard is killed, WHICH shards matters, because a killed
# shard can only rebuild if at least EC_K of its KM window chunks survive:
#     |window(S) INTERSECT KILLSET| <= KM - EC_K      (here 6 - 4 = 2)
# With the current server.cpp (node,shard) order, window(s) = {s+2 .. s+7}
# cyclically, so CONSECUTIVE kills are the worst case: {1,2,3,4,5} leaves
# window(6)={8..13} holding three killed shards, 3 readable < 4 needed, and
# Shard6 degrades to PARTIAL RECOVERY.
# Evenly spaced kills are the good case -- every (KM-EC_K+1)th shard:
#     1,6,11,16,21    5 shards, each window keeps 5 readable chunks
# preflight-C below computes this for whatever set you pass and REFUSES to start
# if any killed shard would come up short, so a bad set costs a message, not a run.
#
# ★ THE DEFAULT IS NOW THE 5-SHARD SET. Plain
#       bash run_shard_recovery_25x40.sh
#   kills 5 shards. For the single-shard curve (the one directly comparable with
#   the 100-node baseline) ask for it explicitly:
#       FAULT_INJECT_SHARDS=1 bash run_shard_recovery_25x40.sh
#   For a bare integer N the runner expands it to shards 1..N, so never write a
#   bare 5 meaning "one shard" -- use a comma list for anything but a single 1.
export FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS:-1,6,11,16,21}"

# LAN (see header). WAN_USE_TC=false makes apply_wan_netem a no-op.
export WAN_USE_TC="${WAN_USE_TC:-false}"
export WAN_DELAY_MS="${WAN_DELAY_MS:-0}"

# EC + workload identical to the 100-node baseline so the curves overlay.
export EC_K="${EC_K:-4}"
export EC_M="${EC_M:-2}"
export ENABLE_EC="${ENABLE_EC:-true}"
# ★ Offered load -- the single most important number here.
# TARGET_QPS_IS_PER_SHARD is HARDCODED true in run_shard_recovery.sh (line 70),
# so _lib.sh computes effective_qps = RECOVERY_QPS x SHARDS. The 100-node
# baseline ran 5000/shard x 5 = 25000 TOTAL. Keeping 5000/shard at 25 shards
# would ask for 125000 total -- 5x the baseline's offered load, interval_us
# 1.2ms/thread, far past what a 150-thread client sustains. The TPS curve would
# then measure client saturation rather than the system, and would not be
# comparable with the baseline at all.
# 1000/shard x 25 = 25000 total = exactly the baseline's total. Same y-axis.
export RECOVERY_QPS="${RECOVERY_QPS:-1000}"
export WARMUP_S="${WARMUP_S:-10}"
export BLOCK_INT="${BLOCK_INT:-0}"
export MAX_ITEMS="${MAX_ITEMS:-400}"

# Fault timeline -- same as the 100-node runs. The silence window is only the
# BLACKOUT (processes dead); reconstruction happens AFTER the RESTART, so silence
# does not need to cover it. Kept at 25s on purpose: every extra second of silence
# is a second of log the controller has to fetch (a 1000-node run dwarfs a
# 100-node one), and the crash phase in between carries no information.
# Total duration is auto-computed as warmup + trigger + silence + 15 + 10 = 57s.
export FAULT_INJECT_TRIGGER_SEC="${FAULT_INJECT_TRIGGER_SEC:-10}"
# Silence is the BLACKOUT only (processes dead + ports DROPped). Reconstruction
# runs AFTER the restart, i.e. outside this window, so silence does NOT need to
# cover it and 12s is plenty to make the outage real.
#
# ★ Why 12 and not 25: during the blackout the client accumulates one hung
#   request per second per dead shard, each held for the full TIMEOUT_MS. That
#   backlog is what produces the zero-throughput window:
#       hung = (killed_shards/25 x 25000 QPS) x min(silence, TIMEOUT_MS)
#   Measured at silence=25/TIMEOUT=20s, 1 shard killed: 1000 x min(24,20) = 20000,
#   and the CSV shows InFlight = 20193 at t=34 -- the model matches to 1%.
export FAULT_INJECT_SILENCE_SEC="${FAULT_INJECT_SILENCE_SEC:-12}"
export FAULT_INJECT_WIPE_DATA="${FAULT_INJECT_WIPE_DATA:-true}"

# ★ Client RPC timeout. 20000 ms is 4x the measured reconstruction time
#   (elapsed_ms = 4248-4963 ms), so every request that lands on the rebuilding
#   shard occupies the client's machinery for 20 s after that shard is already
#   back. Measured: the InFlight drain rate during the stall equals the timeout
#   rate (1000/s) -- the timeout IS the stall. 3000 ms keeps a 3x margin over the
#   worst observed latency (server p90 peaks ~1.4 s while the recovered shard
#   ramps) and shrinks the hung backlog by ~6.7x.
export TIMEOUT_MS="${TIMEOUT_MS:-3000}"

# ==================== log-fetch scope (the ENOSPC fix) ======================
# At 1000 nodes the fetch pulls ~2x the cluster's whole log volume and fills the
# controller's filesystem ("No space left on device" at the fetch's per-node
# marker write). See run_shard_recovery.sh / derive_runner.sh; DURATION_SEC is
# NOT the lever -- only the 1000 x 40 multiplier.
#
# ★ WHICH REPLICA (LOG_FETCH_NODES) — this is the part that is easy to get wrong.
#   "One replica per shard" is NOT "replica index 0 for every shard". The
#   server-side latency is emitted by the LEADER ONLY:
#       server.cpp:902   // [关键修复: 只在Leader测算]
#                        if (is_leader() && tx.has_start_timestamp_us()) {
#   and the leader is pinned by construction:
#       cluster_experiement.sh:360  leader_node=$(((s - 1) % NODE_PER_SHARD))
#   so shard s's metrics live on node (s-1)%N. derive_runner.sh defaults to
#   exactly that. Fetching node 0 of every shard instead yields a run where only
#   Shard1 (leader = node 0) has latency samples and Shards 2..25 have none --
#   measured: "[append_csv] Shard1 matched 50297 E2E lines",
#             "[append_csv] Shard2..6 scanned 10787..26657 lines, matched 0".
#
# LOG_FETCH_SHARDS = the killed shards PLUS ONE HEALTHY PROBE SHARD.
#   The probe is not optional: the gate's blocks/slot check MUST be read on a
#   healthy shard, because a recovered shard's log only begins at the height it
#   reconstructed to, so its own n_blocks/max_height is meaningless (it comes out
#   far below 1). Everything else about the recovery (Recovery complete /
#   PARTIAL RECOVERY / the [Shard-Recovery] trace / elapsed_ms) is per killed
#   shard and is fully covered.
#   Consequence: Block_TPS now covers only these shards, so it is no longer
#   comparable with the whole-cluster figures. The recovery curve that matters
#   (Transaction_TPS / TPS_1s / latency per second) comes from client_test.log
#   and is unaffected. Set LOG_FETCH_SHARDS=all to fetch every shard instead
#   (~4 GB instead of ~0.5 GB) if you need the cluster-wide Block_TPS.
#
# NOTE the narrow fetch is a CONVENIENCE, not a constraint: the remote
# per-node logs are never deleted, so any shard or replica can still be pulled
# by hand afterwards, e.g.
#   ssh -i $KEY_FILE root@<host> 'tail -100 <WORK_DIR>/runtime/Shard17_node16/server.log'
# Fetch ONE replica (the per-shard leader, node (s-1)%N) of EVERY shard.
#
# Why not just the killed shard + a probe. The aggregate client TPS is exactly
# the number that misleads in this experiment: when a killed shard is
# unreachable the client's own submission path stalls and the aggregate goes to
# ZERO while 24 of 25 shards are healthy. The per-shard commit rate does not have
# that failure mode -- but to be convincing it needs every SURVIVING shard as a
# control, not one. With one node per shard that is 25 log files, against the
# 1000 x 2 that filled the filesystem; there is no ENOSPC risk here, and it also
# restores cluster-wide Block_TPS (append_csv.py warns "missing Shard*_merged"
# for every shard you skip).
#
# Empty means "every shard" to derive_runner.sh; LOG_FETCH_NODES empty means
# "node (s-1)%NODE_PER_SHARD", which is where E2E-Latency is logged
# (server.cpp:902 -- leader only) and therefore the only replica whose log
# carries this shard's latency.
export LOG_FETCH_SHARDS="${LOG_FETCH_SHARDS:-}"
export LOG_FETCH_NODES="${LOG_FETCH_NODES:-}"

# 1000 processes start in parallel; SERVER_READY_TIMEOUT_SEC is a ceiling, not a
# wait. ELECTION_WAIT_SEC is the real post-startup wait -- Raft forms in ~10s.
export SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-300}"
export ELECTION_WAIT_SEC="${ELECTION_WAIT_SEC:-10}"
export ELECTION_SEED_MS="${ELECTION_SEED_MS:-10000}"
export ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-20000}"

export RESET_RESULTS=true

# ==================== host list ====================
if [ -z "${HOSTS_CSV:-}" ]; then
    for f in "${CONTROLLER_DIR}/deployment_tdx/priv_ip.txt" \
             "${CONTROLLER_DIR}/deployment/priv_ip.txt" \
             "${CONTROLLER_DIR}/priv_ip.txt"; do
        [ -s "$f" ] || continue
        HOSTS_CSV="$(sed 's/#.*//;s/[[:space:]]//g;/^$/d' "$f" | paste -sd, -)"
        echo "[auto] HOSTS_CSV from ${f}"
        break
    done
fi
[ -z "${HOSTS_CSV:-}" ] && { echo "[error] HOSTS_CSV is empty -- export HOSTS_CSV=a,b,c,..."; exit 1; }
export HOSTS_CSV

echo "=============================================================="
echo " 1000-node EC Shard Recovery  (25 shards x 40 replicas)"
echo "   Shards=${SHARDS}  Replicas=${REPLICAS}  Nodes=${NODES}"
echo "   Fault : kill shard(s) [${FAULT_INJECT_SHARDS}] + wipe + EC reconstruct"
echo "   Net   : LAN (netem=${WAN_USE_TC}, delay=${WAN_DELAY_MS}ms)"
echo "   EC    : K${EC_K}+M${EC_M}   QPS=${RECOVERY_QPS}/shard   silence=${FAULT_INJECT_SILENCE_SEC}s"
echo "   Logs  : fetch shards=[${LOG_FETCH_SHARDS:-all}] nodes=${LOG_FETCH_NODES:-leader (s-1)%N}"
echo "=============================================================="

# ==================== pre-flight A: host mapping + port uniqueness ==========
# Mirrors peer_host()/peer_port() EXACTLY. HOSTS is HARD-PINNED from
# deployment_tdx/priv_ip.txt (50 machines) and is NOT expanded to one entry per
# node, so peer_host takes its ELSE branch.
# For 25x40 this check is expected to pass structurally (40 < PORT_STRIDE), but
# it is kept so the invariant is asserted rather than assumed.
IFS=',' read -ra _H <<< "${HOSTS_CSV}"
NH=${#_H[@]}
[ "${NH}" -gt 0 ] || { echo "[error] empty host list"; exit 1; }
echo "[preflight-A] hosts=${NH}  procs/host=$(( NODES / NH ))  port range=8100-$(( 8100 + (SHARDS-1)*100 + REPLICAS - 1 ))"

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
            [ "${_dups}" -le 3 ] && echo "[preflight-A][!] duplicate ${_key}"
        fi
        _seen[${_key}]=1
    done
done
echo "[preflight-A] duplicate (host,port) = ${_dups}"
if [ "${_dups}" -ne 0 ]; then
    echo "[error] ${_dups} port/host collisions -- aborting before touching the cluster"
    exit 1
fi

# ==================== pre-flight B: EC chunk window spread ==================
# ★ The ordering decides TWO separate things and only one of them used to be
#   checked here: how the window spreads over HOSTS (a load/IO question) and how
#   it spreads over SHARDS (a FAULT-TOLERANCE question). Only the second decides
#   whether recovery can work at all.
#   Ports are BASE + (s-1)*PORT_STRIDE + n, so sorting by port IS sorting by
#   shard. Measured 25x40 with server.cpp:405's (port, ip) order: EVERY shard's
#   6 chunks land on nodes of exactly ONE other shard --
#       Shard1     <- all 6 on Shard2
#       Shard2..25 <- all 6 on Shard1
#   Killing {1,2,3,4,5} therefore wipes BOTH S1 and S2, i.e. the chunks of all 25
#   shards. Every killed shard then reconstructs 0 of 6 chunks and reports
#       PARTIAL RECOVERY: 0/N blocks, stopped at height=0, elapsed_ms=0..14
#   -- reconstruct_block(h=1) returns "" with no network round trip, the loop
#   breaks immediately and last_good_height stays 0. M=2 buys nothing.
#   The host-spread figure was FINE in that same run; it was just the wrong
#   question.
KM_WINDOW=6
python3 - "$SHARDS" "$REPLICAS" "$HOSTS_CSV" "$KM_WINDOW" <<'PY'
import sys
from collections import Counter
SH, RP, hosts_csv, KM = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], int(sys.argv[4])
H = [h for h in hosts_csv.split(',') if h]
NH = len(H)
nodes = []
for s in range(1, SH + 1):
    for n in range(RP):
        hi = ((s - 1) * RP + n) if NH >= SH * RP else ((n + (s - 1) * NH // SH) % NH)
        nodes.append((s, n, H[hi], 8100 + (s - 1) * 100 + n))

def ipk(x):
    return (tuple(int(o) for o in x[2].split('.')), x[3])

def window(s, keyfn):
    rem = sorted([x for x in nodes if x[0] != s], key=keyfn)
    off = s % len(rem)
    return (rem[off:] + rem[:off])[:KM]

def report(label, keyfn):
    spans, shrds, per_host, per_shard = [], [], Counter(), Counter()
    for s in range(1, SH + 1):
        win = window(s, keyfn)
        spans.append(len({w[2] for w in win}))
        shrds.append(len({w[0] for w in win}))
        for w in win:
            per_host[w[2]] += 1
            per_shard[w[0]] += 1
    print(f"[preflight-B] {label}: window spans {min(spans)}-{max(spans)} hosts, "
          f"{min(shrds)}-{max(shrds)} SHARDS; {len(per_host)} hosts / {len(per_shard)} shards hold chunks; "
          f"busiest shard {per_shard.most_common(2)} of {SH*KM}")
    return min(shrds)

orders = [("(port,ip)   [server.cpp:405 today]", lambda x: (x[3], ipk(x))),
          ("(ip,port)   [PeerId default]      ", ipk),
          ("(node,shard)[cross-shard fix]    ", lambda x: (x[1], x[0]))]
_current = orders[0][0]
results = {lbl: report(lbl, k) for lbl, k in orders}

print("[preflight-B] with the CURRENT server.cpp order, which shard holds each "
      "target's chunks:")
step = max(1, SH // 5)
for s in sorted(set(list(range(1, SH + 1, step)) + [SH])):
    c = Counter(w[0] for w in window(s, orders[0][1]))
    print(f"    Shard{s:<3d} <- " + ", ".join(f"S{k}x{v}" for k, v in c.most_common()))

cur = results[_current]
if cur < KM:
    print(f"[preflight-B][!] a target shard's {KM} chunks lie inside only {cur} shard(s).")
    print(f"                Killing that one shard destroys {KM}/{KM} of its chunks, so recovery")
    print(f"                CANNOT decode: PARTIAL RECOVERY 0/N with elapsed_ms ~0.")
    print(f"                At 25x40 every shard depends on a single other shard (S1<-S2, S2..S25<-S1),")
    print(f"                so killing BOTH S1 and S2 kills the whole cluster's redundancy.")
    print(f"                => either never target {{1,2}} together (e.g. FAULT_INJECT_SHARDS=3,4,5,6,7),")
    print(f"                   or fix the order in server.cpp so the window spans {KM} distinct shards.")
else:
    print(f"[preflight-B] OK: the window spans {cur} shards for every target.")
PY

# ==================== preflight-C: is the KILL SET itself survivable? ========
# preflight-B answers "does a target's window SPAN enough shards". That question
# does not depend on WHICH shards are killed, so it is silent about the one that
# appears as soon as more than one shard is targeted:
#
#   a killed shard S can only rebuild if at least EC_K of its KM window chunks
#   are still readable, i.e. if   |window(S) INTERSECT KILLSET| <= KM - EC_K
#
# With KM=6 and EC_K=4 that bound is 2. So killing 5 shards is NOT automatically
# possible -- consecutive shards eat each other's windows. Under the current
# server.cpp (node,shard) order the window of shard s is
#     window(s) = shards { s+2, s+3, s+4, s+5, s+6, s+7 }   (cyclic mod SHARDS)
# so killing {1,2,3,4,5} makes window(6) = {8,9,10,11,12,13} contain three killed
# shards; shard 6 keeps only 3 readable chunks against the 4 it needs and reports
# PARTIAL RECOVERY with elapsed_ms ~0 -- the same silent-looking failure that
# preflight-B was written to catch, one level up.
#
# Killing every (KM-EC_K+1)th shard puts exactly ONE killed shard in each window:
#     {1,6,11,16,21} -> every window keeps 5 readable chunks, need 4.
# That is the 5-shard set this script is set up for.
_c_out=$(python3 - "$SHARDS" "$REPLICAS" "$HOSTS_CSV" "$KM_WINDOW" "$EC_K" "$FAULT_INJECT_SHARDS" <<'PY'
import sys
SH, RP, hosts_csv = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
KM, K = int(sys.argv[4]), int(sys.argv[5])
KILL = sorted({int(t) for t in sys.argv[6].split(',') if t.strip()})
H = [h for h in hosts_csv.split(',') if h]
NH = len(H)
nodes = []
for s in range(1, SH + 1):
    for n in range(RP):
        hi = ((s - 1) * RP + n) if NH >= SH * RP else ((n + (s - 1) * NH // SH) % NH)
        nodes.append((s, n, H[hi], 8100 + (s - 1) * 100 + n))

def window(s):
    rem = sorted([x for x in nodes if x[0] != s], key=lambda x: (x[1], x[0]))
    off = s % len(rem)
    return (rem[off:] + rem[:off])[:KM]

print(f"[preflight-C] kill set = {KILL}  ({len(KILL)} shard(s)); each killed shard "
      f"needs >= {K} readable of its {KM} chunks")
bad = []
for s in KILL:
    holders = {w[0] for w in window(s)}
    inter = sorted(holders & set(KILL))
    alive = len(holders) - len(inter)
    print(f"    [{'OK ' if alive >= K else 'BAD'}] Shard{s:<3d} holders={sorted(holders)}"
          f"  killed_among_holders={inter}  -> readable={alive}/{KM}")
    if alive < K:
        bad.append((s, alive))
if bad:
    print("[preflight-C] CANNOT decode: " + ", ".join(f"Shard{s} keeps only {a}/{KM}" for s, a in bad))
    print(f"                pick a kill set whose windows overlap by at most {KM - K} shards;")
    print(f"                every {KM - K + 1}th shard works, e.g. 1,{1 + KM - K + 1},...")
else:
    print(f"[preflight-C] OK: every killed shard keeps >= {K} readable chunks.")
PY
)
echo "${_c_out}"
if printf '%s' "${_c_out}" | grep -q 'CANNOT decode'; then
    echo "[preflight-C] refusing to start: this kill set is not EC-recoverable."
    exit 1
fi

# ==================== stale fault-inject iptables cleanup ===================
# Must run BEFORE the cluster starts. A previous run that was interrupted leaves
# INPUT/OUTPUT DROP rules on exactly the target ports, and
# wait_for_controller_connectivity() then loops on
#   "[wait] TCP connectivity missing: total=<shards x replicas>"
# until timeout -- the in-script cleanup sits ~215 lines later and is never
# reached. The targeted shards cannot even form Raft while their ports are
# blocked, so clearing this earlier is not just about the check.
# Kept OUT of cluster_experiement.sh on purpose; that script stays untouched.
if [ -x "${SCRIPT_DIR}/clean_fault_iptables.sh" ]; then
    echo "[clean] clearing stale fault-inject iptables rules for shard(s) [${FAULT_INJECT_SHARDS}]"
    FAULT_INJECT_SHARDS="${FAULT_INJECT_SHARDS}" \
    NODE_PER_SHARD="${REPLICAS}" \
    SHARD_NUM="${SHARDS}" \
    HOSTS_CSV="${HOSTS_CSV}" \
        bash "${SCRIPT_DIR}/clean_fault_iptables.sh" || true
fi

# ==================== disk hygiene ====================
# The fetch blow-up itself is handled by derive_runner.sh + LOG_FETCH_REPLICAS=1
# (see above): the footprint drops from ~2x the whole cluster's logs to a few
# hundred MB. What remains here is the housekeeping that has to happen BEFORE
# anything starts -- stale temp dirs from an interrupted run, the previous
# runtime, and a refusal to start on a filesystem that is already nearly full.
_n_fetch=$(echo "${LOG_FETCH_SHARDS:-$(seq 1 "${SHARDS}")}" | tr ',' ' ' | wc -w)
_n_nodes=$(echo "${LOG_FETCH_NODES:-x}" | tr ',' ' ' | wc -w)
echo "[disk] fetch footprint   : ~$(( _n_fetch * _n_nodes * 4 )) x (one node log)  [shards=${LOG_FETCH_SHARDS:-all} x ${_n_nodes} node(s)]"
rm -rf /tmp/tmp.* 2>/dev/null || true
rm -rf "${CONTROLLER_DIR}/runtime" 2>/dev/null || true
_avail_kb=$(df -Pk "${CONTROLLER_DIR}" 2>/dev/null | awk 'NR==2{print $4}')
_avail_mb=$(( ${_avail_kb:-0} / 1024 ))
echo "[disk] free on ${CONTROLLER_DIR}: ${_avail_mb} MB (this FS also holds /tmp)"
if [ "${_avail_mb}" -lt 1024 ]; then
    echo "[error] < 1 GB free. After the fetch narrowing the run needs only a few"
    echo "        hundred MB, so this much pressure means something else is on the"
    echo "        filesystem. Free space first:"
    df -h "${CONTROLLER_DIR}" /tmp 2>/dev/null
    exit 1
fi

# ==================== run ====================
bash "${RUNNER}"
_run_rc=$?

# ==================== post-run result-validity gate ====================
RT="${CONTROLLER_DIR}/runtime"
echo ""
echo "=============================================================="
echo " RESULT VALIDITY GATE  (read this before trusting any number)"
echo "=============================================================="

echo "--- [1] recovery completeness per killed shard: want N/N, no PARTIAL ---"
# Reads server_raw.log, NOT server.log. server.log is the whitelist-FILTERED copy
# and the recovery lines were not in its whitelist, so this gate printed "(none)"
# for every shard while the raw log held a complete record -- a validity gate that
# silently reads a filtered file is worse than no gate, because "(none)" reads as
# "recovery never ran".
# When NO exit line is present the loop neither completed nor bailed: it is still
# running (or stalled) inside reconstruct. In that case print where it got to --
# the last "Progress: h/H" line -- because that is the only thing that separates
# "stalled on one RPC" from "too slow to finish".
for s in $(echo "${FAULT_INJECT_SHARDS}" | tr ',' ' '); do
    f="${RT}/Shard${s}_merged/server_raw.log"
    [ -f "${f}" ] || { echo "  Shard${s}: (no server_raw.log)"; continue; }
    printf "  Shard%s: " "${s}"
    _line=$(grep -E "Recovery complete|PARTIAL RECOVERY|No blocks found on remote peers|No EC peers configured|No ECManager available" "${f}" | tail -1)
    if [ -n "${_line}" ]; then
        echo "${_line}"
    else
        _started=$(grep -c "Starting EC shard recovery" "${f}")
        _maxh=$(grep -oE "Max recoverable height=[0-9]+" "${f}" | tail -1)
        _prog=$(grep -oE "Progress: [0-9]+/[0-9]+" "${f}" | tail -1)
        echo "(NO EXIT) started=${_started} ${_maxh:-max_h=NOT-REACHED} last_${_prog:-progress=NONE}"
    fi
done
echo "  decode failures: $(grep -h "decode failed" "${RT}"/Shard*_merged/server_raw.log 2>/dev/null | wc -l)"

echo "--- [2] reconstruction cost vs silence=$(( FAULT_INJECT_SILENCE_SEC * 1000 ))ms ---"
grep -ho "elapsed_ms=[0-9]*" "${RT}"/Shard*_merged/server_raw.log 2>/dev/null | sort -t= -k2 -n | tail -3 || echo "  (none)"

echo "--- [3] blocks per height slot: MUST be ~1 (>>1 = height-collision bug) ---"
# Read on the HEALTHY probe shard. A killed shard's log restarts at the height it
# reconstructed to, so its own n_blocks/max_height comes out far BELOW 1 and says
# nothing about the collision bug. Only the shards the narrowed fetch pulled have
# a merged dir at all.
_rep=$(echo "${LOG_FETCH_NODES:-x}" | tr ',' ' ' | wc -w)
_probe=""
for ((s=1; s<=SHARDS; s++)); do
    case ",${FAULT_INJECT_SHARDS}," in *",${s},"*) ;; *) _probe="${s}"; break ;; esac
done
for s in $(echo "${LOG_FETCH_SHARDS:-$(seq 1 "${SHARDS}")}" | tr ',' ' '); do
    f="${RT}/Shard${s}_merged/server_raw.log"
    [ -f "${f}" ] || { echo "  Shard${s}: (not fetched)"; continue; }
    case ",${FAULT_INJECT_SHARDS}," in
        *",${s},"*) _tag="KILLED  (n/h is meaningless here -- use the probe)" ;;
        *)          _tag="healthy" ;;
    esac
    [ "${s}" = "${_probe}" ] && _tag="healthy PROBE <-- read this one"
    n=$(grep -c "BLOCK_COMMITTED" "${f}" 2>/dev/null || echo 0)
    h=$(grep -o "height=[0-9]*" "${f}" 2>/dev/null | sed 's/height=//' | sort -n | tail -1)
    if [ -n "${h:-}" ] && [ "${h}" -gt 0 ]; then
        echo "  Shard${s}: blocks=${n} (${_rep} node(s))  max_height=${h}  => $(( n / _rep / h )) blocks/slot   [${_tag}]"
    else
        echo "  Shard${s}: blocks=${n}  (no height found)   [${_tag}]"
    fi
done
if [ "${_rep}" -gt 1 ]; then
    echo "  [!] LOG_FETCH_NODES lists ${_rep} nodes: if several of them log BLOCK_COMMITTED"
    echo "      the merged file holds ${_rep} copies of the same commit stream, hence the"
    echo "      division above. Leave LOG_FETCH_NODES empty (leader only) when possible."
fi

echo "--- [4] client liveness + throughput tail ---"
if [ -f "${RT}/client_test.log" ]; then
    echo "  MEASURE rows: $(grep -c 'MEASURE t=' "${RT}/client_test.log")"
    grep "MEASURE t=" "${RT}/client_test.log" | tail -4
else
    echo "  (no client_test.log)"
fi

echo "--- [5] shards STILL failing at the end of the run: want NONE ---"
# ★ This check exists because a run can lose WHOLE UNTOUCHED SHARDS to collateral
#   damage and still produce a plausible-looking recovery curve. Measured 25x40:
#   shards 14,15,16,17 stopped at the fault-injection instant (their leaders' logs
#   freeze at height ~3300-3500 and never advance), no replica ever took over
#   leadership, and the client kept timing out on their pinned leader address to
#   the last second. That single fact explains the whole remaining gap:
#       9 shards dead at t=17 -> 25000 x 16/25 = 16000  (measured 15935..16052)
#       4 dead after recovery -> 25000 x 21/25 = 21000  (measured 20887..21060)
#   The gate above only looks at the KILLED shards, so it called that run a
#   success. Anything listed here means the cluster never returned to full
#   service and the TPS plateau is a measurement of the damage, not of recovery.
if [ -f "${RT}/client_test.log" ]; then
    # WINDOW: the last 20 measured SECONDS, not the last 500 LINES. This client
    # emits one MEASURE line per second plus periodic failure lines, so "500
    # lines" is roughly 500 seconds of log -- on a 113-second run it covers the
    # WHOLE run, fault window included. Every run that faults at all was
    # therefore reported as "[FAIL] still timing out at the end", which makes a
    # successful recovery look like collateral damage: exactly the opposite of
    # what this check exists for. Anchoring on the last MEASURE line instead
    # keeps the window tied to time, which is what "at the end" means.
    _from=$(grep -n "MEASURE t=" "${RT}/client_test.log" | tail -20 | head -1 | cut -d: -f1)
    _tail_groups=$(tail -n +"${_from:-1}" "${RT}/client_test.log" \
        | grep "SubmitTx failed" | grep -oE "group=Shard[0-9]+" | sort -u | tr '\n' ' ')
    if [ -n "${_tail_groups}" ]; then
        echo "  [FAIL] still timing out in the last 20 measured seconds: ${_tail_groups}"
        echo "         -> the cluster did NOT return to full service. Before using this"
        echo "            curve, find why those shards have no reachable leader:"
        echo "            grep -oE 'remote=[0-9.]+:[0-9]+' ${RT}/client_test.log | sort -u"
    else
        echo "  OK: no shard is timing out in the last 20 measured seconds."
    fi
    # Counts LOG lines, not failures: the client logs every failure for the first
    # 10 and then one line per 1000, so this number is not a failure count.
    echo "  timeout log lines over the whole run: $(grep -c 'SubmitTx failed' "${RT}/client_test.log" 2>/dev/null || echo 0)"
fi

cat <<'EOF'

--------------------------------------------------------------
 HOW TO READ THE GATE
--------------------------------------------------------------
 [1] Every killed shard must show "Recovery complete: N/N" and no
     "PARTIAL RECOVERY"; "decode failures" must be 0. Anything else means the
     shard came back with an incomplete state machine -- a failed run.

 [3] "blocks/slot" must be ~1. Read it on the HEALTHY PROBE shard.
     >>1 means many blocks shared one _block_height slot, their EC chunks
     overwrote each other, and recovery fetched a mixed set. Even [1] can then
     look plausible while the data is meaningless. If you see >>1 the LAN
     workaround did not hold at this scale: stop interpreting performance and
     fix the chunk key (per-block sequence instead of the shared commit slot,
     server.cpp:337).
     Do NOT read it on a killed shard: its log only begins at the height it
     reconstructed to, so its own blocks/max_height comes out far below 1.

 LOG FETCH SCOPE (this run, printed in the banner above): only the killed shards
     plus one healthy probe were pulled, and for each of them the LEADER node
     (s-1)%NODE_PER_SHARD -- which is where server.cpp:902 emits E2E-Latency
     ("只在Leader测算"). That is the ENOSPC fix (1000 nodes -> 6). Two things to
     know:
       * Block_TPS now covers only those shards -> not comparable with
         whole-cluster figures. Transaction_TPS / TPS_1s (from client_test.log)
         are unaffected and are what the recovery curve uses.
       * The per-node dirs of a shard are deleted as soon as it is merged, so
         runtime/Shard{s}_node{n}/ will not exist afterwards. Everything lives
         in runtime/Shard{s}_merged/.
     Nothing is lost by not fetching the other 39 replicas or the other 19
     shards: their REMOTE logs are never deleted, so anything can still be
     pulled by hand, e.g.
       ssh -i $KEY_FILE root@<host> 'tail -100 <WORK_DIR>/runtime/Shard17_node16/server.log'

 [2] The largest elapsed_ms must stay below silence, otherwise RESTORE fires
     while a shard is still rebuilding and the timeline is not measuring
     recovery. Raise FAULT_INJECT_SILENCE_SEC and re-run.

 NOTE on 5-digit ports: this topology uses 10500-10539. Those ports have never
 been exercised by an earlier run -- if the cluster fails to come up, check them
 first (ss -ltn / iptables rules).
--------------------------------------------------------------
EOF

exit "${_run_rc}"
