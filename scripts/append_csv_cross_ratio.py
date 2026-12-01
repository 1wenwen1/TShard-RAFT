#!/usr/bin/env python3
"""append_csv_cross_ratio.py — variant of append_csv.py that splits P90_Latency_ms
into P90_Intra_ms and P90_Cross_ms so that cross-shard transaction ratio sweeps
show latency effects that are otherwise masked by intra/cross mixing.

This file is derived from append_csv.py.  The only behavioural differences are:
  - P90_Latency_ms  is replaced by  P90_Intra_ms  and  P90_Cross_ms
  - Matched_Lines / Measure_Matched_Lines gain Intra_Lines / Cross_Lines peers

Everything else — block-TPS, Real_TPS, phase breakdowns, Kronos fields,
measurement-window logic, dedup, and CSV output — is identical.
"""

import argparse
import csv
import re
import sys
from datetime import datetime, timedelta
from pathlib import Path


ROOT = Path(__file__).resolve().parent
RUNTIME_DIR = ROOT / "runtime"
DEFAULT_OUT_CSV = ROOT / "runtime_stats" / "experiment_results.csv"

HEADER = [
    "Model",
    "Params",
    "Target_QPS",
    "Shards",
    "Nodes",
    "Payload",
    "Batch",
    "Real_TPS",
    "Server_All_TPS",
    "Client_Avg_TPS",
    "Block_TPS",
    "Final_InFlight",
    "Measure_Seconds",
    "Drain_Seconds",
    "P90_Intra_ms",
    "P90_Cross_ms",
    "P90_CrossReply_ms",
    "P90_AckWait_ms",
    "Avg_RefTotal_ms",
    "CrossReply_Lines",
    "Mempool_Intra_ms",
    "Consensus1_Intra_ms",
    "Coord_RPC_ms",
    "Prep_Mem_ms",
    "Prep_Cons_ms",
    "Commit_RPC_ms",
    "Com_Mem_ms",
    "Com_Cons_ms",
    "PhaseSum_ms",
    "Client_RPC_ms",
    "Ingress_Queue_ms",
    "Batch_Wait_ms",
    "Block_Build_ms",
    "Consensus_Commit_ms",
    "App_Apply_ms",
    "Protocol_Internal_ms",
    "Kronos_PRBC_ms",
    "Kronos_ACS_ms",
    "Kronos_VACS_ms",
    "Kronos_VOTE_ms",
    "Kronos_LD_ms",
    "Kronos_SIGN_ms",
    "Raft_Quorum_ms",
    "Matched_Lines",
    "Intra_Lines",
    "Cross_Lines",
    "Measure_Matched_Lines",
]

INTRA_RE = re.compile(
    r"E2E-Latency intra .*? Latency=(\d+)us Mempool_Wait=(\d+)us Consensus1=(\d+)us"
)
CROSS_RE = re.compile(
    r"E2E-Latency cross-commit .*? Latency=(\d+)us Coord_RPC=(\d+)us "
    r"Prep_Mem=(\d+)us Prep_Cons=(\d+)us Commit_RPC=(\d+)us "
    r"Com_Mem=(\d+)us Com_Cons=(\d+)us"
)
# Source-side companion to CROSS_RE, emitted by the shard the client actually
# talked to, at the instant it is about to answer. Its window is
# client stamp -> source answers, so unlike CROSS_RE it does NOT stop early at
# the receiver's credit and therefore covers the reference committee's tail.
# Ack_Wait is how long R blocked on the tx-committee's commit-ack;
# Ref_Total is R's own span. Both are 0 on TEEShard, which has no committee --
# that zero is the difference these columns exist to show.
CROSS_REPLY_RE = re.compile(
    r"E2E-Latency cross-reply .*? Latency=(\d+)us Ack_Wait=(\d+)us Ref_Total=(\d+)us"
)
TOTAL_NODES_RE = re.compile(r"(?:^|;)total_nodes=(\d+)(?:;|$)")
WARMUP_DONE_RE = re.compile(r"\[WARMUP DONE\].*?target_qps=(\d+)")
MEASURE_RE = re.compile(
    r"\[MEASURE t=(\d+)s\] in_flight=(\d+) tps_1s=(\d+) avg_tps=(\d+)"
)
BLOCK_COMMITTED_RE = re.compile(
    r"BLOCK_COMMITTED shard=(\S+) height=(\d+) txs=(\d+) prepares=(\d+) "
    r"commits=(\d+) aborts=(\d+) total_items=(\d+)(?: ts=(\d+))?"
)
DETAIL_US_FIELDS = {
    "PhaseSum_ms": "PhaseSum",
    "Client_RPC_ms": "Client_RPC",
    "Ingress_Queue_ms": "Ingress_Queue",
    "Batch_Wait_ms": "Batch_Wait",
    "Block_Build_ms": "Block_Build",
    "Consensus_Commit_ms": "Consensus_Commit",
    "App_Apply_ms": "App_Apply",
    "Protocol_Internal_ms": "Protocol_Internal",
    "Kronos_PRBC_ms": "Kronos_PRBC",
    "Kronos_ACS_ms": "Kronos_ACS",
    "Kronos_VACS_ms": "Kronos_VACS",
    "Kronos_VOTE_ms": "Kronos_VOTE",
    "Kronos_LD_ms": "Kronos_LD",
    "Kronos_SIGN_ms": "Kronos_SIGN",
}


def parse_log_time(line: str):
    parts = line.split()
    if len(parts) < 2:
        return None
    stamp = f"{parts[0]} {parts[1]}"
    if stamp.startswith("I"):
        stamp = stamp[1:]
    try:
        return datetime.strptime(stamp, "%Y%m%d %H:%M:%S.%f")
    except ValueError:
        pass
    try:
        parsed = datetime.strptime(stamp, "%m%d %H:%M:%S.%f")
        return parsed.replace(year=datetime.now().year)
    except ValueError:
        return None


def avg_ms(values):
    return sum(values) / len(values) / 1000.0 if values else 0.0


def p90_ms(values):
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(int(len(ordered) * 0.90), len(ordered) - 1)
    return ordered[idx] / 1000.0


def collect_detail_us(line: str, detail_values):
    for output_name, log_name in DETAIL_US_FIELDS.items():
        match = re.search(rf"{re.escape(log_name)}=(\d+)us", line)
        if match:
            detail_values[output_name].append(int(match.group(1)))


def safe_delta_seconds(start, end):
    if not start or not end:
        return 0.0
    return max((end - start).total_seconds(), 0.0)


def parse_client_window(client_log: Path, duration_s: int, warmup_s: int):
    measure_start = None
    client_avg_tps = 0.0
    final_inflight = 0
    if client_log and client_log.exists():
        with client_log.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if "[WARMUP DONE]" in line and WARMUP_DONE_RE.search(line):
                    measure_start = parse_log_time(line)
                m = MEASURE_RE.search(line)
                if m:
                    final_inflight = int(m.group(2))
                    client_avg_tps = float(m.group(4))

    measure_seconds = duration_s
    if warmup_s > 0 and duration_s > warmup_s:
        measure_seconds = duration_s - warmup_s
    if measure_seconds <= 0:
        measure_seconds = duration_s if duration_s > 0 else 1

    measure_end = None
    if measure_start:
        measure_end = measure_start + timedelta(seconds=measure_seconds)
    return measure_start, measure_end, float(measure_seconds), client_avg_tps, final_inflight


def within_measure_window(completion_time, latency_us, measure_start, measure_end,
                         margin_ms: float = 500.0):
    """Check whether a completed E2E line belongs to the measurement window.

    The window is defined by the client's [WARMUP DONE] marker: transactions
    whose inferred start_time falls inside [measure_start, measure_end) are
    counted.  A margin is applied to the left edge of the window so that a
    single slow transaction in a low-QPS batch does not drag the entire batch's
    inferred start_time before measure_start, which would silently discard all
    of its E2E lines and halve the measured TPS (one shard's leader counted,
    the other excluded).  The default 500 ms is > the typical raft commit
    latency at low load and << warmup_s, so it recovers the missing leader
    without pulling in warmup-period transactions.
    """
    if not measure_start or not measure_end or not completion_time:
        return True
    start_time = completion_time - timedelta(microseconds=latency_us)
    left_edge = measure_start - timedelta(milliseconds=margin_ms)
    return left_edge <= start_time < measure_end


def collect_metrics(shards: int, duration_s: int, warmup_s: int, client_log: Path,
                    batch: int = 0, use_client_window=True):
    measure_start, measure_end, measure_seconds, client_avg_tps, final_inflight = (
        parse_client_window(client_log, duration_s, warmup_s)
        if use_client_window
        else (None, None, float(duration_s if duration_s > 0 else 1), 0.0, 0)
    )
    # ── Split latency lists ──
    latency_intra = []
    latency_cross = []
    all_latency_us = []
    mempool_intra = []
    cons1_intra = []
    coord_rpc = []
    prep_mem = []
    prep_cons = []
    commit_rpc = []
    com_mem = []
    com_cons = []
    raft_quorum = []
    detail_values = {name: [] for name in DETAIL_US_FIELDS}
    first_time = None
    last_time = None
    scanned_lines = 0
    matched_lines = 0
    measure_matched_lines = 0
    intra_lines = 0
    cross_lines = 0
    latency_cross_reply = []
    ack_wait = []
    ref_total = []

    log_files = [
        RUNTIME_DIR / f"Shard{s}_merged" / "server.log"
        for s in range(1, shards + 1)
    ]
    for log_file in log_files:
        if not log_file.exists():
            print(f"[append_csv][warn] missing {log_file}", file=sys.stderr, flush=True)
            continue
        file_lines = 0
        file_matches = 0
        print(f"[append_csv] scanning {log_file}", file=sys.stderr, flush=True)
        with log_file.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                scanned_lines += 1
                file_lines += 1
                # Also collect Raft-Stats lines (lock-free, via fprintf stderr)
                # Format: [Raft-Stats] raft_quorum_samples=N raft_quorum_avg_us=N raft_quorum_max_us=N
                raft_stats = re.search(r"\[Raft-Stats\]\s+raft_quorum_samples=(\d+)\s+raft_quorum_avg_us=(\d+)\s+raft_quorum_max_us=(\d+)", line)
                if raft_stats:
                    raft_quorum.append(int(raft_stats.group(2)))
                # Collected on its own and deliberately NOT folded into
                # matched_lines / all_latency_us: those keep their existing
                # participant-side meaning, and this line is neither intra nor
                # cross, so letting it fall through would count it in
                # Matched_Lines while inflating neither Intra_Lines nor
                # Cross_Lines. Handled before the E2E guard below for that reason.
                cross_reply = CROSS_REPLY_RE.search(line)
                if cross_reply:
                    latency_cross_reply.append(int(cross_reply.group(1)))
                    ack_wait.append(int(cross_reply.group(2)))
                    ref_total.append(int(cross_reply.group(3)))
                    continue
                if "E2E-Latency" not in line:
                    continue
                matched_lines += 1
                file_matches += 1

                dt = parse_log_time(line)
                if dt:
                    first_time = dt if first_time is None or dt < first_time else first_time
                    last_time = dt if last_time is None or dt > last_time else last_time

                intra = INTRA_RE.search(line)
                if intra:
                    latency = int(intra.group(1))
                    all_latency_us.append(latency)
                    intra_lines += 1
                    if within_measure_window(dt, latency, measure_start, measure_end):
                        measure_matched_lines += 1
                        latency_intra.append(latency)
                        mempool_intra.append(int(intra.group(2)))
                        cons1_intra.append(int(intra.group(3)))
                        collect_detail_us(line, detail_values)
                    continue

                cross = CROSS_RE.search(line)
                if cross:
                    latency = int(cross.group(1))
                    all_latency_us.append(latency)
                    cross_lines += 1
                    if within_measure_window(dt, latency, measure_start, measure_end):
                        measure_matched_lines += 1
                        latency_cross.append(latency)
                        coord_rpc.append(int(cross.group(2)))
                        prep_mem.append(int(cross.group(3)))
                        prep_cons.append(int(cross.group(4)))
                        commit_rpc.append(int(cross.group(5)))
                        com_mem.append(int(cross.group(6)))
                        com_cons.append(int(cross.group(7)))
                        collect_detail_us(line, detail_values)
        print(
            f"[append_csv] scanned {file_lines} lines, matched {file_matches} E2E lines from {log_file.name}",
            file=sys.stderr,
            flush=True,
        )

    if use_client_window and measure_start and all_latency_us and measure_matched_lines == 0:
        print(
            "[append_csv][warn] client measurement window matched no server E2E lines; "
            "falling back to all server E2E lines",
            file=sys.stderr,
            flush=True,
        )
        return collect_metrics(shards, duration_s, warmup_s, client_log, batch,
                               use_client_window=False)

    # ── Block-based TPS (identical to append_csv.py) ────────────────────
    block_count_in_window = 0
    block_count_all = 0
    seen_blocks = set()
    for log_file in log_files:
        if not log_file.exists():
            continue
        with log_file.open("r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                bm = BLOCK_COMMITTED_RE.search(line)
                if not bm:
                    continue
                shard_name = bm.group(1)
                height = int(bm.group(2))
                # The per-block identity is BlockHeader.timestamp (`ts=`), which
                # is assigned once at block build time. `height` is the commit
                # slot: every block produced inside one commit window shares it,
                # so deduplicating by height counts commit windows, not blocks.
                # Older binaries that do not log ts= fall back to height.
                ts = bm.group(8)
                block_key = (shard_name, int(ts)) if ts else (shard_name, height)
                if block_key in seen_blocks:
                    continue
                seen_blocks.add(block_key)
                dt = parse_log_time(line)
                block_count_all += 1
                if within_measure_window(dt, 0, measure_start, measure_end):
                    block_count_in_window += 1

    block_tps = 0.0
    if block_count_in_window > 0 and measure_seconds > 0:
        block_tps = block_count_in_window * batch / measure_seconds
    elif block_count_all > 0 and measure_seconds > 0:
        block_tps = block_count_all * batch / measure_seconds
    final_block_tps = block_tps

    server_all_tps = 0.0
    all_delta = safe_delta_seconds(first_time, last_time)
    if all_latency_us and all_delta > 0:
        server_all_tps = len(all_latency_us) / all_delta

    # ── Real_TPS: still uses the combined (intra+cross) latency_us count ──
    measure_latency_count = len(latency_intra) + len(latency_cross)
    real_tps = 0.0
    if measure_latency_count:
        real_tps = measure_latency_count / measure_seconds
    elif all_latency_us and all_delta > 0:
        real_tps = server_all_tps

    drain_seconds = 0.0
    if measure_end and last_time and last_time > measure_end:
        drain_seconds = (last_time - measure_end).total_seconds()

    metrics = {
        "Real_TPS": real_tps,
        "Server_All_TPS": server_all_tps,
        "Client_Avg_TPS": client_avg_tps,
        "Block_TPS": final_block_tps,
        "Final_InFlight": final_inflight,
        "Measure_Seconds": measure_seconds,
        "Drain_Seconds": drain_seconds,
        "P90_Intra_ms": p90_ms(latency_intra),
        "P90_Cross_ms": p90_ms(latency_cross),
        # Source-side companions. P90_CrossReply_ms is the span the client
        # actually experiences (client stamp -> source shard answers); the gap
        # between it and P90_Cross_ms is everything that happens after the
        # receiver is credited -- on AHL that is the committee tail, of which
        # P90_AckWait_ms is the part R spent blocked on the commit-ack.
        "P90_CrossReply_ms": p90_ms(latency_cross_reply),
        "P90_AckWait_ms": p90_ms(ack_wait),
        "Avg_RefTotal_ms": avg_ms(ref_total),
        "CrossReply_Lines": len(latency_cross_reply),
        "Mempool_Intra_ms": avg_ms(mempool_intra),
        "Consensus1_Intra_ms": avg_ms(cons1_intra),
        "Coord_RPC_ms": avg_ms(coord_rpc),
        "Prep_Mem_ms": avg_ms(prep_mem),
        "Prep_Cons_ms": avg_ms(prep_cons),
        "Commit_RPC_ms": avg_ms(commit_rpc),
        "Com_Mem_ms": avg_ms(com_mem),
        "Com_Cons_ms": avg_ms(com_cons),
        "Scanned_Lines": scanned_lines,
        "Matched_Lines": matched_lines,
        "Intra_Lines": intra_lines,
        "Cross_Lines": cross_lines,
        "Measure_Matched_Lines": measure_matched_lines,
        "Raft_Quorum_ms": avg_ms(raft_quorum),
    }
    for output_name, values in detail_values.items():
        metrics[output_name] = avg_ms(values)
    return metrics


def backup_bad_csv(out_csv: Path, reason: str):
    if not out_csv.exists() or out_csv.stat().st_size == 0:
        return
    backup = out_csv.with_suffix(
        out_csv.suffix + f".schema_mismatch.{datetime.now().strftime('%Y%m%d%H%M%S')}.bak"
    )
    out_csv.replace(backup)
    print(
        f"[append_csv][warn] {reason}; moved existing CSV to {backup}",
        file=sys.stderr,
        flush=True,
    )


def existing_csv_is_compatible(out_csv: Path):
    if not out_csv.exists() or out_csv.stat().st_size == 0:
        return True
    with out_csv.open("r", newline="", encoding="utf-8", errors="ignore") as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            return True
        if header != HEADER:
            return False
        index = {name: i for i, name in enumerate(header)}
        for row in reader:
            if not row or all(not cell for cell in row):
                continue
            if len(row) != len(header):
                return False
            params = row[index["Params"]]
            match = TOTAL_NODES_RE.search(params)
            if not match:
                continue
            try:
                expected_nodes = int(match.group(1))
                actual_nodes = int(float(row[index["Nodes"]]))
            except ValueError:
                return False
            if expected_nodes != actual_nodes:
                return False
    return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--shards", type=int, required=True)
    parser.add_argument("--reps", type=int, required=True)
    parser.add_argument("--duration", type=int, required=True)
    parser.add_argument("--warmup", type=int, default=0)
    parser.add_argument("--client-log", default=str(RUNTIME_DIR / "client_test.log"))
    parser.add_argument("--batch", type=int, required=True)
    parser.add_argument("--payload", type=int, default=0)
    parser.add_argument("--qps", type=int, required=True)
    parser.add_argument("--ec", type=str, default="false")
    parser.add_argument("--model", type=str, default="default")
    parser.add_argument("--params", type=str, default="None")
    parser.add_argument("--csv", default=str(DEFAULT_OUT_CSV))
    args = parser.parse_args()

    out_csv = Path(args.csv)
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    metrics = collect_metrics(args.shards, args.duration, args.warmup,
                              Path(args.client_log), args.batch)
    print(
        f"[append_csv] total scanned={metrics['Scanned_Lines']} matched={metrics['Matched_Lines']} "
        f"measure_matched={metrics['Measure_Matched_Lines']} "
        f"intra_lines={metrics['Intra_Lines']} cross_lines={metrics['Cross_Lines']}",
        file=sys.stderr,
        flush=True,
    )
    row = [
        args.model,
        args.params,
        args.qps,
        args.shards,
        args.shards * args.reps,
        args.payload,
        args.batch,
        f"{metrics['Real_TPS']:.2f}",
        f"{metrics['Server_All_TPS']:.2f}",
        f"{metrics['Client_Avg_TPS']:.2f}",
        f"{metrics['Block_TPS']:.2f}",
        f"{metrics['Final_InFlight']}",
        f"{metrics['Measure_Seconds']:.2f}",
        f"{metrics['Drain_Seconds']:.2f}",
        f"{metrics['P90_Intra_ms']:.2f}",
        f"{metrics['P90_Cross_ms']:.2f}",
        f"{metrics['P90_CrossReply_ms']:.2f}",
        f"{metrics['P90_AckWait_ms']:.2f}",
        f"{metrics['Avg_RefTotal_ms']:.2f}",
        f"{metrics['CrossReply_Lines']}",
        f"{metrics['Mempool_Intra_ms']:.2f}",
        f"{metrics['Consensus1_Intra_ms']:.2f}",
        f"{metrics['Coord_RPC_ms']:.2f}",
        f"{metrics['Prep_Mem_ms']:.2f}",
        f"{metrics['Prep_Cons_ms']:.2f}",
        f"{metrics['Commit_RPC_ms']:.2f}",
        f"{metrics['Com_Mem_ms']:.2f}",
        f"{metrics['Com_Cons_ms']:.2f}",
        f"{metrics['PhaseSum_ms']:.2f}",
        f"{metrics['Client_RPC_ms']:.2f}",
        f"{metrics['Ingress_Queue_ms']:.2f}",
        f"{metrics['Batch_Wait_ms']:.2f}",
        f"{metrics['Block_Build_ms']:.2f}",
        f"{metrics['Consensus_Commit_ms']:.2f}",
        f"{metrics['App_Apply_ms']:.2f}",
        f"{metrics['Protocol_Internal_ms']:.2f}",
        f"{metrics['Kronos_PRBC_ms']:.2f}",
        f"{metrics['Kronos_ACS_ms']:.2f}",
        f"{metrics['Kronos_VACS_ms']:.2f}",
        f"{metrics['Kronos_VOTE_ms']:.2f}",
        f"{metrics['Kronos_LD_ms']:.2f}",
        f"{metrics['Kronos_SIGN_ms']:.2f}",
        f"{metrics['Raft_Quorum_ms']:.2f}",
        f"{metrics['Matched_Lines']}",
        f"{metrics['Intra_Lines']}",
        f"{metrics['Cross_Lines']}",
        f"{metrics['Measure_Matched_Lines']}",
    ]

    if not existing_csv_is_compatible(out_csv):
        backup_bad_csv(out_csv, "CSV header or existing rows do not match the current schema")

    needs_header = not out_csv.exists() or out_csv.stat().st_size == 0
    with out_csv.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if needs_header:
            writer.writerow(HEADER)
        writer.writerow(row)

    print(",".join(map(str, row)))


if __name__ == "__main__":
    main()
