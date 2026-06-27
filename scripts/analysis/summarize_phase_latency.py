#!/usr/bin/env python3
import argparse
import glob
import os
import re
from statistics import mean


KEY_US = re.compile(r"([A-Za-z_]+)=(-?\d+)us")
PHASES = [
    "Latency",
    "PhaseSum",
    "Client_RPC",
    "Ingress_Queue",
    "Batch_Wait",
    "Block_Build",
    "Consensus_Commit",
    "App_Apply",
    "Protocol_Internal",
    "Kronos_PRBC",
    "Kronos_ACS",
    "Kronos_VACS",
]


def percentile(values, pct):
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * pct))
    return ordered[idx] / 1000.0


def parse_logs(log_glob):
    rows = []
    for path in glob.glob(log_glob):
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if "E2E-Latency" not in line:
                    continue
                values = {k: int(v) for k, v in KEY_US.findall(line)}
                if "Latency" not in values:
                    continue
                rows.append(values)
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--log-glob", default="runtime/*_merged/server.log")
    args = parser.parse_args()

    rows = parse_logs(args.log_glob)
    print(f"rows={len(rows)} log_glob={args.log_glob}")
    if not rows:
        return

    for phase in PHASES:
        vals = [row.get(phase, 0) for row in rows]
        print(
            f"{phase:18s} avg_ms={mean(vals)/1000.0:.3f} "
            f"p50_ms={percentile(vals, 0.50):.3f} "
            f"p90_ms={percentile(vals, 0.90):.3f}"
        )

    closure = [row.get("Latency", 0) - row.get("PhaseSum", 0) for row in rows]
    print(
        f"{'Closure_Error':18s} avg_ms={mean(closure)/1000.0:.3f} "
        f"p50_ms={percentile(closure, 0.50):.3f} "
        f"p90_ms={percentile(closure, 0.90):.3f}"
    )


if __name__ == "__main__":
    main()
