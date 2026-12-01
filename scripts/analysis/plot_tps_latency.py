#!/usr/bin/env python3
"""TPS vs latency plot for the TEEShard experiment CSV.

Reads the schema written by append_csv.py (Model, Target_QPS, Shards, Nodes,
Real_TPS, P90_Latency_ms, ...) and draws one line per model.

Usage
-----
    python3 analysis/plot_tps_latency.py                     # ./experiment_results.csv
    python3 analysis/plot_tps_latency.py --csv runtime_stats/experiment_results.csv \
        --out-dir runtime_stats --models default,gearbox,ahl

With no arguments it falls back to the historical behaviour of reading
experiment_results.csv from the current directory.
"""

import argparse
import os
import sys

try:
    import pandas as pd
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError as exc:  # pragma: no cover - dependency hint only
    sys.stderr.write(
        "plot_tps_latency.py needs pandas and matplotlib:\n"
        "  python3 -m pip install pandas matplotlib\n"
        "(%s)\n" % exc
    )
    sys.exit(1)

COLORS = ["olivedrab", "coral", "darkslateblue", "darkkhaki",
          "steelblue", "peru", "mediumpurple", "seagreen"]


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Plot MAX throughput vs P90 latency")
    parser.add_argument("--csv", default="experiment_results.csv",
                        help="aggregated results CSV (default: ./experiment_results.csv)")
    parser.add_argument("--out-dir", default=".",
                        help="directory for latency_vs_throughput.png (default: .)")
    parser.add_argument("--models", default="",
                        help="comma-separated Model filter, e.g. default,gearbox,ahl")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)

    if not os.path.exists(args.csv):
        print("No CSV found at", args.csv)
        return 1

    df = pd.read_csv(args.csv)
    if df.empty:
        print("CSV is empty.")
        return 1

    for column in ("Model", "Real_TPS", "P90_Latency_ms"):
        if column not in df.columns:
            print("CSV is missing required column: %s" % column)
            return 1

    if args.models:
        wanted = [m.strip() for m in args.models.split(",") if m.strip()]
        if wanted:
            df = df[df["Model"].isin(wanted)]
            if df.empty:
                print("No rows left after filtering models: %s" % ",".join(wanted))
                return 1

    os.makedirs(args.out_dir, exist_ok=True)

    plt.figure(figsize=(10, 6))
    grouped = df.groupby("Model") if "Model" in df.columns else [("all", df)]

    for idx, (model, group) in enumerate(sorted(grouped, key=lambda kv: str(kv[0]))):
        group = group.sort_values(by="Real_TPS")
        nodes = int(group["Nodes"].iloc[-1]) if "Nodes" in group.columns else 0
        label = "%s\n%d Nodes" % (model, nodes) if nodes else str(model)
        plt.plot(group["Real_TPS"] / 1000.0, group["P90_Latency_ms"],
                 marker="x", linestyle="-", linewidth=2,
                 color=COLORS[idx % len(COLORS)], label=label)

    plt.yscale("log")
    plt.xlabel("MAX throughput (KTPS)", fontsize=14, fontweight="bold")
    plt.ylabel("Latency (ms)", fontsize=14, fontweight="bold")
    plt.grid(True, which="both", ls="-", color="0.85")
    plt.legend(loc="upper right", ncol=1, fontsize=10, frameon=True)

    out_png = os.path.join(args.out_dir, "latency_vs_throughput.png")
    plt.savefig(out_png, dpi=300, bbox_inches="tight")
    plt.close()
    print(f"Latency vs. Throughput graph saved to {out_png}")

    print("=========================================")
    print("Summary Table:")
    print(df.to_string(index=False))
    print("=========================================")
    return 0


if __name__ == "__main__":
    sys.exit(main())
