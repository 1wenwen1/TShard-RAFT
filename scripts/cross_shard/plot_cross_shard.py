#!/usr/bin/env python3
"""
cross_shard/plot_cross_shard.py — Cross-shard transaction ratio vs TPS/Latency bar charts.

用法:
  python cross_shard/plot_cross_shard.py --csv scalability/cross_shard/WAN/cross_shard.csv
  python cross_shard/plot_cross_shard.py  (uses default path)

生成:
  - cross_shard_tps_comparison.png
  - cross_shard_latency_comparison.png

说明:
  - X 轴: Cross-Shard Ratio % (0, 10, 30, 50, 70, 100)
  - 每组柱子: 不同节点规模 (100, 200, 500, 1000)
  - 纵轴: Server_All_TPS 或 P90_Latency_ms
"""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent.parent.parent  # repo root
DEFAULT_CSV = ROOT / "scalability" / "cross_shard" / "WAN" / "cross_shard.csv"
TPS_COLUMN = "Server_All_TPS"
NUMERIC_COLUMNS = [
    "Target_QPS", "Shards", "Payload", "Batch",
    "Real_TPS", TPS_COLUMN, "P90_Latency_ms", "P90_Intra_ms", "P90_Cross_ms",
]

NODE_ORDER = [100, 200, 500, 1000]
COLORS = ["#2563eb", "#16a34a", "#dc2626", "#ea580c"]

TPS_OUTPUT = "cross_shard_tps_comparison.png"
LATENCY_OUTPUT = "cross_shard_latency_comparison.png"


def extract_cross_ratio(params: str) -> float:
    """从 Params 字段提取 cross_ratio 值."""
    if not params or params == "None":
        return 0.0
    for part in params.split(";"):
        if "=" in part:
            k, _, v = part.partition("=")
            if k.strip() == "cross_ratio":
                try:
                    return float(v.strip())
                except ValueError:
                    return 0.0
    return 0.0


def load_results(csv_path: Path):
    if not csv_path.exists():
        raise SystemExit(f"missing CSV: {csv_path}")

    df = pd.read_csv(csv_path, keep_default_na=False)

    # Auto-detect latency column: prefer P90_Cross_ms (new CSV), fall back to P90_Latency_ms (legacy)
    if "P90_Cross_ms" in df.columns:
        latency_col = "P90_Cross_ms"
    elif "P90_Latency_ms" in df.columns:
        latency_col = "P90_Latency_ms"
    else:
        raise SystemExit("CSV is missing both P90_Cross_ms and P90_Latency_ms columns")

    required = {"Model", "Nodes", TPS_COLUMN, latency_col}
    missing = sorted(required - set(df.columns))
    if missing:
        raise SystemExit(f"CSV is missing columns: {', '.join(missing)}")

    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df["Nodes"] = pd.to_numeric(df["Nodes"], errors="coerce")

    if "Params" in df.columns:
        df["cross_ratio"] = df["Params"].apply(extract_cross_ratio)
    else:
        df["cross_ratio"] = 0.0

    df = df.dropna(subset=["Model", TPS_COLUMN, latency_col, "Nodes", "cross_ratio"])
    df = df[(df[TPS_COLUMN] > 0) & (df[latency_col] >= 0)]

    value_cols = [c for c in NUMERIC_COLUMNS if c in df.columns] + [TPS_COLUMN, latency_col]
    value_cols = list(set(value_cols))
    df = df.groupby(["Nodes", "cross_ratio"], as_index=False)[value_cols].mean()

    if df.empty:
        raise SystemExit("no valid rows to plot")
    return df, latency_col


def plot_cross_shard(df, out_dir: Path, value_col: str, ylabel: str, title: str, output_name: str):
    fig, ax = plt.subplots(figsize=(11, 6))

    cross_ratios = sorted(df["cross_ratio"].unique())
    cr_labels = [f"{int(cr)}%" for cr in cross_ratios]
    x_positions = list(range(len(cross_ratios)))

    present_nodes = [n for n in NODE_ORDER if n in set(df["Nodes"].astype(int))]
    present_nodes += [n for n in sorted(set(df["Nodes"].astype(int))) if n not in present_nodes]

    bar_width = min(0.78 / max(len(present_nodes), 1), 0.2)

    for i, node_count in enumerate(present_nodes):
        series = df[df["Nodes"].astype(int) == node_count]
        vals = dict(zip(series["cross_ratio"], series[value_col]))
        heights = [vals.get(cr, 0) for cr in cross_ratios]
        offsets = [pos + (i - (len(present_nodes) - 1) / 2) * bar_width for pos in x_positions]
        ax.bar(offsets, heights, width=bar_width, color=COLORS[i % len(COLORS)],
               label=f"{node_count} nodes")

    ax.set_title(title, fontsize=13, fontweight="bold")
    ax.set_xlabel("Cross-Shard Transaction Ratio (%)", fontsize=11)
    ax.set_ylabel(ylabel, fontsize=11)
    ax.set_xticks(x_positions)
    ax.set_xticklabels(cr_labels)
    ax.grid(True, axis="y", linestyle="--", alpha=0.5)
    ax.legend(loc="best", fontsize=9)
    fig.tight_layout()

    out_path = out_dir / output_name
    fig.savefig(out_path, dpi=220)
    plt.close(fig)
    print(f"Saved {output_name} -> {out_path}")


def main():
    parser = argparse.ArgumentParser(description="Plot cross-shard ratio bar charts")
    parser.add_argument("--csv", default=str(DEFAULT_CSV),
                        help=f"Path to cross_shard.csv (default: {DEFAULT_CSV})")
    parser.add_argument("--out-dir", default=None,
                        help="Directory for plot images (default: same dir as --csv)")
    args = parser.parse_args()

    csv_path = Path(args.csv)
    out_dir = Path(args.out_dir) if args.out_dir else csv_path.parent
    out_dir.mkdir(parents=True, exist_ok=True)

    df, latency_col = load_results(csv_path)

    plot_cross_shard(df, out_dir, TPS_COLUMN, "Server TPS",
                     "Throughput vs Cross-Shard Ratio (WAN, 10000 QPS/shard)",
                     TPS_OUTPUT)
    plot_cross_shard(df, out_dir, latency_col, "P90 Latency (ms)",
                     "Latency vs Cross-Shard Ratio (WAN, 10000 QPS/shard)",
                     LATENCY_OUTPUT)


if __name__ == "__main__":
    main()
