#!/usr/bin/env python3
"""
overhead/plot_overhead_ec.py — EC overhead: TPS/Latency bar charts (EC on vs off).

用法:
  python overhead/plot_overhead_ec.py --csv scalability/overhead/WAN/overhead_ec.csv
  python overhead/plot_overhead_ec.py  (uses default path)

生成:
  - overhead_ec_tps_comparison.png
  - overhead_ec_latency_comparison.png

说明:
  - X 轴: 节点数 (100, 200, 500, 1000)
  - 每组柱子: EC off / EC on
  - 纵轴: Server_All_TPS 或 P90_Latency_ms
  - 从 Params 字段提取 ec_mode 区分 on/off
  - Title 标注 EC 参数 (K, M)
"""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent.parent.parent  # repo root
DEFAULT_CSV = ROOT / "scalability" / "overhead" / "WAN" / "overhead_ec.csv"
TPS_COLUMN = "Server_All_TPS"
NUMERIC_COLUMNS = [
    "Target_QPS", "Shards", "Payload", "Batch",
    "Real_TPS", TPS_COLUMN, "P90_Latency_ms",
]

NODE_ORDER = [100, 200, 500, 1000]
EC_MODES = ["off", "on"]
MODE_LABELS = {"off": "EC Off", "on": "EC On"}
MODE_COLORS = {"off": "#16a34a", "on": "#7c3aed"}

TPS_OUTPUT = "overhead_ec_tps_comparison.png"
LATENCY_OUTPUT = "overhead_ec_latency_comparison.png"


def parse_ec_params(params: str):
    """从 Params 字段提取 ec_mode, ec_k, ec_m."""
    ec_mode = "off"
    ec_k = 0
    ec_m = 0
    if not params or params == "None":
        return ec_mode, ec_k, ec_m
    for part in params.split(";"):
        if "=" in part:
            k, _, v = part.partition("=")
            k = k.strip()
            v = v.strip()
            if k == "ec_mode":
                ec_mode = v.lower()
            elif k == "ec_k":
                try:
                    ec_k = int(v)
                except ValueError:
                    pass
            elif k == "ec_m":
                try:
                    ec_m = int(v)
                except ValueError:
                    pass
    return ec_mode, ec_k, ec_m


def load_results(csv_path: Path):
    if not csv_path.exists():
        raise SystemExit(f"missing CSV: {csv_path}")

    df = pd.read_csv(csv_path, keep_default_na=False)
    required = {"Model", "Nodes", TPS_COLUMN, "P90_Latency_ms"}
    missing = sorted(required - set(df.columns))
    if missing:
        raise SystemExit(f"CSV is missing columns: {', '.join(missing)}")

    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df["Nodes"] = pd.to_numeric(df["Nodes"], errors="coerce")

    if "Params" in df.columns:
        parsed = df["Params"].apply(parse_ec_params)
        df["ec_mode"] = parsed.apply(lambda x: x[0])
        df["ec_k"] = parsed.apply(lambda x: x[1])
        df["ec_m"] = parsed.apply(lambda x: x[2])
    else:
        df["ec_mode"] = "off"
        df["ec_k"] = 0
        df["ec_m"] = 0

    df = df.dropna(subset=["Model", TPS_COLUMN, "P90_Latency_ms", "Nodes", "ec_mode"])
    df = df[(df[TPS_COLUMN] > 0) & (df["P90_Latency_ms"] >= 0)]

    value_cols = [c for c in NUMERIC_COLUMNS if c in df.columns] + [TPS_COLUMN, "P90_Latency_ms"]
    value_cols = list(set(value_cols))
    df = df.groupby(["Nodes", "ec_mode"], as_index=False)[value_cols].mean()

    if df.empty:
        raise SystemExit("no valid rows to plot")
    return df


def get_ec_note(df) -> str:
    """提取 EC 参数用于 title 标注."""
    if "ec_k" in df.columns and "ec_m" in df.columns:
        ec_on = df[df["ec_mode"] == "on"]
        if not ec_on.empty:
            k = int(ec_on["ec_k"].iloc[0])
            m = int(ec_on["ec_m"].iloc[0])
            return f"EC(K={k}, M={m})"
    return ""


def plot_overhead_ec(df, out_dir: Path, value_col: str, ylabel: str, title: str, output_name: str):
    fig, ax = plt.subplots(figsize=(9, 5.5))

    nodes_present = [n for n in NODE_ORDER if n in set(df["Nodes"].astype(int))]
    nodes_present += [n for n in sorted(set(df["Nodes"].astype(int))) if n not in nodes_present]
    x_positions = list(range(len(nodes_present)))

    modes_present = [m for m in EC_MODES if m in set(df["ec_mode"])]
    bar_width = min(0.7 / max(len(modes_present), 1), 0.28)

    for i, mode in enumerate(modes_present):
        series = df[df["ec_mode"] == mode]
        vals = dict(zip(series["Nodes"].astype(int), series[value_col]))
        heights = [vals.get(n, 0) for n in nodes_present]
        offsets = [pos + (i - (len(modes_present) - 1) / 2) * bar_width for pos in x_positions]
        ax.bar(offsets, heights, width=bar_width,
               color=MODE_COLORS.get(mode, "#888888"),
               label=MODE_LABELS.get(mode, mode))

    ec_note = get_ec_note(df)
    full_title = f"{title}"
    if ec_note:
        full_title += f"\n({ec_note})"
    ax.set_title(full_title, fontsize=13, fontweight="bold")
    ax.set_xlabel("Number of Nodes", fontsize=11)
    ax.set_ylabel(ylabel, fontsize=11)
    ax.set_xticks(x_positions)
    ax.set_xticklabels([str(n) for n in nodes_present])
    ax.grid(True, axis="y", linestyle="--", alpha=0.5)
    ax.legend(loc="best", fontsize=9)
    fig.tight_layout()

    out_path = out_dir / output_name
    fig.savefig(out_path, dpi=220)
    plt.close(fig)
    print(f"Saved {output_name} -> {out_path}")


def main():
    parser = argparse.ArgumentParser(description="Plot EC overhead bar charts")
    parser.add_argument("--csv", default=str(DEFAULT_CSV),
                        help=f"Path to overhead_ec.csv (default: {DEFAULT_CSV})")
    parser.add_argument("--out-dir", default=None,
                        help="Directory for plot images (default: same dir as --csv)")
    args = parser.parse_args()

    csv_path = Path(args.csv)
    out_dir = Path(args.out_dir) if args.out_dir else csv_path.parent
    out_dir.mkdir(parents=True, exist_ok=True)

    df = load_results(csv_path)

    plot_overhead_ec(df, out_dir, TPS_COLUMN, "Server TPS",
                     "Throughput: EC On vs Off (WAN, 10000 QPS/shard)",
                     TPS_OUTPUT)
    plot_overhead_ec(df, out_dir, "P90_Latency_ms", "P90 Latency (ms)",
                     "Latency: EC On vs Off (WAN, 10000 QPS/shard)",
                     LATENCY_OUTPUT)


if __name__ == "__main__":
    main()
