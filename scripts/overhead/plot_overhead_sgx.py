#!/usr/bin/env python3
"""
overhead/plot_overhead_sgx.py — SGX overhead: TPS/Latency bar charts (SGX on vs off).

用法:
  python overhead/plot_overhead_sgx.py --csv scalability/overhead/WAN/overhead_sgx.csv
  python overhead/plot_overhead_sgx.py  (uses default path)

生成:
  - overhead_sgx_tps_comparison.png
  - overhead_sgx_latency_comparison.png

说明:
  - X 轴: 节点数 (100, 200, 500, 1000)
  - 每组柱子: SGX off / SGX on
  - 纵轴: Server_All_TPS 或 P90_Latency_ms
  - 从 Params 字段提取 sgx_mode 区分 on/off
"""

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent.parent.parent  # repo root
DEFAULT_CSV = ROOT / "scalability" / "overhead" / "WAN" / "overhead_sgx.csv"
TPS_COLUMN = "Server_All_TPS"
NUMERIC_COLUMNS = [
    "Target_QPS", "Shards", "Payload", "Batch",
    "Real_TPS", TPS_COLUMN, "P90_Latency_ms",
]

NODE_ORDER = [100, 200, 500, 1000]
SGX_MODES = ["off", "on"]
MODE_LABELS = {"off": "SGX Off", "on": "SGX On"}
MODE_COLORS = {"off": "#16a34a", "on": "#dc2626"}

TPS_OUTPUT = "overhead_sgx_tps_comparison.png"
LATENCY_OUTPUT = "overhead_sgx_latency_comparison.png"


def extract_sgx_mode(params: str) -> str:
    """从 Params 字段提取 sgx_mode 值 (off/on)."""
    if not params or params == "None":
        return "off"
    for part in params.split(";"):
        if "=" in part:
            k, _, v = part.partition("=")
            if k.strip() == "sgx_mode":
                return v.strip().lower()
    return "off"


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
        df["sgx_mode"] = df["Params"].apply(extract_sgx_mode)
    else:
        df["sgx_mode"] = "off"

    df = df.dropna(subset=["Model", TPS_COLUMN, "P90_Latency_ms", "Nodes", "sgx_mode"])
    df = df[(df[TPS_COLUMN] > 0) & (df["P90_Latency_ms"] >= 0)]

    value_cols = [c for c in NUMERIC_COLUMNS if c in df.columns] + [TPS_COLUMN, "P90_Latency_ms"]
    value_cols = list(set(value_cols))
    df = df.groupby(["Nodes", "sgx_mode"], as_index=False)[value_cols].mean()

    if df.empty:
        raise SystemExit("no valid rows to plot")
    return df


def plot_overhead_sgx(df, out_dir: Path, value_col: str, ylabel: str, title: str, output_name: str):
    fig, ax = plt.subplots(figsize=(9, 5.5))

    nodes_present = [n for n in NODE_ORDER if n in set(df["Nodes"].astype(int))]
    nodes_present += [n for n in sorted(set(df["Nodes"].astype(int))) if n not in nodes_present]
    x_positions = list(range(len(nodes_present)))

    modes_present = [m for m in SGX_MODES if m in set(df["sgx_mode"])]
    bar_width = min(0.7 / max(len(modes_present), 1), 0.28)

    for i, mode in enumerate(modes_present):
        series = df[df["sgx_mode"] == mode]
        vals = dict(zip(series["Nodes"].astype(int), series[value_col]))
        heights = [vals.get(n, 0) for n in nodes_present]
        offsets = [pos + (i - (len(modes_present) - 1) / 2) * bar_width for pos in x_positions]
        ax.bar(offsets, heights, width=bar_width,
               color=MODE_COLORS.get(mode, "#888888"),
               label=MODE_LABELS.get(mode, mode))

    ax.set_title(title, fontsize=13, fontweight="bold")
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
    parser = argparse.ArgumentParser(description="Plot SGX overhead bar charts")
    parser.add_argument("--csv", default=str(DEFAULT_CSV),
                        help=f"Path to overhead_sgx.csv (default: {DEFAULT_CSV})")
    parser.add_argument("--out-dir", default=None,
                        help="Directory for plot images (default: same dir as --csv)")
    args = parser.parse_args()

    csv_path = Path(args.csv)
    out_dir = Path(args.out_dir) if args.out_dir else csv_path.parent
    out_dir.mkdir(parents=True, exist_ok=True)

    df = load_results(csv_path)

    plot_overhead_sgx(df, out_dir, TPS_COLUMN, "Server TPS",
                      "Throughput: SGX On vs Off (WAN, 10000 QPS/shard)",
                      TPS_OUTPUT)
    plot_overhead_sgx(df, out_dir, "P90_Latency_ms", "P90 Latency (ms)",
                      "Latency: SGX On vs Off (WAN, 10000 QPS/shard)",
                      LATENCY_OUTPUT)


if __name__ == "__main__":
    main()
