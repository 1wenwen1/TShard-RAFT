#!/usr/bin/env python3
"""
EC shard-recovery fault timeline plot (per-second CSV from append_csv.py --per-second).

Usage:
    python3 plot_fault_timeline.py <per_second_csv> [--output-dir <dir>]

Produces two PNGs:
    - fault_tps_timeline.png   (TPS_1s and InFlight vs time)
    - fault_latency_timeline.png (avg_lat, p50, p99 vs time)
"""

import argparse
import csv
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
from matplotlib.patches import Patch


# ---- colour palette ----
PHASE_BG = {
    "steady":         "#c8e6c9",   # light green
    "crash":          "#ffcdd2",   # light red
    "recovery":       "#fff9c4",   # light yellow
    "shard_crash":    "#ffcdd2",   # light red (same as crash)
    "shard_recovery": "#e1bee7",   # light purple -- visually distinct from leader crash recovery
    "unknown":        "#eceff1",   # light grey
}

LINE_TPM = "#1565c0"          # TPS main
LINE_INF = "#e65100"          # in-flight
LINE_AVG = "#1565c0"          # avg latency
LINE_P50 = "#2e7d32"          # p50
LINE_P99 = "#c62828"          # p99
LINE_DROP = "#b71c1c"        # DROP drop-line
LINE_RESTORE = "#1565c0"     # RESTORE drop-line


def load_csv(path: str):
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            # server-side P50/P90 (per-second window, clean -- from appended columns)
            s_p50 = int(r.get("Server_P50_us", 0) or 0) / 1000.0
            s_p90 = int(r.get("Server_P90_us", 0) or 0) / 1000.0
            t = int(r["Time_s"])
            rows.append({
                "t":   t,
                "inf": int(r["InFlight"]),
                "t1s": int(r["TPS_1s"]),
                "l_avg": int(r["Latency_avg_us"]) / 1000.0,
                "l_p50": int(r["Latency_p50_us"]) / 1000.0,
                "l_p99": int(r["Latency_p99_us"]) / 1000.0,
                "s_p50": s_p50,
                "s_p90": s_p90,
                "ph":  r["Phase"],
            })
    return rows


def has_server_latency(rows):
    """True if at least one server-side per-second P50/P90 is populated."""
    return any(r["s_p50"] > 0 or r["s_p90"] > 0 for r in rows)


def phase_bands(rows):
    """Return [(x0, x1, phase), ...] from row phase transitions."""
    bands = []
    cur = rows[0]["ph"]
    x0 = rows[0]["t"] - 0.5
    for i in range(1, len(rows)):
        if rows[i]["ph"] != cur:
            bands.append((x0, rows[i - 1]["t"] + 0.5, cur))
            cur = rows[i]["ph"]
            x0 = rows[i]["t"] - 0.5
    bands.append((x0, rows[-1]["t"] + 0.5, cur))
    return bands


def draw_bands(ax, bands):
    for x0, x1, ph in bands:
        ax.axvspan(x0, x1, facecolor=PHASE_BG.get(ph, "#eceff1"),
                   edgecolor="none", alpha=0.35, zorder=0)


def phase_patches():
    return [Patch(facecolor=PHASE_BG[p], alpha=0.35, label=p)
            for p in ("steady", "crash", "recovery")]


# ---- TPS plot ----
def plot_tps(rows, out_path):
    fig, ax1 = plt.subplots(figsize=(15, 5.2))
    bands = phase_bands(rows)
    draw_bands(ax1, bands)

    t  = [r["t"] for r in rows]
    t1 = [r["t1s"] for r in rows]
    inf = [r["inf"] for r in rows]

    l1, = ax1.plot(t, t1, "o-", color=LINE_TPM, lw=1.6, ms=4.5, label="TPS 1 s")
    ax1.set_ylabel("TPS (1-second)", fontsize=11, color=LINE_TPM)
    ax1.tick_params(axis="y", labelcolor=LINE_TPM)
    ax1.set_ylim(0, max(t1) * 1.30)
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:,.0f}"))

    ax2 = ax1.twinx()
    l2, = ax2.plot(t, inf, "s--", color=LINE_INF, lw=1.1, ms=3.2,
                   alpha=0.72, label="InFlight")
    ax2.set_ylabel("In-Flight", fontsize=11, color=LINE_INF)
    ax2.tick_params(axis="y", labelcolor=LINE_INF)
    ax2.set_ylim(0, max(inf) * 1.35)
    ax2.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:,.0f}"))

    # DROP / RESTORE vertical lines
    ax1.axvline(10, color=LINE_DROP, lw=1.5, ls="--", alpha=0.7)
    ax1.axvline(25, color=LINE_RESTORE, lw=1.5, ls="--", alpha=0.7)
    ax1.text(10.2, ax1.get_ylim()[1] * 0.96, "DROP\nleader",
             fontsize=8, color=LINE_DROP, va="top", fontweight="bold")
    ax1.text(25.2, ax1.get_ylim()[1] * 0.96, "RESTORE\nold leader\n-> follower",
             fontsize=8, color=LINE_RESTORE, va="top", fontweight="bold")

    # Legend
    handles = phase_patches() + [l1, l2]
    labels = ["steady", "crash", "recovery", "TPS (1 s)", "In-Flight"]
    ax1.legend(handles=handles, labels=labels, loc="upper left",
               fontsize=8.5, ncol=5)

    ax1.set_xlim(t[0] - 0.5, t[-1] + 0.5)
    ax1.grid(True, alpha=0.25)
    ax1.set_title("TPS & In-Flight vs Time -- Fault Injection (5 shards x 40 replicas, QPS=5000, WAN=100 ms)",
                  fontsize=13, fontweight="bold")
    ax1.set_xlabel("Measurement second", fontsize=11)

    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  TPS  -> {out_path}")


# ---- Latency plot ----
def plot_latency(rows, out_path):
    fig, ax = plt.subplots(figsize=(15, 5.2))
    bands = phase_bands(rows)
    draw_bands(ax, bands)

    t      = [r["t"] for r in rows]
    l_avg  = [r["l_avg"] for r in rows]
    s_p50  = [r["s_p50"] for r in rows]
    s_p90  = [r["s_p90"] for r in rows]

    # Use server-side per-second P50/P90 when available; otherwise fall back
    # to the client-side bvar::LatencyRecorder (accumulates, no window).
    use_server = has_server_latency(rows)
    p50_label = "p50 (server, per-sec)" if use_server else "p50 (client, all-time -- DO NOT USE)"
    p90_label = "p90 (server, per-sec)" if use_server else "p99 (client, all-time -- DO NOT USE)"
    p50_vals  = [r["s_p50"] for r in rows] if use_server else [r["l_p50"] for r in rows]
    p90_vals  = [r["s_p90"] for r in rows] if use_server else [r["l_p99"] for r in rows]

    ax.plot(t, l_avg, "o-", color=LINE_AVG, lw=1.6, ms=4.5, label="avg latency (client, 1s window)")
    ax.plot(t, p50_vals, "s-", color=LINE_P50, lw=1.2, ms=3.5, label=p50_label)
    ax.plot(t, p90_vals, "D-", color=LINE_P99, lw=1.2, ms=3.5, label=p90_label)

    # DROP / RESTORE
    y_top = max((v for v in (p50_vals + p90_vals + l_avg) if v > 0), default=1000) * 1.25
    ax.axvline(10, color=LINE_DROP, lw=1.5, ls="--", alpha=0.7)
    ax.axvline(25, color=LINE_RESTORE, lw=1.5, ls="--", alpha=0.7)
    ax.text(10.2, y_top * 1.08, "DROP\nleader",
            fontsize=8, color=LINE_DROP, va="top", fontweight="bold")
    ax.text(25.2, y_top * 1.08, "RESTORE\nold leader\n-> follower",
            fontsize=8, color=LINE_RESTORE, va="top", fontweight="bold")

    # ---- root-cause annotation ----
    # Identify the spike onset: the first second where avg_lat > 3x crash-phase avg.
    crash_lats = [r["l_avg"] for r in rows if r["ph"] == "crash" and r["l_avg"] > 0]
    thr = (sum(crash_lats) / len(crash_lats)) * 3 if crash_lats else 400 * 3
    spike_t = None
    for r in rows:
        if r["ph"] == "recovery" and r["l_avg"] > thr:
            spike_t = r["t"]
            break
    if spike_t is not None:
        # Vertical line + text box
        ax.axvline(spike_t, color="#7b1fa2", lw=1.2, ls=":", alpha=0.7)
        ax.annotate(
            "backlog drain:\nRESTORE race +\ntimeout cascade",
            xy=(spike_t, y_top * 0.82),
            fontsize=7.5, color="#4a148c",
            ha="left", va="top",
            bbox=dict(boxstyle="round,pad=0.3", facecolor="#f3e5f5",
                      edgecolor="#ce93d8", alpha=0.85),
        )

    ax.set_ylim(bottom=0, top=y_top)
    ax.set_xlabel("Measurement second", fontsize=11)
    ax.set_ylabel("Latency (ms)", fontsize=11)
    ax.set_xlim(t[0] - 0.5, t[-1] + 0.5)
    ax.grid(True, alpha=0.25)
    ax.set_title("Latency vs Time -- Fault Injection (5 shards x 40 replicas, QPS=5000, WAN=100 ms)",
                 fontsize=13, fontweight="bold")

    # Legend
    h1 = phase_patches()
    handles = ax.get_legend_handles_labels()[0]
    labels  = ax.get_legend_handles_labels()[1]
    ax.legend(handles=h1 + handles,
              labels=["steady", "crash", "recovery"] + labels,
              loc="upper left", fontsize=8.5, ncol=6)

    fig.tight_layout()
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Lat  -> {out_path}")


# ---- main ----
def main():
    parser = argparse.ArgumentParser(description="Plot fault-inject per-second CSV")
    parser.add_argument("csv", help="per-second CSV")
    parser.add_argument("--output-dir", "-o", default="",
                        help="Output dir (default: same as CSV)")
    args = parser.parse_args()

    csv_path = Path(args.csv)
    if not csv_path.exists():
        print(f"Error: CSV not found: {csv_path}", file=sys.stderr)
        sys.exit(1)

    out_dir = Path(args.output_dir) if args.output_dir else csv_path.parent
    out_dir.mkdir(parents=True, exist_ok=True)

    rows = load_csv(str(csv_path))
    if not rows:
        print(f"Error: no rows in {csv_path}", file=sys.stderr)
        sys.exit(1)

    print(f"Loaded {len(rows)} rows  t in [{rows[0]['t']}..{rows[-1]['t']}]  "
          f"phases={sorted(set(r['ph'] for r in rows))}")

    plot_tps(rows, str(out_dir / "fault_tps_timeline.png"))
    plot_latency(rows, str(out_dir / "fault_latency_timeline.png"))
    print("Done.")


if __name__ == "__main__":
    main()
