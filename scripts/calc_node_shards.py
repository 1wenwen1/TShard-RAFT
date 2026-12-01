#!/usr/bin/env python3
"""Shard-size solver used by cluster_experiment_auto.sh.

Given a fixed cluster budget (total nodes N), an adversarial ratio and a target
confidence, find the smallest per-shard size m such that the probability of
EVERY shard staying safe stays above the target, then report the shard count
k = floor(N / m).

Per-shard failure probability is the hypergeometric tail

    Pr[X > f] = sum_{i=f+1..m} C(F,i) * C(N-F, m-i) / C(N,m),  f = floor(t*m)

and the global confidence over k equal-size shards is (1 - Pr[X > f])^k.

Thresholds follow the paper table (safety f_S / liveness f_L):

    teeshard   1.00 / 0.49
    ahl        0.49 / 0.49
    gearbox    0.35 / 0.32   (conservative row)

Shards are sized for liveness by default (-mode liveness); pass
-mode safety or -mode both to also require the safety threshold.

Examples
--------
    python3 calc_node_shards.py --model default --total-nodes 100 --field shards
    python3 calc_node_shards.py --model gearbox --total-nodes 1000 \\
        --byzantine-ratio 0.25 --target-prob 0.9999 --field all
"""

import argparse
import math
import sys

# model name -> (safety_threshold, liveness_threshold)
PROTOCOLS = {
    "teeshard": (1.00, 0.49),
    "default": (1.00, 0.49),
    "ahl": (0.49, 0.49),
    "gearbox": (0.35, 0.32),
}

_LOG_CHOOSE_CACHE = {}


def log_choose(n, k):
    if k < 0 or k > n:
        return float("-inf")
    k = min(k, n - k)
    key = (n, k)
    cached = _LOG_CHOOSE_CACHE.get(key)
    if cached is None:
        cached = math.lgamma(n + 1) - math.lgamma(k + 1) - math.lgamma(n - k + 1)
        _LOG_CHOOSE_CACHE[key] = cached
    return cached


def hyper_tail(nodes, bad, shard_size, threshold):
    """Pr[a shard of `shard_size` draws more than floor(threshold*m) bad nodes]."""
    f = math.floor(threshold * shard_size + 1e-12)
    lo = max(f + 1, shard_size - (nodes - bad))
    hi = min(shard_size, bad)
    if lo > hi:
        return 0.0
    den = log_choose(nodes, shard_size)
    logs = [
        log_choose(bad, i) + log_choose(nodes - bad, shard_size - i) - den
        for i in range(lo, hi + 1)
    ]
    m = max(logs)
    return math.exp(m) * sum(math.exp(x - m) for x in logs)


def global_confidence(nodes, bad, shard_size, threshold):
    shards = nodes // shard_size
    p_fail = hyper_tail(nodes, bad, shard_size, threshold)
    return shards, p_fail, (1.0 - p_fail) ** shards


def find_min_shard(nodes, bad, threshold, target):
    """Smallest m whose global confidence reaches `target`; else the best m seen."""
    best = None
    for shard_size in range(1, nodes + 1):
        shards, p_fail, conf = global_confidence(nodes, bad, shard_size, threshold)
        if shards >= 1 and conf >= target:
            return shard_size, shards, p_fail, conf, True
        if best is None or conf > best[3]:
            best = (shard_size, shards, p_fail, conf, False)
    return best


def parse_confidence(value):
    if value.startswith("1-2^-"):
        return 1.0 - 2.0 ** (-int(value[len("1-2^-"):]))
    return float(value)


def solve(model, nodes, byzantine_ratio, target, mode):
    if model not in PROTOCOLS:
        raise SystemExit(
            "[calc_node_shards] unknown model '%s'; choose from %s"
            % (model, ", ".join(sorted(PROTOCOLS)))
        )
    f_safety, f_liveness = PROTOCOLS[model]
    bad = math.floor(nodes * byzantine_ratio + 1e-12)

    thresholds = []
    if mode in ("safety", "both"):
        thresholds.append(f_safety)
    if mode in ("liveness", "both"):
        thresholds.append(f_liveness)

    # Replicas must satisfy every required threshold: take the largest m.
    best = None
    for threshold in thresholds:
        candidate = find_min_shard(nodes, bad, threshold, target) + (threshold,)
        if best is None or candidate[0] > best[0]:
            best = candidate

    shard_size, shards, p_fail, conf, feasible, threshold = best
    return {
        "model": model,
        "total_nodes": nodes,
        "byzantine_nodes": bad,
        "threshold": threshold,
        "replicas": shard_size,
        "shards": shards,
        "leftover": nodes - shard_size * shards,
        "per_shard_fail": p_fail,
        "confidence": conf,
        "target": target,
        "feasible": feasible,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--model", default="default",
                        help="teeshard (alias: default), ahl, or gearbox")
    parser.add_argument("--total-nodes", type=int, required=True)
    parser.add_argument("--byzantine-ratio", type=float, default=0.25)
    parser.add_argument("--target-prob", default="0.9999",
                        help="Float, or the paper form 1-2^-30")
    parser.add_argument("--mode", choices=["liveness", "safety", "both"],
                        default="liveness")
    parser.add_argument("--field", default="shards",
                        choices=["shards", "replicas", "leftover", "confidence", "all"],
                        help="'shards'/'replicas' print a bare integer for shell use")
    args = parser.parse_args()

    result = solve(args.model, args.total_nodes, args.byzantine_ratio,
                   parse_confidence(args.target_prob), args.mode)

    if args.field == "shards":
        print(result["shards"])
    elif args.field == "replicas":
        print(result["replicas"])
    elif args.field == "leftover":
        print(result["leftover"])
    elif args.field == "confidence":
        print("%.12g" % result["confidence"])
    else:
        status = "ok" if result["feasible"] else "infeasible-best-effort"
        print(
            "model=%(model)s N=%(total_nodes)d F=%(byzantine_nodes)d "
            "threshold=%(threshold).4f m=%(replicas)d k=%(shards)d "
            "leftover=%(leftover)d per_shard_fail=%(per_shard_fail).6e "
            "global=%(confidence).12g target=%(target).12g %(status)s"
            % dict(result, status=status)
        )

    if not result["feasible"]:
        # Still print the best attainable point; the caller (a shell runner under
        # `set -e`) needs a number, not a non-zero exit.
        print("[calc_node_shards] warning: target not reachable at this node budget",
              file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
