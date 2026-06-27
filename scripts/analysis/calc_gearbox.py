import math
from scipy.stats import hypergeom

def byzantine_count(N: int, s: float = None, x: int = None) -> int:
    """
    N: total nodes
    s: total Byzantine ratio
    x: total Byzantine count
    """
    if x is not None:
        return x
    if s is None:
        raise ValueError("Provide either s or x.")
    return int(round(N * s))


def prob_at_m(
    N: int,
    s: float = None,
    x: int = None,
    m: int = None,
    f: float = None,
    mode: str = "floor",
) -> float:
    """
    Probability that a shard of size m contains at most threshold*f Byzantine nodes.

    mode = "floor" -> max_bad = floor(f*m)
    mode = "ceil"  -> max_bad = ceil(f*m)
    """
    if m is None or f is None:
        raise ValueError("m and f are required.")

    X = byzantine_count(N, s, x)

    if mode == "floor":
        max_bad = math.floor(f * m)
    elif mode == "ceil":
        max_bad = math.ceil(f * m)
    else:
        raise ValueError("mode must be 'floor' or 'ceil'")

    return float(hypergeom.cdf(max_bad, N, X, m))


def find_min_shard_size(
    N: int,
    s: float = None,
    x: int = None,
    fs: float = None,
    target_prob: float = 1 - 2**(-30),
) -> tuple[int | None, float | None]:
    """
    Find minimum shard size m* such that:
        Pr[X <= floor(fs * m)] >= target_prob

    This reproduces the m* values in the table.
    """
    if fs is None:
        raise ValueError("fs is required.")

    X = byzantine_count(N, s, x)

    for m in range(1, N + 1):
        max_bad = math.floor(fs * m)
        p = float(hypergeom.cdf(max_bad, N, X, m))
        if p >= target_prob:
            return m, p

    return None, None


def solve_protocol_row(
    N: int,
    s: float = None,
    x: int = None,
    fs: float = None,
    fl: float = None,
    target_prob: float = 1 - 2**(-30),
) -> dict:
    """
    1) Solve m* from safety threshold fs using floor(fs*m)
    2) Compute:
       - safety_prob_at_m using floor(fs*m)
       - liveness_prob_at_m using ceil(fl*m)

    This matches the published table values much better.
    """
    if fs is None:
        raise ValueError("fs is required.")

    X = byzantine_count(N, s, x)
    m_star, p_s = find_min_shard_size(N=N, x=X, fs=fs, target_prob=target_prob)

    if m_star is None:
        return {
            "N": N,
            "X": X,
            "s": X / N,
            "fs": fs,
            "fl": fl,
            "m_star": None,
            "safety_prob": None,
            "liveness_prob": None,
        }

    result = {
        "N": N,
        "X": X,
        "s": X / N,
        "fs": fs,
        "fl": fl,
        "m_star": m_star,
        "safety_prob": prob_at_m(N, x=X, m=m_star, f=fs, mode="floor"),
    }

    if fl is not None:
        result["liveness_prob"] = prob_at_m(N, x=X, m=m_star, f=fl, mode="ceil")
    else:
        result["liveness_prob"] = None

    return result


def verify_table():
    target = 1 - 2**(-30)

    rows = [
        # name, s, fs, fl, expected_m, expected_liveness_display
        ("Omniledger", 0.25, 1/3, 1/3, 486, "1-2^-30"),
        ("Kronos",     0.25, 1/3, 1/3, 486, "1-2^-30"),
        ("AHL",        0.30, 0.49, 0.49, 182, "1-2^-30"),
        ("GearBox-1",  0.25, 0.35, 0.32, 403, "0.9999"),
        ("GearBox-2",  0.25, 0.57, 0.21, 72,  "0.3422"),
        ("Arete-2",    0.25, 0.57, 0.42, 72,  "0.9999"),
    ]

    print(f"{'Protocol':<12} {'m*':>5} {'safety_prob':>18} {'liveness_prob':>18}")
    print("-" * 60)

    for name, s, fs, fl, expected_m, expected_live in rows:
        ans = solve_protocol_row(
            N=1000,
            s=s,
            fs=fs,
            fl=fl,
            target_prob=target,
        )

        m_star = ans["m_star"]
        p_s = ans["safety_prob"]
        p_l = ans["liveness_prob"]

        print(f"{name:<12} {m_star:>5} {p_s:>18.10f} {p_l:>18.10f}")

        if m_star != expected_m:
            print(f"  [WARN] expected m* = {expected_m}, got {m_star}")

        # Optional display-style checks
        if expected_live == "1-2^-30":
            if p_l < target:
                print(f"  [WARN] expected liveness >= 1-2^-30, got {p_l}")
        else:
            rounded = f"{p_l:.4f}"
            if rounded != expected_live:
                print(f"  [WARN] expected liveness ~ {expected_live}, got {rounded}")


if __name__ == "__main__":
    verify_table()