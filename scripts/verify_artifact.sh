#!/usr/bin/env bash
# ==============================================================================
# verify_artifact.sh — sanity-check a checkout before running experiments
#
# Usage:
#   bash scripts/verify_artifact.sh            # static + binaries + parser
#   bash scripts/verify_artifact.sh --static   # syntax checks only
#
# Exit code 0 = everything passed; 1 = at least one check failed.
# ==============================================================================
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
MODE="${1:-}"

fail=0
ok()   { echo "[ok]   $*"; }
# python3 on Windows is often a Store stub that only prints an error.
PY=""
for cand in python3 python; do
    if command -v "${cand}" >/dev/null 2>&1 && "${cand}" -c 'import sys' >/dev/null 2>&1; then
        PY="${cand}"
        break
    fi
done
bad()  { echo "[FAIL] $*" >&2; fail=$((fail + 1)); }
note() { echo "[note] $*"; }

# ---- 1. Shell syntax --------------------------------------------------------
while IFS= read -r f; do
    if bash -n "$f" 2>/dev/null; then
        :
    else
        bad "shell syntax: ${f#"${REPO_ROOT}/"}"
    fi
done < <(find "${REPO_ROOT}" -name '*.sh' -not -path '*/.git/*' -not -path '*/build/*' -not -path '*/libs/*')
[ "${fail}" -eq 0 ] && ok "all shell scripts parse (bash -n)"

# ---- 2. Python syntax -------------------------------------------------------
if [ -n "${PY}" ]; then
    py_fail=0
    while IFS= read -r f; do
        "${PY}" -m py_compile "$f" 2>/dev/null || { bad "python syntax: ${f#"${REPO_ROOT}/"}"; py_fail=1; }
    done < <(find "${REPO_ROOT}/scripts" -name '*.py' -not -path '*__pycache__*')
    [ "${py_fail}" -eq 0 ] && ok "all Python files compile"
else
    note "python3/python not found; skipping Python syntax checks"
fi

# ---- 3. Parser self-test ----------------------------------------------------
if [ -n "${PY}" ] && [ -f "${SCRIPT_DIR}/append_csv.py" ]; then
    if "${PY}" - "${SCRIPT_DIR}" <<'PY'
import importlib.util
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("append_csv", root / "append_csv.py")
mod = importlib.util.module_from_spec(spec)
try:
    spec.loader.exec_module(mod)
except Exception as exc:  # noqa: BLE001
    print(f"import failed: {exc}", file=sys.stderr)
    raise SystemExit(1)

line = ("I0101 00:00:00.000000 1 server.cpp:1] BLOCK_COMMITTED shard=Shard1 "
        "height=7 txs=1 prepares=0 commits=0 aborts=0 total_items=400 ts=1700000000000000")
m = mod.BLOCK_COMMITTED_RE.search(line)
if not m:
    print("BLOCK_COMMITTED_RE did not match a BLOCK_COMMITTED line", file=sys.stderr)
    raise SystemExit(1)
if (m.lastindex or 0) >= 8:
    try:
        assert m.group(8) == "1700000000000000"
    except Exception:
        print("ts group is not group 8", file=sys.stderr)
        raise SystemExit(1)
raise SystemExit(0)
PY
    then
        ok "append_csv parser matches BLOCK_COMMITTED lines"
    else
        bad "append_csv parser self-test failed"
    fi
fi

# ---- 4. Binaries ------------------------------------------------------------
if [ "${MODE}" = "--static" ]; then
    note "--static: skipping binary checks"
else
    for b in transaction_server transaction_client; do
        bin="${SCRIPT_DIR}/${b}"
        if [ ! -x "${bin}" ]; then
            bad "missing binary: scripts/${b} (run: bash setup.sh build)"
            continue
        fi
        ok "binary scripts/${b}"

        if command -v ldd >/dev/null 2>&1; then
            missing_libs="$(ldd "${bin}" 2>/dev/null | grep 'not found' || true)"
            if [ -n "${missing_libs}" ]; then
                bad "unresolved libraries in ${b}:"
                echo "${missing_libs}" >&2
            else
                ok "${b}: all shared libraries resolve"
            fi
        fi

        if [ "${b}" = "transaction_server" ] && command -v strings >/dev/null 2>&1; then
            strings "${bin}" | grep -q "saturate_blocks_for_tps" \
                && ok "${b}: saturation flags present" \
                || bad "${b}: saturation flags missing (stale binary?)"
            strings "${bin}" | grep -q "__PAD__" \
                && ok "${b}: block padding present" \
                || bad "${b}: block padding marker missing"
            strings "${bin}" | grep -q "gearbox_quorum_ratio" \
                && ok "${b}: gearbox_quorum_ratio present" \
                || bad "${b}: gearbox_quorum_ratio missing (stale binary?)"
            strings "${bin}" | grep -q "require_twopc_proof" \
                && ok "${b}: require_twopc_proof present" \
                || bad "${b}: require_twopc_proof missing (stale binary?)"
        fi
    done

    ahlref="${SCRIPT_DIR}/transaction_server_ahlref"
    if [ -x "${ahlref}" ]; then
        ok "binary scripts/transaction_server_ahlref"
        if command -v strings >/dev/null 2>&1; then
            strings "${ahlref}" | grep -q "SubmitRefBegin" \
                && ok "ahlref: RefC symbols present" \
                || bad "ahlref: RefC symbols missing"
        fi
    else
        note "transaction_server_ahlref not staged (M5 not applied yet)"
    fi
fi

# ---- Summary ----------------------------------------------------------------
echo
if [ "${fail}" -ne 0 ]; then
    echo "[verify] ${fail} check(s) failed" >&2
    exit 1
fi
echo "[verify] all checks passed"
