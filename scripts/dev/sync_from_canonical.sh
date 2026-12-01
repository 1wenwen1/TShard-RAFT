#!/usr/bin/env bash
# ==============================================================================
# sync_from_canonical.sh — copy the C++ tree from the canonical workspace source
#
# Decision D1 (2026-12-01): the edit source is the sibling `braft_src/` tree.
# This repository (TShard-RAFT) only RECEIVES copies; never edit `src/` or
# `benchmark/` here and then copy back.
#
# Usage:
#   bash scripts/dev/sync_from_canonical.sh            # report drift only
#   bash scripts/dev/sync_from_canonical.sh --apply    # copy canonical -> here
#   CANONICAL=/path/to/braft_src bash ... --apply
#
# Exit code: 0 = in sync (or applied), 2 = drift found in report-only mode.
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CANONICAL="${CANONICAL:-$(cd "${REPO_ROOT}/.." && pwd)/braft_src}"
APPLY=0
[ "${1:-}" = "--apply" ] && APPLY=1

if [ ! -d "${CANONICAL}/src/braft" ]; then
    echo "[error] canonical source not found: ${CANONICAL}/src/braft" >&2
    echo "        set CANONICAL=/path/to/braft_src" >&2
    exit 1
fi

drift=0
same() { cmp -s <(tr -d '\r' < "$1") <(tr -d '\r' < "$2"); }

sync_file() {
    local src=$1 dst=$2
    if [ ! -f "${src}" ]; then
        echo "[skip] canonical file missing: ${src}"
        return 0
    fi
    if [ -f "${dst}" ] && same "${src}" "${dst}"; then
        return 0
    fi
    drift=$((drift + 1))
    if [ "${APPLY}" = "1" ]; then
        mkdir -p "$(dirname "${dst}")"
        cp -f "${src}" "${dst}"
        echo "[copy] canonical:${src#"${CANONICAL}/"} -> artifact:${dst#"${REPO_ROOT}/"}"
    else
        echo "[drift] artifact:${dst#"${REPO_ROOT}/"} differs from canonical:${src#"${CANONICAL}/"}"
    fi
}

# 1) consensus core: every file under src/braft except the crate-local CMakeLists
for f in "${CANONICAL}"/src/braft/*; do
    [ -f "${f}" ] || continue
    base="$(basename "${f}")"
    [ "${base}" = "CMakeLists.txt" ] && continue
    sync_file "${f}" "${REPO_ROOT}/src/braft/${base}"
done

# 2) transaction benchmark / servers (allowlist; server_ahl.cpp and
#    server_kronos_cpp.cpp are intentionally not shipped)
for f in server.cpp client.cpp transaction.proto server_ahlref.cpp ref_committee.h ref_committee.cpp; do
    sync_file "${CANONICAL}/example/transaction/${f}" "${REPO_ROOT}/benchmark/${f}"
done

if [ "${APPLY}" = "1" ]; then
    echo "[sync] applied ${drift} file(s) from ${CANONICAL}"
    exit 0
fi
if [ "${drift}" -ne 0 ]; then
    echo "[sync] ${drift} file(s) drifted; re-run with --apply to copy them" >&2
    exit 2
fi
echo "[sync] artifact C++ tree matches ${CANONICAL}"
