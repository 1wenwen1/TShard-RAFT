#!/bin/bash
# ==============================================================================
# cloud_deploy.sh — create the Aliyun ECS instances, collect their private IPs
# and push the repository to every node.
#
# All paths are resolved relative to this script, so it works from any checkout
# location. Prerequisites:
#   - Aliyun credentials configured for the SDK used by create_run_instances.py
#   - deployment/config.json filled in (vpc / vswitch / security group / image)
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

if [ ! -f "${SCRIPT_DIR}/config.json" ]; then
    echo "[error] ${SCRIPT_DIR}/config.json not found." >&2
    echo "        Copy the template, fill in your region/vpc/vswitch/image, then re-run." >&2
    exit 1
fi

echo "Running create_run_instances.py..."
python3 "${SCRIPT_DIR}/create_run_instances.py"

echo "Waiting 60s for instances to boot..."
sleep 60

echo "Running get_priv_ip.py..."
python3 "${SCRIPT_DIR}/get_priv_ip.py"

echo "Waiting 30s..."
sleep 30

echo "Running gen_ip.py..."
python3 "${SCRIPT_DIR}/gen_ip.py" 31 5
echo "instances created successfully!"

echo "Waiting 30s..."
sleep 30

PRIV_IP_FILE="${SCRIPT_DIR}/priv_ip.txt"
if [ ! -s "${PRIV_IP_FILE}" ]; then
    echo "[error] ${PRIV_IP_FILE} is empty or missing" >&2
    exit 1
fi

# Drop stale SSH host keys so a recycled IP does not abort the sync.
echo "Removing old SSH host key entries..."
while IFS= read -r ip; do
    [ -z "${ip}" ] && continue
    ssh-keygen -f "${HOME}/.ssh/known_hosts" -R "${ip}" >/dev/null 2>&1 || true
done < "${PRIV_IP_FILE}"

echo "Waiting 30s..."
sleep 30

echo "Running transfer.py..."
python3 "${SCRIPT_DIR}/transfer.py"

echo "[done] instances are up; next: bash ${REPO_ROOT}/setup.sh deps on each node"
