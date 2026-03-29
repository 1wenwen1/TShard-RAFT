#!/bin/bash
set -u

SHARD_NUM=${SHARD_NUM:-3}
NODE_PER_SHARD=${NODE_PER_SHARD:-3}
HOSTS_CSV=${HOSTS_CSV:-"10.16.24.64,10.16.67.95,10.16.118.216"}
REMOTE_USER=${REMOTE_USER:-teecert}
PASS=${PASS:-h4etddCQTWVMXXXibhpzMeAr}
WORK_DIR=${WORK_DIR:-/home/teecert/braft/example/transaction}
LOCAL_DIR=${LOCAL_DIR:-/home/xiaoqing_wen/braft/example/transaction}

IFS=',' read -r -a HOSTS <<< "$HOSTS_CSV"
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=8 -o ConnectionAttempts=1 -o ServerAliveInterval=5 -o ServerAliveCountMax=1"

ok=0
fail=0

echo "[LOG-MERGE] start fetch remote E2E lines"

for (( s=1; s<=SHARD_NUM; s++ )); do
  src="${LOCAL_DIR}/runtime/Shard${s}_node0/server.log"
  dst="${LOCAL_DIR}/runtime/Shard${s}_node0/server_e2e.log"
  mkdir -p "${LOCAL_DIR}/runtime/Shard${s}_node0"
  if [ -f "$src" ]; then
    grep -F "E2E-Latency" "$src" > "$dst" || true
    ok=$((ok+1))
  else
    : > "$dst"
    fail=$((fail+1))
  fi
done

for (( n=1; n<NODE_PER_SHARD; n++ )); do
  host=${HOSTS[$n]}
  for (( s=1; s<=SHARD_NUM; s++ )); do
    remote_log="${WORK_DIR}/runtime/Shard${s}_node${n}/server.log"
    local_dir="${LOCAL_DIR}/runtime/Shard${s}_node${n}"
    local_e2e="${local_dir}/server_e2e.log"
    mkdir -p "$local_dir"

    if timeout 180s sshpass -p "$PASS" ssh $SSH_OPTS "${REMOTE_USER}@${host}" "test -f '${remote_log}' && (grep -F 'E2E-Latency' '${remote_log}' || true)" > "$local_e2e" 2>/dev/null; then
      echo "[OK] ${host} ${remote_log}"
      ok=$((ok+1))
    else
      echo "[WARN] fetch failed/timeout: ${host} ${remote_log}"
      : > "$local_e2e"
      fail=$((fail+1))
    fi
  done
done

for (( s=1; s<=SHARD_NUM; s++ )); do
  merged_dir="${LOCAL_DIR}/runtime/Shard${s}_merged"
  merged_log="${merged_dir}/server.log"
  mkdir -p "$merged_dir"
  : > "$merged_log"
  for (( n=0; n<NODE_PER_SHARD; n++ )); do
    e2e_log="${LOCAL_DIR}/runtime/Shard${s}_node${n}/server_e2e.log"
    [ -f "$e2e_log" ] && cat "$e2e_log" >> "$merged_log"
  done
  echo "[LOG-MERGE] Shard${s} lines=$(wc -l < "$merged_log")"
done

echo "[LOG-MERGE] done ok=${ok} fail=${fail}"
[ "$fail" -eq 0 ]
