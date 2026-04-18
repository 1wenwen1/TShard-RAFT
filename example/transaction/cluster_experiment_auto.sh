#!/bin/bash
set -euo pipefail

# rm -f 
mkdir -p /home/xiaoqing_wen/braft/example/transaction/runtime_stats
if [ ! -f "/home/xiaoqing_wen/braft/example/transaction/runtime_stats/experiment_results.csv" ]; then
    echo "Target_QPS,Shards,Real_TPS,P90_Latency_ms,Mempool_Intra_ms,Consensus1_Intra_ms,Coord_RPC_ms,Prep_Mem_ms,Prep_Cons_ms,Commit_RPC_ms,Com_Mem_ms,Com_Cons_ms" > /home/xiaoqing_wen/braft/example/transaction/runtime_stats/experiment_results.csv
fi
ENV_FILE=${1:-./cluster_experiment.env}
[ -f "$ENV_FILE" ] || { echo "[错误] 未找到配置文件: $ENV_FILE"; exit 1; }
source "$ENV_FILE"

split_csv(){ local in=$1; local -n out=$2; IFS=',' read -r -a out <<< "$in"; }
split_csv "$HOSTS_CSV" HOSTS_ARR
split_csv "$SHARD_NUM_LIST" SHARDS
split_csv "$REPLICAS_PER_SHARD_LIST" REPS
split_csv "$MAX_ITEMS_LIST" BATCHES
split_csv "$TARGET_QPS_LIST" QPSES


QPSES=($(echo "${QPSES[@]}" | tr ' ' '
' | awk '!a[$0]++'))
SHARDS=($(echo "${SHARDS[@]}" | tr ' ' '
' | awk '!a[$0]++'))
REPS=($(echo "${REPS[@]}" | tr ' ' '
' | awk '!a[$0]++'))
BATCHES=($(echo "${BATCHES[@]}" | tr ' ' '
' | awk '!a[$0]++'))

mk_hosts_literal(){
  local n=$1
  [ "$n" -le ${#HOSTS_ARR[@]} ] || return 1
  local arr="HOSTS=("
  for ((i=0;i<n;i++)); do arr+="\"${HOSTS_ARR[$i]}\" "; done
  arr+=")"
  echo "$arr"
}

for s in "${SHARDS[@]}"; do
  for r in "${REPS[@]}"; do
    for b in "${BATCHES[@]}"; do
      for q in "${QPSES[@]}"; do
        host_line=$(mk_hosts_literal "$r") || { echo "[跳过] replicas=$r 超出可用物理节点机数量 ${#HOSTS_ARR[@]}"; continue; }
        tmp=$(mktemp)
        cp ./cluster_experiement.sh "$tmp"
        
        sed -i "s/^SHARD_NUM=.*/SHARD_NUM=${s}/" "$tmp"
        sed -i "s/^NODE_PER_SHARD=.*/NODE_PER_SHARD=${r}/" "$tmp"
        sed -i "s/^BASE_PORT=.*/BASE_PORT=${BASE_PORT}/" "$tmp"
        sed -i "s/^DURATION_SEC=.*/DURATION_SEC=${DURATION_SEC}/" "$tmp"
        sed -i "s/^PAYLOAD_SIZE=.*/PAYLOAD_SIZE=${PAYLOAD_SIZE}/" "$tmp"
        sed -i "s/^CLIENT_THREAD_NUM=.*/CLIENT_THREAD_NUM=${CLIENT_THREAD_NUM}/" "$tmp"
        sed -i "s/^TIMEOUT_MS=.*/TIMEOUT_MS=${TIMEOUT_MS}/" "$tmp"
        sed -i "s/-warmup_s=30/-warmup_s=${WARMUP_S}/" "$tmp"
        
        sed -i "s|^HOSTS=(.*)|${host_line}|" "$tmp"
        sed -i "s|^REMOTE_USER=.*|REMOTE_USER=\"${REMOTE_USER}\"|" "$tmp"
        sed -i "s|^PASS=.*|PASS=\"${PASS}\"|" "$tmp"
        sed -i "s|^WORK_DIR=.*|WORK_DIR=\"${REMOTE_WORK_DIR}\"|" "$tmp"
        sed -i "s|^LOCAL_DIR=.*|LOCAL_DIR=\"${LOCAL_WORK_DIR}\"|" "$tmp"
        sed -i "s|^CLI_BIN=.*|CLI_BIN=\"${CLI_BIN}\"|" "$tmp"
        
        chmod +x "$tmp"

        ENABLE_EC=${ENABLE_EC} EC_K=${EC_K} EC_M=${EC_M} BLOCK_INT=${BLOCK_INT} MAX_ITEMS=${b} CROSS_RATIO=${CROSS_RATIO} TARGET_QPS=${q} MAX_INFLIGHT=${MAX_INFLIGHT} FORCE_DISTRIBUTED_LEADER=${FORCE_DISTRIBUTED_LEADER} DURATION_SEC=${DURATION_SEC} CLIENT_THREAD_NUM=${CLIENT_THREAD_NUM} TIMEOUT_MS=${TIMEOUT_MS} bash "$tmp"
        python3 /home/xiaoqing_wen/braft/example/transaction/append_csv.py --shards ${s} --reps ${r} --duration ${DURATION_SEC} --batch ${b} --qps ${q} --ec ${ENABLE_EC}
        
        rm -f "$tmp"
      done
    done
  done
done
source /home/xiaoqing_wen/braft/example/transaction/braft_venv/bin/activate && python3 /home/xiaoqing_wen/braft/example/transaction/plot_tps_latency.py
python3 /home/xiaoqing_wen/braft/example/transaction/plot_latency_pie.py
