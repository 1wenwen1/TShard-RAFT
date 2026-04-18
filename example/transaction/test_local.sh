#!/bin/bash

echo "====================================================="
echo "   Braft 单机/本地环境连通性快速验证脚本 (纯净版)   "
echo "====================================================="

TEST_DIR="./local_test_data"
rm -rf ${TEST_DIR}
mkdir -p ${TEST_DIR}/{node0,node1,node2}

CONF="127.0.0.1:8100:0,127.0.0.1:8101:0,127.0.0.1:8102:0"
ALL_CONF="Shard1:${CONF}"

echo "[1/4] 启动 3 个 transaction_server (Shard1 副本)..."
for i in 0 1 2; do
    port=$((8100 + i))
    ./transaction_server -port=${port} -group="Shard1" -conf="${CONF}" -data_path="${TEST_DIR}/node${i}" -initial_account_num=1000 > "${TEST_DIR}/node${i}/server.log" 2>&1 &
    echo $! > "${TEST_DIR}/node${i}/server.pid"
done

echo "[2/4] 等待 5 秒让 Raft 本地集群完成 Leader 选举..."
sleep 5

echo "[3/4] 启动 transaction_client 开始直接测试无预热 (15 秒)..."
./transaction_client \
    -all_conf="${ALL_CONF}" \
    -shard_num=1 \
    -account_num=100 \
    -thread_num=1 \
    -cross_shard_ratio=0 \
    -target_qps=50 \
    -warmup_s=0 \
    > "${TEST_DIR}/client.log" 2>&1 &
CLIENT_PID=$!

echo "[测试中] 等待生成稳态统计数据 (耗时 15 秒)..."
for i in {1..15}; do
    echo -ne "   剩余 ${i}/15 秒\r"
    sleep 1
done
echo ""

echo "[4/4] 测试结束，正在清理并杀掉所有测试进程..."
kill -15 ${CLIENT_PID} 2>/dev/null || true
for i in 0 1 2; do
    kill -9 $(cat "${TEST_DIR}/node${i}/server.pid") 2>/dev/null || true
done
sleep 1

echo "====================================================="
echo "✅ 单机连通性测试结束！核心 QPS 和延迟输出："
grep -i "QPS" ${TEST_DIR}/client.log || echo "未找到输出"
echo "====================================================="
