#!/bin/bash

# Start nodes
./start_nodes.sh

echo "Waiting for 10 seconds for leader election..."
sleep 10

BUILD_DIR=.
SHARD1_CONF="127.0.0.1:8100:0,127.0.0.1:8101:0,127.0.0.1:8102:0"
SHARD2_CONF="127.0.0.1:8200:0,127.0.0.1:8201:0,127.0.0.1:8202:0"

echo "=== Initial Balances ==="
echo "Shard1 Account A:"
${BUILD_DIR}/transaction_client -conf="${SHARD1_CONF}" -group="Shard1" -query -account="A"
echo "Shard2 Account B:"
${BUILD_DIR}/transaction_client -conf="${SHARD2_CONF}" -group="Shard2" -query -account="B"

# Capture Start Timestamp (milliseconds)
START_TS=$(date +%s%3N)
echo "Experiment Start Timestamp: $START_TS"

echo -e "\n=== Sending Intra-Shard Transaction (Shard1: A -> B, Amount: 100) ==="
${BUILD_DIR}/transaction_client -conf="${SHARD1_CONF}" -group="Shard1" -sender="A" -receiver="B" -amount=100 -receiver_shard="Shard1"

sleep 2

echo -e "\n=== Sending Cross-Shard Transaction (Shard1: A -> Shard2: B, Amount: 500) ==="
${BUILD_DIR}/transaction_client -conf="${SHARD1_CONF}" -group="Shard1" -sender="A" -receiver="B" -amount=500 -receiver_shard="Shard2"

echo "Waiting for cross-shard receipt processing..."
# Poll for balance update instead of fixed sleep
MAX_RETRIES=20
for i in $(seq 1 $MAX_RETRIES); do
    BALANCE_OUTPUT=$(${BUILD_DIR}/transaction_client -conf="${SHARD2_CONF}" -group="Shard2" -query -account="B")
    BALANCE=$(echo "$BALANCE_OUTPUT" | grep -oP 'Balance: \K\d+')
    if [ "$BALANCE" == "10500" ]; then
        echo "Balance updated to 10500!"
        break
    fi
    echo "Waiting for balance update... (Current: $BALANCE, Attempt: $i/$MAX_RETRIES)"
    sleep 1
done

echo -e "\n=== Final Balances ==="
echo "Shard1 Account A (Should be 10000 - 100 - 500 = 9400):"
${BUILD_DIR}/transaction_client -conf="${SHARD1_CONF}" -group="Shard1" -query -account="A"

echo "Shard1 Account B (Should be 10000 + 100 = 10100):"
${BUILD_DIR}/transaction_client -conf="${SHARD1_CONF}" -group="Shard1" -query -account="B"

echo "Shard2 Account B (Should be 10000 + 500 = 10500):"
${BUILD_DIR}/transaction_client -conf="${SHARD2_CONF}" -group="Shard2" -query -account="B"

# Capture End Timestamp and Duration
END_TS=$(date +%s%3N)
echo "Experiment End Timestamp: $END_TS"
DURATION=$((END_TS - START_TS))
echo "Total Duration: ${DURATION}ms"
# Note: Throughput calculation requires N transactions. For this demo (2 txs), it's trivial: 2000 / DURATION tx/s (approx).
throughput=$(awk "BEGIN {print (2 * 1000) / $DURATION}")
echo "Approx Throughput: $throughput tx/s (based on 2 txs)"

echo -e "\nDemo Completed."
