#!/bin/bash

# Build
make

# Function to run one test iteration
run_test() {
    local iter=$1
    echo "========================================"
    echo "Running Test Iteration $iter"
    echo "========================================"
    
    ./stop_nodes.sh > /dev/null 2>&1
    cp transaction_server transaction_client build/
    
    # Run demo logic (extracted from run_demo.sh but simplified/hardened)
    ./start_nodes.sh > /dev/null 2>&1
    
    echo "Waiting for leader election..."
    sleep 10
    
    BUILD_DIR=./build
    SHARD1_CONF="127.0.0.1:8100:0,127.0.0.1:8101:0,127.0.0.1:8102:0"
    SHARD2_CONF="127.0.0.1:8200:0,127.0.0.1:8201:0,127.0.0.1:8202:0"
    
    # Send Cross-Shard Tx
    echo "Sending Cross-Shard Tx..."
    ${BUILD_DIR}/transaction_client -conf="${SHARD1_CONF}" -group="Shard1" -sender="A" -receiver="B" -amount=500 -receiver_shard="Shard2"
    
    # Wait for balance update
    MAX_RETRIES=60
    SUCCESS=0
    for i in $(seq 1 $MAX_RETRIES); do
        BALANCE_OUTPUT=$(${BUILD_DIR}/transaction_client -conf="${SHARD2_CONF}" -group="Shard2" -query -account="B")
        BALANCE=$(echo "$BALANCE_OUTPUT" | grep -oP 'Balance: \K\d+')
        if [ "$BALANCE" == "10500" ]; then
            echo "SUCCESS: Balance updated to 10500 in iteration $iter"
            SUCCESS=1
            break
        fi
        sleep 1
    done
    
    if [ $SUCCESS -eq 0 ]; then
        echo "FAILURE: Balance failed to update in iteration $iter. Final Balance: $BALANCE"
        # Dump logs for debugging
        grep "PushReceipts" runtime/*/log.txt | tail -n 20
        grep "produce_block" runtime/*/log.txt | tail -n 20
        return 1
    fi
    
    return 0
}

# Run 3 iterations
for i in {1..3}; do
    run_test $i
    if [ $? -ne 0 ]; then
        echo "Test Failed at iteration $i"
        exit 1
    fi
done

echo "All 3 iterations passed successfully!"
