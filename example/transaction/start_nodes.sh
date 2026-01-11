#!/bin/bash

# Kill previous instances
killall -9 transaction_server

# Build path
BUILD_DIR=$(pwd)

# Clean previous run
rm -rf runtime

# Create directories
mkdir -p runtime
cd runtime

# Shard Configurations
SHARD1_CONF="127.0.0.1:8100:0,127.0.0.1:8101:0,127.0.0.1:8102:0"
SHARD2_CONF="127.0.0.1:8200:0,127.0.0.1:8201:0,127.0.0.1:8202:0"
ALL_CONF="Shard1:${SHARD1_CONF};Shard2:${SHARD2_CONF}"

# Function to start a node
start_node() {
    local shard=$1
    local id=$2
    local port=$3
    local conf=$4
    local peer_conf=$5
    
    mkdir -p ${shard}_node${id}
    cd ${shard}_node${id}
    
    echo "Starting ${shard} Node ${id} on port ${port}..."
    ${BUILD_DIR}/transaction_server \
        -port=${port} \
        -conf="${conf}" \
        -peer_conf="${peer_conf}" \
        -all_conf="${ALL_CONF}" \
        -data_path=./data \
        -group=${shard} \
        > log.txt 2>&1 &
        
    cd ..
}

start_node "Shard1" 1 8100 "${SHARD1_CONF}" "${SHARD2_CONF}"
start_node "Shard1" 2 8101 "${SHARD1_CONF}" "${SHARD2_CONF}"
start_node "Shard1" 3 8102 "${SHARD1_CONF}" "${SHARD2_CONF}"

start_node "Shard2" 1 8200 "${SHARD2_CONF}" "${SHARD1_CONF}"
start_node "Shard2" 2 8201 "${SHARD2_CONF}" "${SHARD1_CONF}"
start_node "Shard2" 3 8202 "${SHARD2_CONF}" "${SHARD1_CONF}"

echo "All nodes started. Logs are in runtime/<shard>_node<id>/log.txt"
