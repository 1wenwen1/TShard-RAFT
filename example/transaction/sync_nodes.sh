#!/bin/bash
PASS="h4etddCQTWVMXXXibhpzMeAr"
for host in 10.16.67.95 10.16.118.216; do
    echo "Killing processes on $host..."
    sshpass -p "$PASS" ssh -o StrictHostKeyChecking=no teecert@$host "pkill -9 -f 'transaction_server'; pkill -9 -f 'transaction_client'"
    echo "Syncing to $host..."
    sshpass -p "$PASS" scp -o StrictHostKeyChecking=no /home/xiaoqing_wen/braft/example/transaction/transaction_server teecert@$host:/home/teecert/braft/example/transaction/
    sshpass -p "$PASS" scp -o StrictHostKeyChecking=no /home/xiaoqing_wen/braft/example/transaction/cluster_experiement.sh teecert@$host:/home/teecert/braft/example/transaction/
done
