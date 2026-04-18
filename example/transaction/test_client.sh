source ./cluster_experiment.env
LD_LIBRARY_PATH=./libs ./transaction_client \
    -bthread_concurrency=100 -bthread_min_concurrency=40 \
    -all_conf="Shard1-${HOSTS_CSV}:8100" -shard_num=1 -account_num=10 \
    -thread_num=10 -cross_shard_ratio=0 -payload_size=1024 -timeout_ms=1000 \
    -target_qps=100 -warmup_s=1 -max_inflight=100 > ./test_client.log 2>&1 &
CPID=$!
sleep 3
kill -15 $CPID
sleep 1
cat test_client.log | grep -A 10 "FINAL REPORT"
