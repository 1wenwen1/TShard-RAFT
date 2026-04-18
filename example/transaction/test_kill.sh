cd /home/xiaoqing_wen/braft/example/transaction
LD_LIBRARY_PATH=./libs ./transaction_client -all_conf= -shard_num=1 -account_num=10 &
CPID=$!
sleep 2
kill -15 $CPID
cat ./runtime/client_test.log
