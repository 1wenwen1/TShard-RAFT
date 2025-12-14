#include <gflags/gflags.h>
#include <butil/logging.h>
#include <butil/time.h>
#include <brpc/channel.h>
#include <braft/route_table.h>
#include "transaction.pb.h"
#include <iostream>

DEFINE_string(conf, "", "Configuration of the sender shard");
DEFINE_string(group, "Shard1", "Group ID of the sender shard");
DEFINE_string(sender, "A", "Sender account");
DEFINE_string(receiver, "B", "Receiver account");
DEFINE_int64(amount, 10, "Amount to transfer");
DEFINE_string(receiver_shard, "Shard1", "Shard ID of the receiver");
DEFINE_bool(query, false, "If true, query account balance instead of transfer");
DEFINE_string(account, "", "Account to query (if --query is true)");
DEFINE_int32(timeout_ms, 3000, "Timeout for each request");

int main(int argc, char* argv[]) {
    google::ParseCommandLineFlags(&argc, &argv, true);

    // 1. Update Route Table
    if (braft::rtb::update_configuration(FLAGS_group, FLAGS_conf) != 0) {
        LOG(ERROR) << "Fail to update route table for " << FLAGS_group;
        return -1;
    }

    // 2. Select Leader
    braft::PeerId leader;
    while (braft::rtb::select_leader(FLAGS_group, &leader) != 0) {
        // Leader is unknown in RouteTable. Ask RouteTable to refresh leader
        // by sending RPCs.
        butil::Status st = braft::rtb::refresh_leader(
                    FLAGS_group, FLAGS_timeout_ms);
        if (!st.ok()) {
            // Not sure about the leader, sleep for a while and the ask again.
            LOG(WARNING) << "Fail to refresh_leader : " << st;
            bthread_usleep(FLAGS_timeout_ms * 1000L);
        }
    }

    // 3. Init Channel
    brpc::Channel channel;
    if (channel.Init(leader.addr, NULL) != 0) {
        LOG(ERROR) << "Fail to init channel to " << leader;
        return -1;
    }

    transaction::BlockchainService_Stub stub(&channel);
    brpc::Controller cntl;

    if (FLAGS_query) {
        transaction::AccountQueryRequest request;
        request.set_account(FLAGS_account.empty() ? FLAGS_sender : FLAGS_account);
        transaction::AccountQueryResponse response;
        stub.QueryAccount(&cntl, &request, &response, NULL);
        if (!cntl.Failed()) {
            std::cout << "Account: " << request.account() << " Balance: " << response.balance() << " Nonce: " << response.nonce() << std::endl;
        } else {
            LOG(ERROR) << "Query failed: " << cntl.ErrorText();
        }
    } else {
        transaction::SubmitTxRequest request;
        transaction::Transaction* tx = request.mutable_tx();
        tx->set_tx_id(std::to_string(butil::gettimeofday_us())); // Simple ID
        tx->set_sender(FLAGS_sender);
        tx->set_receiver(FLAGS_receiver);
        tx->set_amount(FLAGS_amount);
        
        // Query nonce
        transaction::AccountQueryRequest query_req;
        query_req.set_account(FLAGS_sender);
        transaction::AccountQueryResponse query_res;
        brpc::Controller query_cntl;
        stub.QueryAccount(&query_cntl, &query_req, &query_res, NULL);
        if (!query_cntl.Failed()) {
            tx->set_nonce(query_res.nonce());
        } else {
            tx->set_nonce(0); // Fallback
            LOG(WARNING) << "Failed to query nonce, using 0";
        }

        tx->set_sender_shard(FLAGS_group);
        tx->set_receiver_shard(FLAGS_receiver_shard);

        transaction::SubmitTxResponse response;
        stub.SubmitTx(&cntl, &request, &response, NULL);
        if (!cntl.Failed() && response.success()) {
            std::cout << "Transaction Submitted: " << tx->tx_id() << std::endl;
        } else {
            LOG(ERROR) << "SubmitTx failed: " << cntl.ErrorText() << " " << response.message();
        }
    }

    return 0;
}
