// Copyright (c) 2018 Baidu.com, Inc. All Rights Reserved
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// 
//     http://www.apache.org/licenses/LICENSE-2.0
// 
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gflags/gflags.h>
#include <bthread/bthread.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <braft/raft.h>
#include <braft/util.h>
#include <braft/route_table.h>
#include <butil/fast_rand.h>
#include <butil/logging.h>
#include <iostream>
#include "transaction.pb.h"

DEFINE_bool(log_each_request, false, "Print log for each request");
DEFINE_bool(use_bthread, false, "Use bthread to send requests");
DEFINE_int32(thread_num, 50, "Number of threads sending requests");
DEFINE_int32(timeout_ms, 3000, "Timeout for each request");
DEFINE_int32(think_time_us, 0, "Sleep time in microseconds after sending a request");
DEFINE_int32(account_num, 10, "Number of accounts");
DEFINE_int32(shard_num, 2, "Total number of shards");
DEFINE_string(all_conf, "", "Configuration of all shards, format: Group1:conf1;Group2:conf2...");

bvar::LatencyRecorder g_latency_recorder("transaction_client");
std::vector<std::string> g_groups;

static void* sender(void* arg) {
    while (!brpc::IsAskedToQuit()) {
        if (g_groups.empty()) {
            bthread_usleep(100000);
            continue;
        }
        // Randomly pick a shard to route the request
        std::string group = g_groups[butil::fast_rand_less_than(g_groups.size())];

        braft::PeerId leader;
        // 1. Select leader
        if (braft::rtb::select_leader(group, &leader) != 0) {
            butil::Status st = braft::rtb::refresh_leader(group, FLAGS_timeout_ms);
            if (!st.ok()) {
                LOG(WARNING) << "Fail to refresh_leader : " << st;
                bthread_usleep(FLAGS_timeout_ms * 1000L);
            }
            continue;
        }

        // 2. Init Channel
        brpc::Channel channel;
        if (channel.Init(leader.addr, NULL) != 0) {
            LOG(ERROR) << "Fail to init channel to " << leader;
            bthread_usleep(FLAGS_timeout_ms * 1000L);
            continue;
        }
        transaction::BlockchainService_Stub stub(&channel);

        // 3. Prepare Transaction Data
        std::string sender_acc = "User" + std::to_string(butil::fast_rand_less_than(FLAGS_account_num));
        std::string receiver_acc = "User" + std::to_string(butil::fast_rand_less_than(FLAGS_account_num));
        // Random receiver shard (1 to shard_num)
        int r_id = 1 + butil::fast_rand_less_than(FLAGS_shard_num);
        std::string receiver_shard = "Shard" + std::to_string(r_id);

        uint64_t nonce = 0;
        
        // 4. Query Nonce (To simulate real tx flow)
        {
            brpc::Controller cntl;
            cntl.set_timeout_ms(FLAGS_timeout_ms);
            transaction::AccountQueryRequest request;
            request.set_account(sender_acc);
            transaction::AccountQueryResponse response;
            stub.QueryAccount(&cntl, &request, &response, NULL);
            if (!cntl.Failed()) {
                nonce = response.nonce();
            } else {
                 if (cntl.ErrorCode() == EHOSTDOWN || cntl.ErrorCode() == ECONNREFUSED) {
                     braft::rtb::update_leader(group, braft::PeerId());
                     bthread_usleep(50000); 
                     continue;
                 }
            }
        }

        // 5. Submit Transaction
        brpc::Controller cntl;
        cntl.set_timeout_ms(FLAGS_timeout_ms);
        transaction::SubmitTxRequest request;
        transaction::Transaction* tx = request.mutable_tx();
        tx->set_tx_id(std::to_string(butil::gettimeofday_us()) + "_" + std::to_string(butil::fast_rand_less_than(100000)));
        tx->set_sender(sender_acc);
        tx->set_receiver(receiver_acc);
        tx->set_amount(1);
        tx->set_nonce(nonce);
        tx->set_sender_shard(group);
        tx->set_receiver_shard(receiver_shard);

        transaction::SubmitTxResponse response;
        stub.SubmitTx(&cntl, &request, &response, NULL);
        
        if (cntl.Failed()) {
             braft::rtb::update_leader(group, braft::PeerId());
             bthread_usleep(50000); // Backoff
             continue;
        }

        // Record metrics
        int64_t lat = cntl.latency_us();
        if (lat >= 0) {
            g_latency_recorder << lat;
        }
        
        if (FLAGS_log_each_request) {
            LOG(INFO) << "Req to " << leader << " id=" << tx->tx_id() << " lat=" << cntl.latency_us();
            bthread_usleep(1000L * 1000L);
        }

        if (FLAGS_think_time_us > 0) {
            bthread_usleep(FLAGS_think_time_us);
        }
    }
    return NULL;
}

int main(int argc, char* argv[]) {
    google::ParseCommandLineFlags(&argc, &argv, true);
    butil::AtExitManager exit_manager;

    // Parse all_conf
    std::string s = FLAGS_all_conf;
    size_t pos = 0;
    while ((pos = s.find(";")) != std::string::npos) {
        std::string token = s.substr(0, pos);
        size_t first_colon = token.find(":");
        if (first_colon != std::string::npos) {
             std::string group = token.substr(0, first_colon);
             std::string conf = token.substr(first_colon + 1);
             if (braft::rtb::update_configuration(group, conf) != 0) {
                 LOG(ERROR) << "Fail to update route table for " << group;
             } else {
                 g_groups.push_back(group);
                 LOG(INFO) << "Added group: " << group;
             }
        }
        s.erase(0, pos + 1);
    }
    // Last entry
    if (!s.empty()) {
        size_t first_colon = s.find(":");
        if (first_colon != std::string::npos) {
             std::string group = s.substr(0, first_colon);
             std::string conf = s.substr(first_colon + 1);
             if (braft::rtb::update_configuration(group, conf) != 0) {
                 LOG(ERROR) << "Fail to update route table for " << group;
             } else {
                 g_groups.push_back(group);
                 LOG(INFO) << "Added group: " << group;
             }
        }
    }

    if (g_groups.empty()) {
        LOG(ERROR) << "No groups found in all_conf!";
        return -1;
    }

    std::vector<bthread_t> tids;
    std::vector<pthread_t> pids;
    if (!FLAGS_use_bthread) {
        pids.resize(FLAGS_thread_num);
        for (int i = 0; i < FLAGS_thread_num; ++i) {
            if (pthread_create(&pids[i], NULL, sender, NULL) != 0) {
                LOG(ERROR) << "Fail to create pthread";
                return -1;
            }
        }
    } else {
        tids.resize(FLAGS_thread_num);
        for (int i = 0; i < FLAGS_thread_num; ++i) {
            if (bthread_start_background(&tids[i], NULL, sender, NULL) != 0) {
                LOG(ERROR) << "Fail to create bthread";
                return -1;
            }
        }
    }

    while (!brpc::IsAskedToQuit()) {
        sleep(1);
        LOG(INFO) << "Sending Request (Round-Robin Shards) "
                  << " at tps=" << g_latency_recorder.qps(1)
                  << " latency=" << g_latency_recorder.latency(1);
    }

    LOG(INFO) << "Client is going to quit";
    for (int i = 0; i < FLAGS_thread_num; ++i) {
        if (!FLAGS_use_bthread) {
            pthread_join(pids[i], NULL);
        } else {
            bthread_join(tids[i], NULL);
        }
    }

    return 0;
}
