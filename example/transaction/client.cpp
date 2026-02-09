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
#include <map>
#include <memory>
#include <atomic>
#include "transaction.pb.h"

DEFINE_bool(log_each_request, false, "Print log for each request");
DEFINE_bool(use_bthread, false, "Use bthread to send requests");
DEFINE_int32(thread_num, 20, "Number of threads sending requests");
DEFINE_int32(timeout_ms, 100, "Timeout for each request");
DEFINE_int32(think_time_us, 50, "Sleep time in microseconds after sending a request");
DEFINE_int32(account_num, 10, "Number of accounts");
DEFINE_int32(shard_num, 2, "Total number of shards");
DEFINE_string(all_conf, "", "Configuration of all shards, format: Group1:conf1;Group2:conf2...");


// Helper function to manually parse IPv6 addresses with brackets [IPv6]:port:idx
int parse_peer(const std::string& peer_str, braft::PeerId* peer) {
    std::string ip_str;
    int port = 0;
    int idx = 0;
    
    std::string remaining = peer_str;
    bool is_ipv6 = false;
    
    // Check for IPv6 bracket
    if (!remaining.empty() && remaining[0] == '[') {
        size_t close_bracket = remaining.find(']');
        if (close_bracket == std::string::npos) return -1;
        ip_str = remaining.substr(1, close_bracket - 1);
        remaining = remaining.substr(close_bracket + 1);
        is_ipv6 = true;
    } else {
        size_t colon = remaining.find(':');
        if (colon == std::string::npos) return -1;
        ip_str = remaining.substr(0, colon);
        remaining = remaining.substr(colon);
    }
    
    if (remaining.empty() || remaining[0] != ':') return -1;
    remaining = remaining.substr(1); // skip colon
    
    size_t next_colon = remaining.find(':');
    try {
        if (next_colon != std::string::npos) {
            port = std::stoi(remaining.substr(0, next_colon));
            idx = std::stoi(remaining.substr(next_colon + 1));
        } else {
            port = std::stoi(remaining);
            idx = 0;
        }
    } catch (...) {
        return -1;
    }
    
    butil::EndPoint ep;
    int ret = -1;
    if (is_ipv6) {
        std::string buf = "[" + ip_str + "]:" + std::to_string(port);
        ret = butil::str2endpoint(buf.c_str(), &ep);
    } else {
        ret = butil::str2endpoint(ip_str.c_str(), port, &ep);
    }
    
    if (ret != 0) return -1;
    *peer = braft::PeerId(ep, idx);
    return 0;
}

int parse_configuration(const std::string& conf_str, braft::Configuration* conf) {
    conf->reset();
    if (conf_str.empty()) return 0;
    
    std::string str = conf_str;
    size_t pos = 0;
    while ((pos = str.find(',')) != std::string::npos) {
        std::string token = str.substr(0, pos);
        braft::PeerId peer;
        if (parse_peer(token, &peer) != 0) {
            LOG(ERROR) << "Fail to parse peer: " << token;
            return -1;
        }
        conf->add_peer(peer);
        str.erase(0, pos + 1);
    }
    if (!str.empty()) {
        braft::PeerId peer;
        if (parse_peer(str, &peer) != 0) {
            LOG(ERROR) << "Fail to parse peer: " << str;
            return -1;
        }
        conf->add_peer(peer);
    }
    return 0;
}
bvar::LatencyRecorder g_latency_recorder("transaction_client");
std::atomic<int64_t> g_total_req(0);
std::atomic<int64_t> g_sent_req(0);
std::vector<std::string> g_groups;

static void* sender(void* arg) {
    // To avoid DDoS, introduce exponential backoff when errors occur
    int consecutive_failures = 0;
    const int max_backoff_us = 100000;

    // Optimization: reuse variables to reduce overhead
    thread_local std::map<std::string, std::shared_ptr<brpc::Channel>> channel_cache;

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
                bthread_usleep(100000);
            }
            continue;
        }

        // 2. Init Channel
        std::shared_ptr<brpc::Channel> channel_ptr;
        auto it = channel_cache.find(leader.to_string());
        if (it != channel_cache.end()) {
            channel_ptr = it->second;
        } else {
            channel_ptr = std::make_shared<brpc::Channel>();
            if (channel_ptr->Init(leader.addr, NULL) != 0) {
                LOG(ERROR) << "Fail to init channel to " << leader;
                bthread_usleep(100000);
                continue;
            }
            channel_cache[leader.to_string()] = channel_ptr;
        }

        transaction::BlockchainService_Stub stub(channel_ptr.get());

        // 3. Prepare Transaction Data
        std::string sender_acc = "User" + std::to_string(butil::fast_rand_less_than(FLAGS_account_num));
        std::string receiver_acc = "User" + std::to_string(butil::fast_rand_less_than(FLAGS_account_num));
        // Random receiver shard (1 to shard_num)
        int r_id = 1 + butil::fast_rand_less_than(FLAGS_shard_num);
        std::string receiver_shard = "Shard" + std::to_string(r_id);

        uint64_t nonce = 0;
        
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
        g_sent_req++;
        stub.SubmitTx(&cntl, &request, &response, NULL);
        
        if (cntl.Failed()) {
            consecutive_failures++;
            
            // backoff_time with exponential backoff
            int base_backoff = 10000 * (1 << std::min(consecutive_failures, 5)); 
            if (base_backoff > max_backoff_us) base_backoff = max_backoff_us;
            
            // add some jitter
            int jitter = butil::fast_rand_less_than(base_backoff);
            int final_backoff = base_backoff / 2 + jitter;


            // don't discard leader info for some errors
            if (cntl.ErrorCode() == brpc::ELIMIT || cntl.ErrorCode() == EAGAIN) {
                 bthread_usleep(final_backoff); 
            } else {
                LOG(WARNING) << "Rpc Failed: " << cntl.ErrorText();
                braft::rtb::update_leader(group, braft::PeerId());
                bthread_usleep(50000);
            }
            continue;
        }

        // Reset consecutive failures on success
        consecutive_failures = 0;

        // Record metrics
        int64_t lat = cntl.latency_us();
        if (lat >= 0) {
            g_latency_recorder << lat;
            g_total_req++;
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
             braft::Configuration c;
             if (parse_configuration(conf, &c) != 0) {
                 LOG(ERROR) << "Fail to parse configuration for " << group;
             }
             if (braft::rtb::update_configuration(group, c) != 0) {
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
             braft::Configuration c;
             if (parse_configuration(conf, &c) != 0) {
                 LOG(ERROR) << "Fail to parse configuration for " << group;
             }
             if (braft::rtb::update_configuration(group, c) != 0) {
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

    int64_t last_sent_count = 0;
    while (!brpc::IsAskedToQuit()) {
        sleep(1);
        int64_t current_sent_count = g_sent_req.load();
        int64_t sending_tps = current_sent_count - last_sent_count;
        last_sent_count = current_sent_count;

        LOG(INFO) << "Sending Request (Round-Robin Shards) "
                  << " sending_tps=" << sending_tps
                  << " success_tps=" << g_latency_recorder.qps(1)
                  << " latency=" << g_latency_recorder.latency(1) << " total_success=" << g_total_req.load() << " exact_ts=" << butil::gettimeofday_us();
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