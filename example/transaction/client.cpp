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
#include <bvar/bvar.h>
#include <iostream>
#include <map>
#include <memory>
#include <atomic>
#include "transaction.pb.h"

// ======================== Core Performance Tuning Flags ========================
DEFINE_int32(target_qps, 100000, "Target QPS for Open-loop benchmark");
DEFINE_int32(thread_num, 50, "Number of hardware threads/queues to drive load");
DEFINE_int32(max_inflight, 20000, "Max in-flight RPC requests to prevent Client OOM");
DEFINE_int32(timeout_ms, 10000, "Timeout per RPC in ms; must be >> max server block latency");
DEFINE_int32(warmup_s, 10, "Warm-up seconds; stats during this window are discarded");
// ===============================================================================

DEFINE_bool(use_bthread, false, "Use bthread to send requests");
DEFINE_int32(account_num, 10, "Number of accounts");
DEFINE_int32(shard_num, 2, "Total number of shards");
DEFINE_int32(cross_shard_ratio, 0, "Percentage of cross-shard transactions (0-100); 0=intra-shard baseline");
DEFINE_int32(payload_size, 0, "Size in bytes for the extra random payload");
DEFINE_string(all_conf, "", "Configuration of all shards, format: Group1:conf1;Group2:conf2...");

// Helper function to manually parse IPv6 addresses with brackets [IPv6]:port:idx
int parse_peer(const std::string& peer_str, braft::PeerId* peer) {
    std::string ip_str;
    int port = 0;
    int idx = 0;
    
    std::string remaining = peer_str;
    bool is_ipv6 = false;
    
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
std::atomic<int64_t> g_inflight_req(0);
std::vector<std::string> g_groups;
std::string g_payload_data;
std::atomic<bool> g_warmup_done(false);

// 异步回调类：请求到达后在此处理返回结果，不阻塞主发送线程
class BenchClosure : public google::protobuf::Closure {
public:
    BenchClosure(const std::string& group) : _group(group) {}
    void Run() override {
        // self_guard 确保在函数退出时自动释放自身堆内存
        std::unique_ptr<BenchClosure> self_guard(this);
        g_inflight_req.fetch_sub(1, std::memory_order_relaxed);
        
        if (cntl.Failed()) {
            if (cntl.ErrorCode() != brpc::ELIMIT && cntl.ErrorCode() != EAGAIN) {
                braft::rtb::update_leader(_group, braft::PeerId());
            }
            return;
        }
        
        int64_t lat = cntl.latency_us();
        if (lat >= 0 && g_warmup_done.load(std::memory_order_relaxed)) {
            g_latency_recorder << lat;
            g_total_req.fetch_add(1, std::memory_order_relaxed);
        }
    }
    brpc::Controller cntl;
    transaction::SubmitTxRequest request;
    transaction::SubmitTxResponse response;
private:
    std::string _group;
};

static void* sender(void* arg) {
    thread_local std::map<std::string, std::shared_ptr<brpc::Channel>> channel_cache;

    // 根据目标 QPS 计算每个线程需要负责的发送间隔 (开环核心 Pacing)
    int64_t qps_per_thread = FLAGS_target_qps / FLAGS_thread_num;
    if (qps_per_thread <= 0) qps_per_thread = 1;
    int64_t interval_us = 1000000L / qps_per_thread;

    while (!brpc::IsAskedToQuit()) {
        if (g_groups.empty()) {
            bthread_usleep(100000);
            continue;
        }

        // [CO-fix] Capture intended dispatch time BEFORE any backpressure wait.
        // The original if+continue silently discarded the queueing wait (Coordinated Omission).
        int64_t loop_start_us = butil::gettimeofday_us();

        // Blocking wait (not skip): queueing delay is now included in the E2E latency measurement.
        while (g_inflight_req.load(std::memory_order_relaxed) >= FLAGS_max_inflight) {
            bthread_usleep(500);
        }

        std::string group = g_groups[butil::fast_rand_less_than(g_groups.size())];

        braft::PeerId leader;
        if (braft::rtb::select_leader(group, &leader) != 0) {
            butil::Status st = braft::rtb::refresh_leader(group, FLAGS_timeout_ms);
            if (!st.ok()) {
                bthread_usleep(10000);
            }
            continue;
        }

        std::shared_ptr<brpc::Channel> channel_ptr;
        auto it = channel_cache.find(leader.to_string());
        if (it != channel_cache.end()) {
            channel_ptr = it->second;
        } else {
            channel_ptr = std::make_shared<brpc::Channel>();
            if (channel_ptr->Init(leader.addr, NULL) != 0) {
                bthread_usleep(10000);
                continue;
            }
            channel_cache[leader.to_string()] = channel_ptr;
        }

        transaction::BlockchainService_Stub stub(channel_ptr.get());

        std::string sender_acc = "User" + std::to_string(butil::fast_rand_less_than(FLAGS_account_num));
        std::string receiver_acc = "User" + std::to_string(butil::fast_rand_less_than(FLAGS_account_num));
        std::string receiver_shard;
        int current_g_id = 0;
        try { current_g_id = std::stoi(group.substr(5)); } catch (...) { current_g_id = 1; }

        if (FLAGS_shard_num > 1 && butil::fast_rand_less_than(100) < FLAGS_cross_shard_ratio) {
            int offset = 1 + butil::fast_rand_less_than(FLAGS_shard_num - 1);
            int r_id = ((current_g_id - 1 + offset) % FLAGS_shard_num) + 1;
            receiver_shard = "Shard" + std::to_string(r_id);
        } else {
            receiver_shard = group;
        }

        // 用堆分配 Closure，发起真正的异步请求
        BenchClosure* done = new BenchClosure(group);
        done->cntl.set_timeout_ms(FLAGS_timeout_ms);
        
        transaction::Transaction* tx = done->request.mutable_tx();
        tx->set_tx_id(std::to_string(butil::gettimeofday_us()) + "_" + std::to_string(butil::fast_rand_less_than(100000)));
        tx->set_sender(sender_acc);
        tx->set_receiver(receiver_acc);
        tx->set_amount(1);
        tx->set_nonce(0);
        tx->set_sender_shard(group);
        if (FLAGS_payload_size > 0) tx->set_payload(g_payload_data);
        tx->set_receiver_shard(receiver_shard);
        tx->set_start_timestamp_us(loop_start_us); // [CO-fix] use intended dispatch time

        g_inflight_req.fetch_add(1, std::memory_order_relaxed);
        g_sent_req.fetch_add(1, std::memory_order_relaxed);
        
        // 异步调用，立即返回，不阻塞发包循环
        stub.SubmitTx(&done->cntl, &done->request, &done->response, done);

        // Pacing mechanism for open-loop benchmark
        // [fix] 开环 Pacing：先 usleep 让出 CPU 给 bthread 回调，末端短暂自旋保精度
        // 纯自旋 (busy-wait) 会占满 CPU，饿死同机器上的 bthread RPC 回调，
        // 导致 BenchClosure::Run() 无法被调度，g_total_req 永远为 0。
        int64_t target_time_us = loop_start_us + interval_us;
        int64_t now_us = butil::gettimeofday_us();
        if (target_time_us - now_us > 500) {
            // 粗粒度 sleep：大部分等待时间交还 OS，让 bthread 回调可运行
            usleep(static_cast<useconds_t>(target_time_us - now_us - 500));
        }
        // 精细自旋：最后 ≤500μs 内保持精度
        while (butil::gettimeofday_us() < target_time_us) {
#if defined(__x86_64__) || defined(__i386__)
            asm volatile("pause\n": : :"memory");
#endif
        }
    }
    return NULL;
}

int main(int argc, char* argv[]) {
    google::ParseCommandLineFlags(&argc, &argv, true);
    butil::AtExitManager exit_manager;
    if (FLAGS_payload_size > 0) {
        g_payload_data.resize(FLAGS_payload_size, 'A');
    }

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
    
    // Parse last entry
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

    int64_t elapsed_s = 0;
    int64_t last_success_count = 0;
    int64_t measure_start_s = 0;
    
    while (!brpc::IsAskedToQuit()) {
        sleep(1);
        elapsed_s++;

        if (!g_warmup_done.load()) {
            int64_t remaining = FLAGS_warmup_s - elapsed_s;
            LOG(INFO) << "[WARMUP] elapsed=" << elapsed_s << "s"
                      << " remaining=" << (remaining > 0 ? remaining : 0) << "s"
                      << " sent_total=" << g_sent_req.load();
            if (elapsed_s >= FLAGS_warmup_s) {
                // 放行开门：让子线程去收集延迟数据
                g_warmup_done.store(true, std::memory_order_release);
                g_total_req.store(0);
                g_sent_req.store(0);
                
                last_success_count = 0;
                measure_start_s = 0;
                LOG(INFO) << "[WARMUP DONE] Open-loop started. target_qps=" << FLAGS_target_qps 
                          << " max_inflight=" << FLAGS_max_inflight;
            }
        } else {
            measure_start_s++;
            int64_t cur = g_total_req.load();
            int64_t tps_1s = cur - last_success_count;
            last_success_count = cur;
            
            LOG(INFO) << "[MEASURE t=" << measure_start_s << "s]"
                      << " in_flight=" << g_inflight_req.load(std::memory_order_relaxed)
                      << " tps_1s=" << tps_1s
                      << " avg_tps=" << (measure_start_s > 0 ? cur / measure_start_s : 0)
                      << " latency_avg=" << g_latency_recorder.latency(1) << "us"
                      << " p50=" << g_latency_recorder.latency_percentile(0.50) << "us"
                      << " p99=" << g_latency_recorder.latency_percentile(0.99) << "us";
        }
    }

    LOG(INFO) << "Client is going to quit...";
    for (int i = 0; i < FLAGS_thread_num; ++i) {
        if (!FLAGS_use_bthread) {
            pthread_join(pids[i], NULL);
        } else {
            bthread_join(tids[i], NULL);
        }
    }

    // 格式化的全局测试最终报告输出 (供论文抽图表时使用)
    std::cout << "\n======================================================\n";
    std::cout << "                  FINAL REPORT                        \n";
    std::cout << "======================================================\n";
    std::cout << "  - Target QPS:       " << FLAGS_target_qps << "\n";
    std::cout << "  - Actual Avg TPS:   " << (measure_start_s > 0 ? g_total_req.load() / measure_start_s : 0) << "\n";
    std::cout << "  - Total Successful: " << g_total_req.load() << "\n";
    std::cout << "  - Latency Avg:      " << g_latency_recorder.latency() << " us\n";
    std::cout << "  - Latency P50:      " << g_latency_recorder.latency_percentile(0.50) << " us\n";
    std::cout << "  - Latency P90:      " << g_latency_recorder.latency_percentile(0.90) << " us\n";
    std::cout << "  - Latency P99:      " << g_latency_recorder.latency_percentile(0.99) << " us\n";
    std::cout << "  - Latency P99.9:    " << g_latency_recorder.latency_percentile(0.999) << " us\n";
    std::cout << "  - Latency P99.99:   " << g_latency_recorder.latency_percentile(0.9999) << " us\n";
    std::cout << "  - Max Latency:      " << g_latency_recorder.max_latency() << " us\n";
    std::cout << "======================================================\n\n";

    return 0;
}