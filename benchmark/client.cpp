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
#include <braft/tx_crypto.h>
#include <butil/fast_rand.h>
#include <butil/logging.h>
#include <bvar/bvar.h>
#include <iostream>
#include <map>
#include <memory>
#include <atomic>
#include <unistd.h>
#include "transaction.pb.h"

// ======================== Core Performance Tuning Flags ========================
DEFINE_int32(target_qps, 100000, "Target QPS for Open-loop benchmark");
DEFINE_int32(thread_num, 50, "Number of hardware threads/queues to drive load");
DEFINE_int32(max_inflight, 20000, "Max in-flight RPC requests to prevent Client OOM");
DEFINE_int32(timeout_ms, 10000, "Timeout per RPC in ms; must be >> max server block latency");
DEFINE_int32(leader_discovery_timeout_ms, 1000,
             "Total budget for one leader-discovery attempt (refresh_leader), in ms. "
             "Kept small on purpose: a sender thread pays this SYNCHRONOUSLY every time "
             "it picks a shard whose leader is unknown, so a large value lets one slow "
             "shard stall every sender thread. NOTE: must NOT be named "
             "'discovery_timeout_ms' — brpc's discovery_naming_service.cpp already "
             "defines that name and gflags aborts at startup on duplicates.");
DEFINE_int32(warmup_s, 10, "Warm-up seconds; stats during this window are discarded");
DEFINE_int32(leader_discovery_backoff_ms, 1000,
             "Per-shard circuit-breaker window (ms). After a leader-discovery attempt "
             "for a shard fails, other sender threads SKIP that shard for this long "
             "instead of each paying the synchronous discovery cost. Bounds the total "
             "discovery cost of one unreachable shard to ~1 attempt per window, and "
             "bounds how long a genuine leader change takes to be noticed.");
// ===============================================================================

DEFINE_bool(use_bthread, false, "Use bthread to send requests");
DEFINE_int32(account_num, 10, "Number of accounts");
DEFINE_int32(shard_num, 2, "Total number of shards");
DEFINE_int32(cross_shard_ratio, 0, "Percentage of cross-shard transactions (0-100); 0=intra-shard baseline");
DEFINE_int32(payload_size, 0, "Size in bytes for the extra random payload");
DEFINE_string(all_conf, "", "Configuration of all shards, format: Group1:conf1;Group2:conf2...");
DEFINE_bool(direct_peer_mode, false, "Send directly to configured peers instead of using braft leader discovery");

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
std::atomic<int64_t> g_failed_req(0);
std::vector<std::string> g_groups;
std::map<std::string, std::vector<braft::PeerId>> g_group_peers;
std::string g_payload_data;
std::atomic<bool> g_warmup_done(false);

// [circuit breaker] Per-group deadline (us) before which NO sender thread retries
// leader discovery for that group. Only the thread that wins the CAS pays the
// synchronous refresh_leader(); everyone else skips the shard cheaply.
// Indexed by the group's position in g_groups; sized in main() before threads start.
static std::unique_ptr<std::atomic<int64_t>[]> g_next_discovery_us;

// 异步回调类：请求到达后在此处理返回结果，不阻塞主发送线程
class BenchClosure : public google::protobuf::Closure {
public:
    BenchClosure(const std::string& group) : _group(group) {}
    void Run() override {
        // self_guard 确保在函数退出时自动释放自身堆内存
        std::unique_ptr<BenchClosure> self_guard(this);
        g_inflight_req.fetch_sub(1, std::memory_order_relaxed);
        
        if (cntl.Failed()) {
            int64_t failed = g_failed_req.fetch_add(1, std::memory_order_relaxed) + 1;
            if (failed <= 10 || failed % 1000 == 0) {
                LOG(WARNING) << "SubmitTx failed count=" << failed
                             << " group=" << _group
                             << " remote=" << cntl.remote_side()
                             << " error_code=" << cntl.ErrorCode()
                             << " error_text=" << cntl.ErrorText();
            }
            if (cntl.ErrorCode() != brpc::ELIMIT && cntl.ErrorCode() != EAGAIN) {
                braft::rtb::update_leader(_group, braft::PeerId());
            }
            return;
        }
        if (!transaction::auth::verify(response)) {
            int64_t failed = g_failed_req.fetch_add(1, std::memory_order_relaxed) + 1;
            if (failed <= 10 || failed % 1000 == 0) {
                LOG(WARNING) << "SubmitTx response ECDSA verification failed count=" << failed
                             << " group=" << _group
                             << " remote=" << cntl.remote_side();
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

// Advance the open-loop pacing clock by one slot. Extracted so the
// circuit-breaker skip path can consume its slot exactly like a real send does --
// that is what preserves the "4/5 of the offered load reaches healthy shards,
// 1/5 is dropped" semantics of the fault-injection experiment.
// [no busy-wait] Sleep for the WHOLE remaining interval; never spin.
//
// WHY THIS CHANGED: this used to sleep until 500us before the target and then
// spin on `asm volatile("pause")` for the remainder, to sharpen the pacing edge.
// At this benchmark's settings that spin consumes most of the controller:
//     interval_us = 1000000 * thread_num / target_qps
//                 = 1000000 * 50 / 25000 = 2000us
//     -> 500 sends/s per thread, each spinning up to 500us
//     -> 0.25 CPU-seconds per second per thread = 25% duty
//     -> x50 threads = 12.5 CORES of pure busy-wait
// A spinning bthread does NOT yield its worker pthread, so those 12.5 cores are
// taken away from brpc's RPC callbacks and from the other sender bthreads.
//
// MEASURED: the controller's loadavg settles at 12.4, matching the 12.5 cores
// computed above. That leaves the box at its limit, and any additional work tips
// it over. During a one-shard fault, in_flight went to EXACTLY 0 for seven
// seconds -- not "low", zero -- meaning no sender bthread was scheduled at all
// while the fault's failed-RPC callbacks and route-table writes were handled.
// The client's own comment further down already named this failure mode
// ("纯自旋 (busy-wait) 会占满 CPU，饿死同机器上的 bthread RPC 回调"), but the fix
// at the time only shortened the spin instead of removing it.
//
// COST OF REMOVING IT: bthread_usleep has ~100us granularity, so per-thread
// pacing jitter grows from ~0 to ~100us. Each thread paces against its own
// absolute clock, so the aggregate offered rate is unchanged -- the jitter does
// not accumulate across threads. A small constant rate error is a far better
// trade than saturating the box that also runs the RPC callbacks.
static void pace_advance(int64_t loop_start_us, int64_t interval_us,
                         int64_t* next_send_time_us) {
    int64_t target_time_us = loop_start_us + interval_us;
    int64_t now_us = butil::gettimeofday_us();
    const int64_t wait_us = target_time_us - now_us;
    if (wait_us > 0) {
        // 全部等待时间交还 OS，让 bthread 回调与本机其它 sender 可运行
        bthread_usleep(static_cast<useconds_t>(wait_us));
    }
    *next_send_time_us = target_time_us;
    now_us = butil::gettimeofday_us();
    // 反堆积爆发：落后物理时钟太多(例如系统卡死)就把计划时间拉回当下
    if (now_us > *next_send_time_us + 1000000) {
        *next_send_time_us = now_us;
    }
}

static void* sender(void* arg) {
    thread_local std::map<std::string, std::shared_ptr<brpc::Channel>> channel_cache;

    // 根据目标 QPS 计算每个线程需要负责的发送间隔 (开环核心 Pacing)
    int64_t interval_us = (1000000L * FLAGS_thread_num) / FLAGS_target_qps;
    if (interval_us <= 0) interval_us = 1;
    
    int64_t next_send_time_us = butil::gettimeofday_us();

    while (!brpc::IsAskedToQuit()) {
        if (g_groups.empty()) {
            bthread_usleep(100000);
            next_send_time_us = butil::gettimeofday_us();
            continue;
        }

        // [CO-fix] Capture intended dispatch time BEFORE any backpressure wait.
        // The original if+continue silently discarded the queueing wait (Coordinated Omission).
        int64_t loop_start_us = next_send_time_us;

        // Blocking wait (not skip): queueing delay is now included in the E2E latency measurement.
        while (g_inflight_req.load(std::memory_order_relaxed) >= FLAGS_max_inflight) {
            bthread_usleep(500);
        }

        const size_t gi = butil::fast_rand_less_than(g_groups.size());
        std::string group = g_groups[gi];

        braft::PeerId leader;
        if (FLAGS_direct_peer_mode) {
            auto peers_it = g_group_peers.find(group);
            if (peers_it == g_group_peers.end() || peers_it->second.empty()) {
                bthread_usleep(10000);
                continue;
            }
            leader = peers_it->second[butil::fast_rand_less_than(peers_it->second.size())];
        } else {
            if (braft::rtb::select_leader(group, &leader) != 0) {
                // [circuit breaker] At most ONE thread per group per backoff window
                // pays the synchronous discovery cost; every other thread skips the
                // shard after one atomic read. Without this, an unreachable shard
                // costs EVERY sender thread a full discovery on each pick, and total
                // throughput collapses far below the 4/5 that the fault justifies
                // (measured: 616/s instead of 4000/s with 1 of 5 shards down).
                const int64_t _now_us = butil::gettimeofday_us();
                int64_t _due_us = g_next_discovery_us[gi].load(std::memory_order_relaxed);
                if (_now_us < _due_us) {
                    // Window still closed for this shard: skip it cheaply.
                } else if (g_next_discovery_us[gi].compare_exchange_strong(
                               _due_us,
                               _now_us + (int64_t)FLAGS_leader_discovery_backoff_ms * 1000)) {
                    // Won the claim: this thread runs the (bounded) discovery so a
                    // genuine leader change is still noticed within one window.
                    butil::Status st = braft::rtb::refresh_leader(
                        group, FLAGS_leader_discovery_timeout_ms);
                    if (!st.ok()) {
                        bthread_usleep(10000);
                    }
                }
                // Consume the pacing slot as if we had sent. The shard's share of the
                // offered load is DROPPED, not rerouted, so the 4/5 throughput
                // semantics of this experiment are preserved.
                pace_advance(loop_start_us, interval_us, &next_send_time_us);
                continue;
            }
        }

        std::shared_ptr<brpc::Channel> channel_ptr;
        auto it = channel_cache.find(leader.to_string());
        if (it != channel_cache.end()) {
            channel_ptr = it->second;
        } else {
            channel_ptr = std::make_shared<brpc::Channel>();
            if (channel_ptr->Init(leader.addr, NULL) != 0) {
                static std::atomic<int64_t> init_failures(0);
                int64_t failed = init_failures.fetch_add(1, std::memory_order_relaxed) + 1;
                if (failed <= 10 || failed % 1000 == 0) {
                    LOG(WARNING) << "Fail to init direct channel count=" << failed
                                 << " group=" << group
                                 << " peer=" << leader;
                }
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
        static std::atomic<uint64_t> g_tx_seq{0};
        tx->set_tx_id(std::to_string(butil::gettimeofday_us()) + "_" +
                      std::to_string(getpid()) + "_" +
                      std::to_string(g_tx_seq.fetch_add(1, std::memory_order_relaxed)));
        tx->set_sender(sender_acc);
        tx->set_receiver(receiver_acc);
        tx->set_amount(1);
        tx->set_nonce(0);
        tx->set_sender_shard(group);
        if (FLAGS_payload_size > 0) tx->set_payload(g_payload_data);
        tx->set_receiver_shard(receiver_shard);
        tx->set_start_timestamp_us(loop_start_us); // [CO-fix] use intended dispatch time

        if (!transaction::auth::sign(tx) || !transaction::auth::sign(&done->request)) {
            LOG(ERROR) << "Failed to ECDSA-sign transaction/request for group=" << group;
            delete done;
            pace_advance(loop_start_us, interval_us, &next_send_time_us);
            continue;
        }

        g_inflight_req.fetch_add(1, std::memory_order_relaxed);
        g_sent_req.fetch_add(1, std::memory_order_relaxed);
        
        // 异步调用，立即返回，不阻塞发包循环
        stub.SubmitTx(&done->cntl, &done->request, &done->response, done);

        // Pacing mechanism for open-loop benchmark
        // [fix] 开环 Pacing：先 usleep 让出 CPU 给 bthread 回调，末端短暂自旋保精度
        // 纯自旋 (busy-wait) 会占满 CPU，饿死同机器上的 bthread RPC 回调，
        // 导致 BenchClosure::Run() 无法被调度，g_total_req 永远为 0。
        pace_advance(loop_start_us, interval_us, &next_send_time_us);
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
                 c.list_peers(&g_group_peers[group]);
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
                 c.list_peers(&g_group_peers[group]);
                 g_groups.push_back(group);
                 LOG(INFO) << "Added group: " << group;
             }
        }
    }

    if (g_groups.empty()) {
        LOG(ERROR) << "No groups found in all_conf!";
        return -1;
    }

    // [circuit breaker] Size the per-group discovery deadlines now that the group
    // list is final and BEFORE any sender thread starts reading them.
    g_next_discovery_us = std::make_unique<std::atomic<int64_t>[]>(g_groups.size());
    for (size_t _gi = 0; _gi < g_groups.size(); ++_gi) {
        g_next_discovery_us[_gi].store(0, std::memory_order_relaxed);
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
