#include <gflags/gflags.h>
#include <butil/logging.h>
#include <butil/time.h>
#include <brpc/server.h>
#include <brpc/channel.h>
#include <bthread/bthread.h>
#include <braft/raft.h>
#include <braft/util.h>
#include <braft/storage.h>
#include <braft/route_table.h>
#include <braft/transaction_coordinator.h>
#include <braft/ec_manager.h>
#include "braft/block_producer.h"
#include <braft/tx_crypto.h>
#include <bvar/bvar.h>
#include "transaction.pb.h"
#include <openssl/sha.h>
#include <iomanip>
#include <deque>
#include <unordered_map>
#include <map>
#include <mutex>
#include <cstdint>
#include <chrono>
#include <fstream>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <unistd.h>
#include <vector>
#include <algorithm>

DEFINE_bool(disable_cli, false, "Disable raft cli service");
DEFINE_int32(election_timeout_ms, 1000, "Start election in such milliseconds if disconnect with the leader");
DEFINE_int32(port, 8100, "Listen port of this peer");
DEFINE_string(ip, "127.0.0.1", "Listening IP");
DEFINE_int32(snapshot_interval, 30, "Interval between each snapshot");
DEFINE_string(conf, "", "Initial configuration of the replication group");
DEFINE_string(data_path, "./data", "Path of data stored on");
DEFINE_string(group, "Shard1", "Id of the replication group");
DEFINE_string(peer_conf, "", "Configuration of the peer shard");
DEFINE_string(all_conf, "", "Configuration of all shards (format: ShardName:Conf;ShardName:Conf)");
DEFINE_int32(initial_account_num, 10, "Number of initial accounts to create (User0 ... UserN-1)");
DEFINE_int32(block_interval, 5000, "Block production interval");
DEFINE_int32(max_items_per_block, 2000, "Max items (txs) per block");
DEFINE_int32(hot_map_reserve, 262144, "Initial bucket count for hot benchmark maps");
DEFINE_int32(EC_K, 2, "Erasure Coding K parameter (legacy fallback when -all_conf is empty)");
DEFINE_int32(EC_M, 1, "Erasure Coding M parameter (legacy fallback when -all_conf is empty)");
DEFINE_int32(ec_f, -1,
             "Fault threshold f for EC:(f+1, N) and 2f+1 ACK gate. "
             "-1 derives f = (N - 1) / 4 from total nodes N in -all_conf.");
DEFINE_bool(enable_ec, false, "Enable Erasure Coding distribution");
DECLARE_int32(ec_distribute_timeout_ms);

// [Block-TPS saturation] -saturate_blocks_for_tps is defined in libbraft
// (block_producer.cpp). When on, the block factory pads under-full blocks with
// no-op txs up to -max_items_per_block so every committed block carries a full
// batch; padding txs carry this payload size to match real block bytes and are
// skipped during apply. Set -saturate_block_pad_payload_bytes to -payload_size.
DECLARE_bool(saturate_blocks_for_tps);
DEFINE_int32(saturate_block_pad_payload_bytes, 512,
             "Payload bytes per padding tx when -saturate_blocks_for_tps is on; "
             "match -payload_size for faithful block size.");
DEFINE_bool(recover_from_ec, false,
    "On startup, reconstruct shard state from EC chunks stored on other shards. "
    "Used for shard-recovery fault-injection experiments. "
    "Requires -enable_ec=true and valid -all_conf.");


DEFINE_int32(two_pc_apply_wait_ms, 1500,
             "How long a Prepare/Commit/Abort RPC waits for its record to be "
             "applied before refusing the ack. Must stay below "
             "-two_pc_rpc_timeout_ms so the coordinator can retry cleanly.");

bvar::LatencyRecorder g_server_latency("server_tx_latency");
bvar::LatencyRecorder g_commit_latency("server_commit_latency");

static int64_t non_negative_delta(int64_t end_us, int64_t start_us) {
    return end_us > start_us ? end_us - start_us : 0;
}

template <typename Map>
static int64_t map_get_or(const Map& values, const std::string& key, int64_t fallback) {
    typename Map::const_iterator it = values.find(key);
    return it == values.end() ? fallback : it->second;
}

// Helper function to manually parse IPv6 addresses with brackets [IPv6]:port:idx
// Standard braft::Configuration::parse_from uses sscanf which fails on brackets.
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
    
    // Now remaining should start with :Port optionally :Idx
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
        // Must use string-based str2endpoint for IPv6/Extended Endpoints
        std::string buf = "[" + ip_str + "]:" + std::to_string(port);
        ret = butil::str2endpoint(buf.c_str(), &ep);
        if (ret != 0) {
            // LOG(ERROR) << "str2endpoint(ipv6) failed for: " << buf;
        }
    } else {
        ret = butil::str2endpoint(ip_str.c_str(), port, &ep);
        if (ret != 0) {
            // LOG(ERROR) << "str2endpoint(ipv4) failed for: " << ip_str << ":" << port;
        }
    }
    
    if (ret != 0) return -1;
    *peer = braft::PeerId(ep, idx);
    // LOG(INFO) << "Parsed peer: " << *peer;
    return 0;
}

int parse_configuration(const std::string& conf_str, braft::Configuration* conf) {
    // LOG(INFO) << "Input conf_str: " << conf_str;
    conf->reset();
    if (conf_str.empty()) return 0;
    
    std::string str = conf_str;
    size_t pos = 0;
    while ((pos = str.find(',')) != std::string::npos) {
        std::string token = str.substr(0, pos);
        braft::PeerId peer;
        if (parse_peer(token, &peer) != 0) {
            // LOG(ERROR) << "Fail to parse peer: " << token;
            return -1;
        }
        conf->add_peer(peer);
        str.erase(0, pos + 1);
    }
    if (!str.empty()) {
        braft::PeerId peer;
        if (parse_peer(str, &peer) != 0) {
            // LOG(ERROR) << "Fail to parse peer: " << str;
            return -1;
        }
        conf->add_peer(peer);
    }
    // LOG(INFO) << "Parsed configuration info: " << *conf;
    return 0;
}

namespace transaction {

// --- State Machine ---
class BlockchainStateMachine : public braft::StateMachine {
public:
    struct AccountState {
        int64_t balance;
        uint64_t nonce;
    };

    // Initialize with some hard-coded accounts when the blockchain starts for the first time
    BlockchainStateMachine() 
        : _node(NULL)
        , _leader_term(-1)
        , _block_height(0)
        , _recovery_done(true)
    {
        // hard-coded account for every shard
        // Initial money for testing
        // Parse all_conf if provided
        parse_all_conf();
        
        // Initialize accounts
        if (FLAGS_initial_account_num > 0) {
            _accounts.reserve(static_cast<size_t>(FLAGS_initial_account_num) + 2);
            for (int i = 0; i < FLAGS_initial_account_num; ++i) {
                std::string acc_name = "User" + std::to_string(i);
                _accounts[acc_name].balance = 10000;
                _accounts[acc_name].nonce = 0;
            }
        }

        const size_t hot_reserve = static_cast<size_t>(std::max(1024, FLAGS_hot_map_reserve));
        _pending_2pc_txs.reserve(hot_reserve);
        _pending_client_rpcs.reserve(hot_reserve);
        _submit_recv_map.reserve(hot_reserve);
        _ingress_enqueue_us_map.reserve(hot_reserve);
        _enqueue_done_map.reserve(hot_reserve);
        _batch_wait_map.reserve(hot_reserve);
        _block_build_us_map.reserve(hot_reserve);
        _consensus1_start_map.reserve(hot_reserve);
        _consensus2_start_map.reserve(hot_reserve);
        _prepare_start_map.reserve(hot_reserve / 4);
        _prepare_recv_map.reserve(hot_reserve / 4);
        _prepare_apply_map.reserve(hot_reserve / 4);
        _commit_recv_map.reserve(hot_reserve / 4);
        _prepare_batch_wait_map.reserve(hot_reserve / 4);
        _prepare_block_build_us_map.reserve(hot_reserve / 4);
        _commit_batch_wait_map.reserve(hot_reserve / 4);
        _commit_block_build_us_map.reserve(hot_reserve / 4);

        _accounts["A"].balance = 10000;
        _accounts["B"].balance = 10000;
    }
    
    // Parse the all_conf flag into a map
    void parse_all_conf() {
        if (FLAGS_all_conf.empty()) return;
        
        std::string confs = FLAGS_all_conf;
        size_t pos = 0;
        std::string token;
        while ((pos = confs.find(";")) != std::string::npos) {
            token = confs.substr(0, pos);
            parse_single_conf(token);
            confs.erase(0, pos + 1);
        }
        parse_single_conf(confs);
        
        // LOG(INFO) << "Parsed " << _shard_confs.size() << " shard configurations from all_conf.";
    }

    void parse_single_conf(const std::string& entry) {
        size_t colon_pos = entry.find(":");
        if (colon_pos == std::string::npos) return;
        std::string name = entry.substr(0, colon_pos);
        std::string conf = entry.substr(colon_pos + 1);
        _shard_confs[name] = conf;
        // LOG(INFO) << "  Shard: " << name << " -> " << conf;
    }

    virtual ~BlockchainStateMachine() {
        if (_node) _node->block_producer()->stop();
    }

    // Initialize the state machine with the Raft node, called in main()
    void init(braft::Node* node) {
        _node = node;

        // [recovery gate] Defence in depth against the height-collision bug:
        // production stays closed until the shard's height is actually known.
        // The deferred node start in main() (node.start() runs only AFTER the
        // recovery) already removes the race this first guarded -- the node
        // cannot be elected while it is still rebuilding. What it does NOT
        // close is the other hole: a node whose recovery FAILED ("No blocks
        // found on remote peers", PARTIAL RECOVERY, no EC peers) still joins
        // raft, and must never build a block from _block_height == 0.
        _recovery_done.store(!FLAGS_recover_from_ec);

        // use the block producer implemented in braft to batch transactions into blocks
        _node->block_producer()->set_block_factory([this](
            const std::vector<std::string>& txs_data,
            const std::vector<std::string>& prepares_data,
            const std::vector<std::string>& commits_data,
            const std::vector<std::string>& aborts_data,
            const std::vector<std::string>& ref_msgs_data
        ) -> braft::ProducedBlock {
            // Data shards never produce reference-committee items; the vector is
            // drained by BlockProducer's pool plumbing but stays empty here.
            (void)ref_msgs_data;
            braft::ProducedBlock result;
            // [recovery gate] Never build a block before the height is known.
            // Returning an empty ProducedBlock makes produce_block() put the
            // already-drained items back and return without calling apply()
            // (block_producer.cpp: "if (block.data.empty()) { readd_items(...);
            // return; }"), so no height is consumed and no raft entry is
            // created. This MUST stay the first statement: the loops below
            // already record latency-map side effects for the same tx_ids.
            if (!_recovery_done.load()) {
                return result;
            }
            Block block;
            
            int64_t build_start_us = butil::gettimeofday_us();
            std::vector<std::string> tx_ids;
            std::vector<std::string> prepare_ids;
            std::vector<std::string> commit_ids;
            for (const auto& data : txs_data) {
                Transaction tx;
                if (tx.ParseFromString(data)) {
                    *block.add_txs() = tx;
                    tx_ids.push_back(tx.tx_id());
                    std::lock_guard<std::mutex> lock(_mutex);
                    if (tx.has_start_timestamp_us()) {
                        int64_t enqueue_done = map_get_or(_enqueue_done_map, tx.tx_id(), build_start_us);
                        _batch_wait_map[tx.tx_id()] = non_negative_delta(build_start_us, enqueue_done);
                    }
                    }
            }
            for (const auto& data : prepares_data) {
                PrepareRequest req;
                if (req.ParseFromString(data)) {
                    *block.add_prepares() = req;
                    prepare_ids.push_back(req.tx_id());
                    std::lock_guard<std::mutex> lock(_mutex);
                    int64_t prep_recv = map_get_or(_prepare_recv_map, req.tx_id(), build_start_us);
                    _prepare_batch_wait_map[req.tx_id()] = non_negative_delta(build_start_us, prep_recv);
                }
            }
            for (const auto& data : commits_data) {
                CommitRequest req;
                if (req.ParseFromString(data)) {
                    *block.add_commits() = req;
                    commit_ids.push_back(req.tx_id());
                    std::lock_guard<std::mutex> lock(_mutex);
                    int64_t com_recv = map_get_or(_commit_recv_map, req.tx_id(), build_start_us);
                    _commit_batch_wait_map[req.tx_id()] = non_negative_delta(build_start_us, com_recv);
                }
            }
            for (const auto& data : aborts_data) {
                AbortRequest req;
                if (req.ParseFromString(data)) *block.add_aborts() = req;
            }

            // [Block-TPS saturation] pad to a full batch with no-op txs so each
            // committed block carries batch-sized payload, making Block_TPS =
            // blocks/s * batch reflect saturated capacity. Padding txs use a
            // sentinel tx_id ("__PAD__"), stay intra-shard, carry no
            // start_timestamp_us, and are skipped in process_block; they are not
            // added to tx_ids so no latency maps are polluted. Only active when
            // -saturate_blocks_for_tps is on.
            if (FLAGS_saturate_blocks_for_tps) {
                int cur_items = block.txs_size() + block.prepares_size()
                              + block.commits_size() + block.aborts_size();
                int target = FLAGS_max_items_per_block;
                if (target > cur_items) {
                    int pad_bytes = FLAGS_saturate_block_pad_payload_bytes > 0
                                  ? FLAGS_saturate_block_pad_payload_bytes : 0;
                    std::string pad_payload(pad_bytes, 'x');
                    for (int i = cur_items; i < target; ++i) {
                        auto* d = block.add_txs();
                        d->set_tx_id("__PAD__");
                        d->set_sender("__PAD__");
                        d->set_receiver("__PAD__");
                        d->set_amount(0);
                        d->set_nonce(0);
                        d->set_sender_shard(FLAGS_group);
                        d->set_receiver_shard(FLAGS_group);
                        if (pad_bytes > 0) d->set_payload(pad_payload);
                    }
                }
            }

            if (block.txs_size() == 0 && block.prepares_size() == 0 &&
                block.commits_size() == 0 && block.aborts_size() == 0) {
                return result;
            }

            // Setting Protobuf metadata for the block
            std::string parent_hash;
            {
                std::lock_guard<std::mutex> lock(_mutex);
                parent_hash = _last_block_hash.empty()
                    ? braft::crypto::sha256_string("genesis")
                    : _last_block_hash;
            }
            if (!transaction::auth::fill_and_sign_block_header(
                    &block, _block_height.load() + 1, butil::gettimeofday_us(), parent_hash)) {
                LOG(ERROR) << "Failed to ECDSA-sign BlockHeader";
                return result;
            }

            //Adapt to ZeroOutputStream for Protobuf serialization
            butil::IOBuf data;
            butil::IOBufAsZeroCopyOutputStream wrapper(&data);
            if (block.SerializeToZeroCopyStream(&wrapper)) {
                result.data = data.to_string();
                result.height = block.header().height();
                int64_t build_done_us = butil::gettimeofday_us();
                int64_t block_build_us = non_negative_delta(build_done_us, build_start_us);
                std::lock_guard<std::mutex> lock(_mutex);
                for (const std::string& tx_id : tx_ids) {
                    _block_build_us_map[tx_id] = block_build_us;
                    _consensus1_start_map[tx_id] = build_done_us;
                }
                for (const std::string& tx_id : prepare_ids) {
                    _prepare_block_build_us_map[tx_id] = block_build_us;
                    _prepare_start_map[tx_id] = build_done_us;
                }
                for (const std::string& tx_id : commit_ids) {
                    _commit_block_build_us_map[tx_id] = block_build_us;
                    _consensus2_start_map[tx_id] = build_done_us;
                }
            }
            return result;
        });

        // start block production thread in background
        
        // Parse all peers from all_conf for EC distribution
        std::vector<std::pair<braft::PeerId, std::string>> local_peers;
        std::vector<std::pair<braft::PeerId, std::string>> remote_peers;
        
        for (auto& kv : _shard_confs) {
            braft::Configuration conf;
            if (parse_configuration(kv.second, &conf) == 0) {
                std::vector<braft::PeerId> shard_peers;
                conf.list_peers(&shard_peers);
                
                if (kv.first == FLAGS_group) {
                     for (auto& p : shard_peers) local_peers.emplace_back(p, kv.first);
                } else {
                     for (auto& p : shard_peers) remote_peers.emplace_back(p, kv.first);
                }
            }
        }
        
        std::vector<std::pair<braft::PeerId, std::string>> final_peers;
        int rot_offset = 0;
        if (!remote_peers.empty()) {
            // ================= [EC spread] =================
            // ONLY the first K+M entries of final_peers are ever used:
            //   ECManager::distribute_chunks    -> i < chunks.size()  (== K+M)
            //   ECManager::reconstruct_block    -> n_try = min(peers.size(), K+M)
            //   ECManager::discover_max_height  -> try_peers = min(peers.size(), K+M)
            // Chunk i lives on peers[i] and NOWHERE else (ec_manager.cpp:535-538),
            // so those first K+M entries ARE this shard's complete holder set.
            //
            // Two orderings have been used here; each collapses a DIFFERENT
            // dimension of that window, and only one of them is merely a
            // performance problem:
            //   (ip, port)  [PeerId's own order] -- a host's nodes are contiguous,
            //       so the K+M window lands on 1-2 MACHINES. Load/IO problem.
            //   (port, ip)  [previous override]  -- ports are
            //       BASE_PORT + (shard-1)*PORT_STRIDE + node, so ordering by port
            //       IS ordering by shard, and the window lands inside ONE SHARD.
            //       CORRECTNESS problem: killing that single shard destroys K+M of
            //       K+M chunks, recovery cannot decode, and the run reports
            //       "PARTIAL RECOVERY: 0/N blocks, stopped at height=0,
            //        elapsed_ms=0..14" (reconstruct_block returns "" for h=1 with
            //       no network round trip, so the loop breaks immediately and
            //       last_good_height stays 0).
            //       Measured at 25 shards x 40 replicas with (port, ip): every one
            //       of Shard1's six chunks landed on Shard2, and every one of
            //       Shard2..Shard25's landed on Shard1. Killing {1,2,3,4,5} wiped
            //       BOTH, i.e. the whole cluster's EC redundancy, and all five
            //       targets reconstructed 0 blocks. M=2 bought nothing.
            //
            // The window must span K+M DISTINCT SHARDS, so that losing any M of
            // them still leaves >= K chunks to decode. Host spread then follows
            // for free: the per-shard node rotation maps equal node indices onto
            // different hosts, so K+M entries drawn from K+M different shards also
            // land on K+M different machines.
            //
            // Round-robin: one node from every other shard per pass. Deterministic
            // (same all_conf and same FLAGS_group on every node of the shard),
            // which is what keeps "chunk i -> peers[i]" consistent across the
            // shard -- if two nodes disagreed on the order they would disagree on
            // where chunk i lives.
            {
                std::map<std::string, std::vector<std::pair<braft::PeerId, std::string>>> by_shard;
                for (const auto& p : remote_peers) {
                    by_shard[p.second].push_back(p);
                }

                size_t max_nodes = 0;
                for (auto& kv : by_shard) {
                    // stable node order inside each shard, so pass r means
                    // "node r of every shard"
                    std::sort(kv.second.begin(), kv.second.end(),
                              [](const std::pair<braft::PeerId, std::string>& a,
                                 const std::pair<braft::PeerId, std::string>& b) {
                                  if (a.first.addr.port != b.first.addr.port) {
                                      return a.first.addr.port < b.first.addr.port;
                                  }
                                  return a.first < b.first;
                              });
                    if (kv.second.size() > max_nodes) {
                        max_nodes = kv.second.size();
                    }
                }

                remote_peers.clear();
                remote_peers.reserve(by_shard.size() * max_nodes);
                for (size_t r = 0; r < max_nodes; ++r) {
                    for (const auto& kv : by_shard) {
                        if (r < kv.second.size()) {
                            remote_peers.push_back(kv.second[r]);
                        }
                    }
                }
            }
            
            if (FLAGS_group.find("Shard") == 0) {
                 try {
                     int shard_num = std::stoi(FLAGS_group.substr(5));
                     int remote_count = (int)remote_peers.size();
                     if (remote_count > 0) rot_offset = shard_num % remote_count;
                 } catch (...) {}
            }
            
            if (rot_offset > 0 && rot_offset < (int)remote_peers.size()) {
                std::rotate(remote_peers.begin(), remote_peers.begin() + rot_offset, remote_peers.end());
            }
            final_peers.insert(final_peers.end(), remote_peers.begin(), remote_peers.end());
        }
        
        if (!local_peers.empty()) {
             // Local peers keep the (port, ip) order. This tail is only reached
             // when remote_count < K+M, i.e. fewer than K+M other shards exist.
             // A killed shard cannot read its own chunks anyway (its data was
             // wiped with the rest of it), so this is a degenerate fallback and
             // not a fault-tolerance path -- do NOT count it as spare chunks.
             std::sort(local_peers.begin(), local_peers.end(),
                       [](const std::pair<braft::PeerId, std::string>& a,
                          const std::pair<braft::PeerId, std::string>& b) {
                           if (a.first.addr.port != b.first.addr.port) {
                               return a.first.addr.port < b.first.addr.port;
                           }
                           return a.first < b.first;
                       });
             final_peers.insert(final_peers.end(), local_peers.begin(), local_peers.end());
        }

        if (FLAGS_enable_ec && !final_peers.empty()) {
            // [EC-DBG] print the BlockProducer peer list BEFORE overwrite — if it
            // was left as parse_all_conf's remote-only list (80) or empty, node.cpp
            // distribution may have used the wrong targets.
            const auto& _prev_peers = _node->block_producer()->get_ec_peers();
            LOG(INFO) << "EC peers before set_ec_peers: " << _prev_peers.size()
                      << " (will set " << final_peers.size() << ")";
            _node->block_producer()->set_ec_peers(final_peers);
            LOG(INFO) << "Set " << final_peers.size() << " peers for EC (Remote: " << remote_peers.size() << ", Local: " << local_peers.size() << "). Offset: " << rot_offset;
        }

        _node->block_producer()->start();        
    }

    // ======== Shard Recovery: EC-based state reconstruction ========
    // Called BEFORE the node starts accepting client requests (before
    // RunUntilAskedToQuit). Reconstructs all committed blocks from EC
    // chunks stored on other shards.
    // This function is only invoked when --recover_from_ec=true.
    void recover_shard_from_ec(braft::Node* node) {
        auto* ec_mgr = node->ec_manager();
        if (!ec_mgr) {
            LOG(ERROR) << "[Shard-Recovery] No ECManager available, cannot recover";
            return;
        }

        auto ec_peers = node->block_producer()->get_ec_peers();
        if (ec_peers.empty()) {
            LOG(ERROR) << "[Shard-Recovery] No EC peers configured, cannot recover. "
                       << "Make sure -all_conf includes other shards and -enable_ec=true.";
            return;
        }

        LOG(INFO) << "[Shard-Recovery] ========================================";
        LOG(INFO) << "[Shard-Recovery] Starting EC shard recovery";
        LOG(INFO) << "[Shard-Recovery] Group=" << FLAGS_group
                  << " EC_K=" << ec_mgr->k()
                  << " EC_M=" << ec_mgr->m()
                  << " required_acks=" << ec_mgr->required_acks()
                  << " Peers=" << ec_peers.size();
        LOG(INFO) << "[Shard-Recovery] ========================================";

        // Step 1: Discover the maximum recoverable block height
        int64_t max_h = ec_mgr->discover_max_height(FLAGS_group, ec_peers);
        if (max_h <= 0) {
            LOG(WARNING) << "[Shard-Recovery] No blocks found on remote peers. "
                         << "Skipping recovery (starting fresh).";
            return;
        }

        LOG(INFO) << "[Shard-Recovery] Max recoverable height=" << max_h;

        // Step 2: Reconstruct each block and apply to state machine
        int64_t start_time = butil::gettimeofday_us();
        int recovered = 0;
        int64_t last_good_height = 0;

        for (int64_t h = 1; h <= max_h; h++) {
            std::string block_data = ec_mgr->reconstruct_block(FLAGS_group, h, ec_peers);
            if (block_data.empty()) {
                LOG(WARNING) << "[Shard-Recovery] Failed to reconstruct height=" << h
                             << " -- stopping recovery at height=" << (h - 1);
                break;
            }

            Block block;
            butil::IOBuf buf;
            buf.append(block_data);
            butil::IOBufAsZeroCopyInputStream wrapper(buf);
            if (!block.ParseFromZeroCopyStream(&wrapper)) {
                LOG(WARNING) << "[Shard-Recovery] Failed to parse protobuf Block at height=" << h
                             << " data_size=" << block_data.size();
                break;
            }

            if (block.header().height() != h) {
                LOG(ERROR) << "[Shard-Recovery] Height mismatch at expected=" << h
                           << " got=" << block.header().height() << " -- stopping recovery";
                break;
            }
            // Apply the recovered block.
            // process_block acquires _mutex internally; safe since no concurrency yet.
            if (!process_block(block)) {
                LOG(ERROR) << "[Shard-Recovery] Block verification failed at height=" << h
                           << " -- stopping recovery";
                break;
            }
            recovered++;
            last_good_height = h;

            if (h % 100 == 0) {
                LOG(INFO) << "[Shard-Recovery] Progress: " << h << "/" << max_h
                          << " blocks recovered";
            }
        }

        // Step 3: Set block height so new blocks continue from recovered height+1
        if (last_good_height > 0) {
            _block_height.store(last_good_height);
        }

        int64_t elapsed_ms = (butil::gettimeofday_us() - start_time) / 1000;

        LOG(INFO) << "[Shard-Recovery] ========================================";
        if (recovered < max_h) {
            // Blocks must be applied contiguously from height 1, so a failure at
            // height h means everything above h is unreachable. Report LOUDLY:
            // the state machine now holds only `recovered` blocks of history and
            // its state is NOT the shard's real state.
            LOG(ERROR) << "[Shard-Recovery] PARTIAL RECOVERY: " << recovered
                       << "/" << max_h << " blocks, stopped at height="
                       << last_good_height
                       << " -- shard state is INCOMPLETE, elapsed_ms=" << elapsed_ms;
        } else {
            LOG(INFO) << "[Shard-Recovery] Recovery complete: "
                      << recovered << "/" << max_h << " blocks"
                      << " height=" << last_good_height
                      << " elapsed_ms=" << elapsed_ms;
            // [recovery gate] ONLY a full recovery opens production. Every other
            // exit above leaves it closed on purpose -- "No blocks found on
            // remote peers" (max_h<=0), "No ECManager"/"No EC peers" and the
            // PARTIAL RECOVERY branch all mean this node does NOT know the
            // shard's height. Such a node must never build a block: it would
            // start the height sequence at 0 again and overwrite history.
            _recovery_done.store(true);
        }
        LOG(INFO) << "[Shard-Recovery] ========================================";
    }


    // --- Raft StateMachine Impl ---
    // Called when new log entries are committed
    // Due to batching, multiple blocks may be applied at once(iter)
    // Process each block and update the state accordingly
    void on_apply(braft::Iterator& iter) {
        for (; iter.valid(); iter.next()) {
            const std::string raw_block = iter.data().to_string();
            Block block;
            if (!block.ParseFromArray(raw_block.data(), (int)raw_block.size())) {
                if (iter.done()) {
                    iter.done()->Run();
                }
                continue;
            }
            // [EC commit gate — consensus FIRST, then global EC distribution]
            // Intra-shard Raft majority vote has already committed this block.
            // On the leader, encode into N chunks, distribute globally across
            // all N nodes, and wait for >= 2f+1 ACKs BEFORE releasing proofs,
            // launching 2PC RPCs, or replying to clients.
            bool ec_ok = true;
            if (FLAGS_enable_ec && is_leader()) {
                ec_ok = false;
                braft::ECManager* ec_mgr = (_node ? _node->ec_manager() : nullptr);
                auto ec_peers = (_node && _node->block_producer())
                    ? _node->block_producer()->get_ec_peers()
                    : std::vector<std::pair<braft::PeerId, std::string>>();
                const int64_t term = _leader_term.load(std::memory_order_acquire);
                if (ec_mgr && !ec_peers.empty() && term > 0) {
                    const int64_t ec_seq = ec_mgr->next_attempt_seq();
                    const int req_acks = ec_mgr->required_acks();
                    ec_ok = ec_mgr->encode_and_distribute_sync(
                        raw_block, block.header().height(), ec_peers,
                        FLAGS_group, term, ec_seq, req_acks,
                        FLAGS_ec_distribute_timeout_ms);
                } else {
                    LOG(ERROR) << "[EC] post-consensus gate unavailable height="
                               << block.header().height()
                               << " ec_mgr=" << (ec_mgr != nullptr)
                               << " peers=" << ec_peers.size()
                               << " term=" << term;
                }
            }
            process_block(block, ec_ok);
            // braft closure
            // check Closure* done() in  raft.h for more info
            if (iter.done()) {
                iter.done()->Run();
            }
        }
    }

    void on_snapshot_save(braft::SnapshotWriter* writer, braft::Closure* done) {
        std::string path = writer->get_path() + "/state.bin";
        std::ofstream out(path);
        std::unique_lock<std::mutex> lock(_mutex);
        out << _block_height.load() << std::endl;
        out << _accounts.size() << std::endl;
        for (auto& kv : _accounts) {
            out << kv.first << " " << kv.second.balance << " " << kv.second.nonce << std::endl;
        }
        out.close();
        if (!out) {
            LOG(ERROR) << "Failed to write " << path;
            done->status().set_error(EIO, "Failed to write state.bin");
            done->Run();
            return;
        }
        if (!save_twopc_state(writer->get_path() + "/twopc.bin")) {
            done->status().set_error(EIO, "Failed to write twopc.bin");
            done->Run();
            return;
        }
        done->Run();
    }

    // Durable in-doubt 2PC state: pending prepares/debits, decided coordinator
    // outcomes awaiting finalize, applied outcome tombstones, and signed
    // TwoPCProof certificates. Written atomically via tmp + fsync + rename.
    bool save_twopc_state(const std::string& path) {
        const std::string tmp_path = path + ".tmp";
        std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
        if (!out) {
            LOG(ERROR) << "Failed to open " << tmp_path;
            return false;
        }
        auto wr_str = [&out](const std::string& s) {
            uint32_t len = (uint32_t)s.size();
            out.write((const char*)&len, 4);
            if (len > 0) {
                out.write(s.data(), len);
            }
        };
        out.write("TSH2PC02", 8);
        uint32_t pending = (uint32_t)_pending_2pc_txs.size();
        out.write((const char*)&pending, 4);
        for (auto& kv : _pending_2pc_txs) {
            std::string txbuf;
            kv.second.SerializeToString(&txbuf);
            wr_str(kv.first);
            wr_str(txbuf);
        }
        uint32_t decided = (uint32_t)_decided_2pc.size();
        out.write((const char*)&decided, 4);
        for (auto& kv : _decided_2pc) {
            wr_str(kv.first);
            int8_t st = (int8_t)kv.second;
            out.write((const char*)&st, 1);
        }
        uint32_t outcomes = (uint32_t)_applied_2pc_outcomes.size();
        out.write((const char*)&outcomes, 4);
        for (auto& kv : _applied_2pc_outcomes) {
            wr_str(kv.first);
            int8_t st = kv.second;
            out.write((const char*)&st, 1);
        }
        uint32_t proofs = (uint32_t)_2pc_proofs.size();
        out.write((const char*)&proofs, 4);
        for (auto& kv : _2pc_proofs) {
            std::string pbuf;
            kv.second.SerializeToString(&pbuf);
            wr_str(kv.first);
            wr_str(pbuf);
        }
        out.flush();
        if (!out) {
            LOG(ERROR) << "Failed to flush " << tmp_path;
            out.close();
            std::remove(tmp_path.c_str());
            return false;
        }
        out.close();
        int fd = ::open(tmp_path.c_str(), O_RDONLY);
        if (fd >= 0) {
            ::fsync(fd);
            ::close(fd);
        }
        if (std::rename(tmp_path.c_str(), path.c_str()) != 0) {
            LOG(ERROR) << "Failed to rename " << tmp_path << " -> " << path;
            std::remove(tmp_path.c_str());
            return false;
        }
        return true;
    }

    // Returns 1 on success, 0 if twopc.bin does not exist (legacy/empty snapshot),
    // and -1 if twopc.bin exists but is corrupted.
    int load_twopc_state(const std::string& path) {
        std::ifstream in(path, std::ios::binary);
        if (!in) {
            return 0;
        }
        char magic[8];
        in.read(magic, 8);
        if (!in) {
            LOG(ERROR) << "twopc.bin: truncated header in " << path;
            return -1;
        }
        const std::string magic_str(magic, 8);
        if (magic_str != "TSH2PC01" && magic_str != "TSH2PC02") {
            LOG(ERROR) << "twopc.bin: bad magic in " << path;
            return -1;
        }
        auto rd_u32 = [&in](uint32_t* v) -> bool { return (bool)in.read((char*)v, 4); };
        auto rd_str = [&in, &rd_u32](std::string* s) -> bool {
            uint32_t len = 0;
            if (!rd_u32(&len) || len > (1u << 20)) return false;
            s->assign(len, '\0');
            return len == 0 || (bool)in.read(&(*s)[0], len);
        };
        _pending_2pc_txs.clear();
        _decided_2pc.clear();
        _applied_2pc_outcomes.clear();
        _2pc_proofs.clear();
        uint32_t pending = 0;
        if (!rd_u32(&pending)) return -1;
        for (uint32_t i = 0; i < pending; ++i) {
            std::string id, txbuf;
            if (!rd_str(&id) || !rd_str(&txbuf)) return -1;
            Transaction tx;
            if (!tx.ParseFromString(txbuf)) return -1;
            _pending_2pc_txs[id] = tx;
        }
        uint32_t decided = 0;
        if (!rd_u32(&decided)) return -1;
        for (uint32_t i = 0; i < decided; ++i) {
            std::string id;
            int8_t st = 0;
            if (!rd_str(&id) || !in.read((char*)&st, 1)) return -1;
            _decided_2pc[id] = (int)st;
        }
        if (magic_str == "TSH2PC02") {
            uint32_t outcomes = 0;
            if (!rd_u32(&outcomes)) return -1;
            for (uint32_t i = 0; i < outcomes; ++i) {
                std::string id;
                int8_t st = 0;
                if (!rd_str(&id) || !in.read((char*)&st, 1)) return -1;
                _applied_2pc_outcomes[id] = st;
            }
            uint32_t proofs = 0;
            if (!rd_u32(&proofs)) return -1;
            for (uint32_t i = 0; i < proofs; ++i) {
                std::string id, pbuf;
                if (!rd_str(&id) || !rd_str(&pbuf)) return -1;
                braft::TwoPCProof proof;
                if (!proof.ParseFromString(pbuf)) return -1;
                if (!braft::rpc_auth::verify_twopc_proof(
                        proof, id, proof.record_kind(), FLAGS_group)) {
                    LOG(ERROR) << "twopc.bin: invalid TwoPCProof for tx=" << id;
                    return -1;
                }
                _2pc_proofs[id] = proof;
            }
        }
        return 1;
    }

    int on_snapshot_load(braft::SnapshotReader* reader) {
        std::string path = reader->get_path() + "/state.bin";
        std::ifstream in(path);
        if (!in) return -1;
        std::unique_lock<std::mutex> lock(_mutex);
        int64_t h;
        in >> h;
        _block_height.store(h);
        size_t size;
        in >> size;
        _accounts.clear();
        for (size_t i = 0; i < size; i++) {
            std::string acc;
            int64_t bal;
            uint64_t nonce;
            in >> acc >> bal >> nonce;
            _accounts[acc] = {bal, nonce};
        }
        if (load_twopc_state(reader->get_path() + "/twopc.bin") < 0) {
            LOG(ERROR) << "Snapshot load failed: corrupted twopc.bin";
            return -1;
        }
        return 0;
    }

    void on_leader_start(int64_t term) {
        _leader_term.store(term, std::memory_order_release);

        // [2PC recovery] Every cross-shard tx this shard coordinates is either
        //   * undecided -> the COMMIT was never sent (the decision is written
        //                  to this shard's log BEFORE delivery), so aborting is
        //                  safe; or
        //   * decided   -> re-drive the recorded outcome and never flip it.
        std::vector<FinishLaunch> launches;
        std::vector<std::string> undecided_aborts;
        {
            std::lock_guard<std::mutex> lock(_mutex);
            for (auto& kv : _pending_2pc_txs) {
                const Transaction& tx = kv.second;
                if (tx.receiver_shard() == FLAGS_group) {
                    continue;   // participant-side prepare: the coordinator owns it
                }
                std::string target_conf = FLAGS_peer_conf;
                auto cit = _shard_confs.find(tx.receiver_shard());
                if (cit != _shard_confs.end()) {
                    target_conf = cit->second;
                }
                auto dit = _decided_2pc.find(kv.first);
                if (dit != _decided_2pc.end()) {
                    std::string proof_data;
                    auto pit = _2pc_proofs.find(kv.first);
                    if (pit != _2pc_proofs.end()) {
                        pit->second.SerializeToString(&proof_data);
                    }
                    launches.push_back(FinishLaunch{kv.first, tx.receiver_shard(),
                                                    target_conf, dit->second > 0, proof_data});
                } else {
                    AbortRequest a;
                    a.set_tx_id(kv.first);
                    a.set_finalize(false);
                    std::string data;
                    a.SerializeToString(&data);
                    undecided_aborts.push_back(data);
                }
            }
        }
        for (auto& data : undecided_aborts) {
            _node->block_producer()->add_abort(data);
        }
        for (auto& l : launches) {
            _node->transaction_coordinator()->finish(
                l.tx_id, l.receiver_shard, l.target_conf, l.committed, l.proof_data);
        }
        if (!launches.empty() || !undecided_aborts.empty()) {
            LOG(INFO) << "[2PC-Recovery] term=" << term
                      << " re-drive=" << launches.size()
                      << " abort-undecided=" << undecided_aborts.size();
        }
    }

    void on_leader_stop(const butil::Status& status) {
        _leader_term.store(-1, std::memory_order_release);
        
        // Clean up pending RPCs to prevent client hangs and memory leaks
        std::unordered_map<std::string, std::pair<transaction::SubmitTxResponse*, google::protobuf::Closure*>> tmp;
        {
            std::lock_guard<std::mutex> lock(_mutex);
            tmp.swap(_pending_client_rpcs);
            // clear wait maps to avoid leak over time
            _submit_recv_map.clear();
            _ingress_enqueue_us_map.clear();
            _enqueue_done_map.clear();
            _batch_wait_map.clear();
            _block_build_us_map.clear();
            _consensus1_start_map.clear();
            _consensus2_start_map.clear();
            _prepare_start_map.clear();
            _prepare_recv_map.clear();
            _prepare_apply_map.clear();
            _commit_recv_map.clear();
            _prepare_batch_wait_map.clear();
            _prepare_block_build_us_map.clear();
            _commit_batch_wait_map.clear();
            _commit_block_build_us_map.clear();
        }
        for (auto& pair : tmp) {
            pair.second.first->set_success(false);
            pair.second.first->set_message("Leader stepped down");
            pair.second.second->Run();
        }
        // LOG(INFO) << "Leader stop, cleared pending RPCs";
    }

    void on_shutdown() {
        // LOG(INFO) << "This node is down";
    }

    void on_error(const ::braft::Error& e) {
        // LOG(ERROR) << "Met raft error " << e;
    }

    void on_configuration_committed(const ::braft::Configuration& conf) {
        // LOG(INFO) << "Configuration committed: " << conf;
    }

    // --- Logic ---
    void add_to_mempool(const Transaction& tx) {
        int64_t enqueue_start_us = butil::gettimeofday_us();
        std::string data;
        tx.SerializeToString(&data);
        _node->block_producer()->add_tx(data);
        int64_t enqueue_done_us = butil::gettimeofday_us();
        std::lock_guard<std::mutex> lock(_mutex);
        _ingress_enqueue_us_map[tx.tx_id()] = non_negative_delta(enqueue_done_us, enqueue_start_us);
        _enqueue_done_map[tx.tx_id()] = enqueue_done_us;
        // LOG(INFO) << "Added tx " << tx.tx_id() << " to mempool.";
    }

    void record_submit_receive(const Transaction& tx, int64_t submit_recv_us) {
        if (!tx.has_start_timestamp_us()) {
            return;
        }
        std::lock_guard<std::mutex> lock(_mutex);
        _submit_recv_map[tx.tx_id()] = submit_recv_us;
    }

    // 2PC Request Pools
    void add_prepare_request(const PrepareRequest& req) {
        if (is_leader()) {
            std::lock_guard<std::mutex> lock(_mutex);
            _prepare_recv_map[req.tx_id()] = butil::gettimeofday_us();
        }
        std::string data;
        req.SerializeToString(&data);
        _node->block_producer()->add_prepare(data);
    }
    void add_commit_request(const CommitRequest& req) {
        if (is_leader()) {
            std::lock_guard<std::mutex> lock(_mutex);
            _commit_recv_map[req.tx_id()] = butil::gettimeofday_us();
        }
        std::string data;
        req.SerializeToString(&data);
        _node->block_producer()->add_commit(data);
    }
    void add_abort_request(const AbortRequest& req) {
        std::string data;
        req.SerializeToString(&data);
        _node->block_producer()->add_abort(data);
    }

    AccountState get_account_state(const std::string& acc) {
        std::unique_lock<std::mutex> lock(_mutex);
        return _accounts[acc];
    }

    bool is_leader() const { return _leader_term.load(std::memory_order_acquire) > 0; }

private:
    struct ClientReply {
        transaction::SubmitTxResponse* response;
        google::protobuf::Closure* done;
        bool success;
        std::string message;
    };

    void queue_client_reply_locked(const std::string& tx_id,
                                   bool success,
                                   const std::string& message,
                                   std::vector<ClientReply>* replies) {
        auto it = _pending_client_rpcs.find(tx_id);
        if (it == _pending_client_rpcs.end()) {
            return;
        }
        replies->push_back(ClientReply{it->second.first, it->second.second, success, message});
        _pending_client_rpcs.erase(it);
    }

    static void run_client_replies(std::vector<ClientReply>* replies) {
        for (ClientReply& reply : *replies) {
            if (!reply.done) {
                continue;
            }
            reply.response->set_success(reply.success);
            reply.response->set_message(reply.message);
            reply.done->Run();
        }
        replies->clear();
    }

    struct FinishLaunch {
        std::string tx_id;
        std::string receiver_shard;
        std::string target_conf;
        bool committed;
        std::string proof_data;
    };

    bool build_and_sign_twopc_proof(const std::string& tx_id,
                                    int32_t kind,
                                    int64_t block_height,
                                    const std::string& block_hash,
                                    braft::TwoPCProof* out) {
        out->Clear();
        out->set_shard_id(FLAGS_group);
        out->set_block_height(block_height);
        out->set_block_hash(block_hash);
        out->set_record_kind(kind);
        out->set_tx_id(tx_id);
        if (_node && _node->ec_manager() && FLAGS_enable_ec) {
            int64_t ec_term = 0;
            int64_t ec_seq = 0;
            int ec_acked = 0;
            if (_node->ec_manager()->get_barrier_info(
                    block_height, &ec_term, &ec_seq, &ec_acked)) {
                out->set_ec_term(ec_term);
                out->set_ec_seq(ec_seq);
                out->set_ec_acked(ec_acked);
            }
        }
        return braft::rpc_auth::sign(out);
    }

    bool process_block(const Block& block, bool ec_available = true) {
        std::unique_lock<std::mutex> lock(_mutex);
        struct CoordinatorLaunch {
            std::string tx_id;
            std::string tx_data;
            std::string receiver_shard;
            std::string target_conf;
        };
        std::vector<CoordinatorLaunch> coordinator_launches;
        std::vector<FinishLaunch> finish_launches;
        std::vector<ClientReply> client_replies;
        if (!transaction::auth::verify_block(block)) {
            LOG(ERROR) << "Block verification/ECDSA signature failed shard=" << FLAGS_group
                       << " height=" << block.header().height();
            return false;
        }
        const int64_t applied_height = block.header().height();
        _block_height.store(applied_height);
        _last_block_hash = braft::crypto::sha256_string(
            transaction::auth::canonical(block.header()));
        const std::string applied_block_hash = _last_block_hash;

        // [Block-TPS] Log committed block stats for block-based TPS measurement.
        // Counted BEFORE processing so we capture the exact block composition.
        int _block_txs = block.txs_size();
        int _block_prepares = block.prepares_size();
        int _block_commits = block.commits_size();
        int _block_aborts = block.aborts_size();
        int _block_total = _block_txs + _block_prepares + _block_commits + _block_aborts;
        LOG(INFO) << "BLOCK_COMMITTED shard=" << FLAGS_group
                  << " height=" << block.header().height()
                  << " txs=" << _block_txs
                  << " prepares=" << _block_prepares
                  << " commits=" << _block_commits
                  << " aborts=" << _block_aborts
                  << " total_items=" << _block_total
                  << " ts=" << block.header().timestamp();

        // 1. Process Prepares (Participant)
        for (const auto& req : block.prepares()) {
            if (_applied_2pc_outcomes.count(req.tx_id())) {
                LOG(INFO) << "  [2PC] Late Prepare ignored (already finalized) tx=" << req.tx_id();
                continue;
            }
            _pending_2pc_txs[req.tx_id()] = req.tx();
            if (ec_available) {
                braft::TwoPCProof proof;
                if (build_and_sign_twopc_proof(req.tx_id(),
                                               braft::rpc_auth::TWOPC_PROOF_PREPARE,
                                               applied_height,
                                               applied_block_hash,
                                               &proof)) {
                    _2pc_proofs[req.tx_id()] = proof;
                }
            }
            if (is_leader()) {
                _prepare_apply_map[req.tx_id()] = butil::gettimeofday_us();
            }
        }

        // 2. Process Commits (Participant应用 & Coordinator自我清理)
        for (const auto& req : block.commits()) {
            if (_pending_2pc_txs.count(req.tx_id())) {
                Transaction tx = _pending_2pc_txs[req.tx_id()];

                if (tx.receiver_shard() == FLAGS_group) {
                    _pending_2pc_txs.erase(req.tx_id());
                    _2pc_proofs.erase(req.tx_id());
                    _applied_2pc_outcomes[req.tx_id()] = 1;
                    // [Participant] 作为真实的接收方，为目标账户充值
                    int64_t apply_start_us = butil::gettimeofday_us();
                    _accounts[tx.receiver()].balance += tx.amount();
                    
                    // [关键修复: 只在Leader上测算打印避免时延阶梯分层现象]
                    if (is_leader() && tx.has_start_timestamp_us()) {
                        std::string tid = req.tx_id();
                        int64_t tx_start = tx.start_timestamp_us();
                        int64_t prep_recv = _prepare_recv_map.count(tid) ? _prepare_recv_map[tid] : tx_start;
                        int64_t prep_start = map_get_or(_prepare_start_map, tid, prep_recv);
                        int64_t prep_apply = map_get_or(_prepare_apply_map, tid, prep_start);
                        int64_t com_recv = map_get_or(_commit_recv_map, tid, prep_apply);
                        int64_t com_start = map_get_or(_consensus2_start_map, tid, com_recv);
                        int64_t commit_block_build = map_get_or(_commit_block_build_us_map, tid, 0);

                        int64_t phase1_coord_rpc = non_negative_delta(prep_recv, tx_start);
                        int64_t phase2_prep_mem = map_get_or(_prepare_batch_wait_map, tid,
                                                              non_negative_delta(prep_start, prep_recv));
                        int64_t phase3_prep_cons = map_get_or(_prepare_block_build_us_map, tid, 0) +
                                                    non_negative_delta(prep_apply, prep_start);
                        int64_t phase4_commit_rpc = non_negative_delta(com_recv, prep_apply);
                        int64_t phase5_com_mem = map_get_or(_commit_batch_wait_map, tid,
                                                            non_negative_delta(com_start, com_recv));
                        int64_t phase6_com_cons_no_app = commit_block_build +
                                                         non_negative_delta(apply_start_us, com_start);
                        int64_t now = butil::gettimeofday_us();
                        int64_t app_apply_us = non_negative_delta(now, apply_start_us);
                        int64_t latency_us = non_negative_delta(now, tx_start);
                        int64_t phase6_com_cons = phase6_com_cons_no_app + app_apply_us;
                        int64_t phase_sum = phase1_coord_rpc + phase2_prep_mem + phase3_prep_cons +
                                            phase4_commit_rpc + phase5_com_mem + phase6_com_cons;

                        LOG(INFO) << "E2E-Latency cross-commit tx=" << req.tx_id() << " shard=" << FLAGS_group 
                                  << " Latency=" << latency_us << "us"
                                  << " Coord_RPC=" << phase1_coord_rpc << "us"
                                  << " Prep_Mem=" << phase2_prep_mem << "us"
                                  << " Prep_Cons=" << phase3_prep_cons << "us"
                                  << " Commit_RPC=" << phase4_commit_rpc << "us"
                                  << " Com_Mem=" << phase5_com_mem << "us"
                                  << " Com_Cons=" << phase6_com_cons << "us"
                                  << " PhaseSum=" << phase_sum << "us"
                                  << " Client_RPC=0us"
                                  << " Ingress_Queue=0us"
                                  << " Batch_Wait=" << (phase2_prep_mem + phase5_com_mem) << "us"
                                  << " Block_Build=" << (map_get_or(_prepare_block_build_us_map, tid, 0) + commit_block_build) << "us"
                                  << " Consensus_Commit=" << (non_negative_delta(prep_apply, prep_start) + non_negative_delta(apply_start_us, com_start)) << "us"
                                  << " App_Apply=" << app_apply_us << "us"
                                  << " Protocol_Internal=0us"
                                  << " Kronos_PRBC=0us"
                                  << " Kronos_ACS=0us"
                                  << " Kronos_VACS=0us";

                        _prepare_recv_map.erase(tid);
                        _prepare_start_map.erase(tid);
                        _prepare_apply_map.erase(tid);
                        _commit_recv_map.erase(tid);
                        _consensus2_start_map.erase(tid);
                        _prepare_batch_wait_map.erase(tid);
                        _prepare_block_build_us_map.erase(tid);
                        _commit_batch_wait_map.erase(tid);
                        _commit_block_build_us_map.erase(tid);
                    }
                    LOG(INFO) << "  [2PC] Commit " << req.tx_id()
                              << ". Credited " << tx.amount() << " to " << tx.receiver()
                              << ". New Balance: " << _accounts[tx.receiver()].balance;
                } else if (!req.finalize()) {
                    // [Coordinator] DECISION=COMMIT, now durable in this shard's
                    // log. Keep the pending entry so the outcome survives a
                    // leader change, and start delivery to the participant.
                    // The client is NOT replied here.
                    if (_decided_2pc.find(req.tx_id()) == _decided_2pc.end()) {
                        _decided_2pc[req.tx_id()] = 1;
                        std::string proof_data;
                        if (ec_available) {
                            braft::TwoPCProof proof;
                            if (build_and_sign_twopc_proof(req.tx_id(),
                                                           braft::rpc_auth::TWOPC_PROOF_DECISION_COMMIT,
                                                           applied_height,
                                                           applied_block_hash,
                                                           &proof)) {
                                _2pc_proofs[req.tx_id()] = proof;
                                proof.SerializeToString(&proof_data);
                            }
                            if (is_leader()) {
                                std::string target_conf = FLAGS_peer_conf;
                                auto cit = _shard_confs.find(tx.receiver_shard());
                                if (cit != _shard_confs.end()) {
                                    target_conf = cit->second;
                                }
                                finish_launches.push_back(
                                    FinishLaunch{req.tx_id(), tx.receiver_shard(), target_conf, true, proof_data});
                            }
                        }
                    } else {
                        LOG(INFO) << "  [2PC] duplicate COMMIT decision ignored tx=" << req.tx_id();
                    }
                } else {
                    // [Coordinator] FINALIZE: the participant durably applied
                    // the commit. Reply the client and clear the state.
                    _pending_2pc_txs.erase(req.tx_id());
                    _decided_2pc.erase(req.tx_id());
                    _2pc_proofs.erase(req.tx_id());
                    _applied_2pc_outcomes[req.tx_id()] = 1;
                    queue_client_reply_locked(req.tx_id(), true, "Cross-shard tx committed successfully", &client_replies);
                }
            } else {
                if (!req.finalize()) {
                    LOG(WARNING) << "  [2PC] Commit failed: Tx " << req.tx_id() << " not found in pending.";
                }
            }
        }

        // 3. Process Aborts (Participant丢弃 & Coordinator退款)
        for (const auto& req : block.aborts()) {
            if (_pending_2pc_txs.count(req.tx_id())) {
                Transaction tx = _pending_2pc_txs[req.tx_id()];

                if (tx.receiver_shard() == FLAGS_group) {
                    // [Participant] 本地回滚丢弃，不操作资金，记录终态 tombstone
                    _pending_2pc_txs.erase(req.tx_id());
                    _2pc_proofs.erase(req.tx_id());
                    _applied_2pc_outcomes[req.tx_id()] = -1;
                    LOG(INFO) << "  [2PC] Participant Abort " << req.tx_id();
                } else if (!req.finalize()) {
                    // [Coordinator] DECISION=ABORT (durable). Refund exactly
                    // once, then deliver the abort to the participant.
                    if (_decided_2pc.find(req.tx_id()) == _decided_2pc.end()) {
                        _decided_2pc[req.tx_id()] = -1;
                        _accounts[tx.sender()].balance += tx.amount();
                        std::string proof_data;
                        if (ec_available) {
                            braft::TwoPCProof proof;
                            if (build_and_sign_twopc_proof(req.tx_id(),
                                                           braft::rpc_auth::TWOPC_PROOF_DECISION_ABORT,
                                                           applied_height,
                                                           applied_block_hash,
                                                           &proof)) {
                                _2pc_proofs[req.tx_id()] = proof;
                                proof.SerializeToString(&proof_data);
                            }
                            if (is_leader()) {
                                std::string target_conf = FLAGS_peer_conf;
                                auto cit = _shard_confs.find(tx.receiver_shard());
                                if (cit != _shard_confs.end()) {
                                    target_conf = cit->second;
                                }
                                finish_launches.push_back(
                                    FinishLaunch{req.tx_id(), tx.receiver_shard(), target_conf, false, proof_data});
                            }
                        }
                        LOG(INFO) << "  [2PC] Coordinator abort-refund tx=" << req.tx_id() << " to " << tx.sender();
                    } else {
                        LOG(INFO) << "  [2PC] duplicate ABORT decision ignored tx=" << req.tx_id();
                    }
                } else {
                    // [Coordinator] FINALIZE: participant acked the abort.
                    _pending_2pc_txs.erase(req.tx_id());
                    _decided_2pc.erase(req.tx_id());
                    _2pc_proofs.erase(req.tx_id());
                    _applied_2pc_outcomes[req.tx_id()] = -1;
                    queue_client_reply_locked(req.tx_id(), false, "Cross-shard tx aborted", &client_replies);
                }
            } else if (req.participant_tombstone() && !_applied_2pc_outcomes.count(req.tx_id())) {
                _applied_2pc_outcomes[req.tx_id()] = -1;
                LOG(INFO) << "  [2PC] Participant Abort tombstone recorded tx=" << req.tx_id();
            }
        }

        // 4. Process Transactions (Coordinator处理原交易)
        for (const auto& tx : block.txs()) {
            // [Block-TPS saturation] skip no-op padding txs: no account update,
            // no E2E-Latency line, no coordinator launch, no client reply.
            if (tx.tx_id() == "__PAD__") {
                continue;
            }
            if (_accounts[tx.sender()].balance < tx.amount()){
                LOG(WARNING) << "  [Tx] Insufficient balance for tx " << tx.tx_id() 
                            << " from " << tx.sender() 
                            << ". Required: " << tx.amount() 
                            << ", Available: " << _accounts[tx.sender()].balance;
                queue_client_reply_locked(tx.tx_id(), false, "Insufficient balance", &client_replies);
                continue;
            } // 余额不足

            // 无论Intra还是Cross，先统一扣款
            _accounts[tx.sender()].balance -= tx.amount();

            if (tx.receiver_shard() == FLAGS_group) {
                // 本片内部处理 (Intra)
                int64_t apply_start_us = butil::gettimeofday_us();
                _accounts[tx.receiver()].balance += tx.amount();
                
                // [关键修复: 只在Leader测算]
                if (is_leader() && tx.has_start_timestamp_us()) {
                    int64_t now = butil::gettimeofday_us();
                    const std::string tid = tx.tx_id();
                    int64_t tx_start = tx.start_timestamp_us();
                    int64_t submit_recv = map_get_or(_submit_recv_map, tid, tx_start);
                    int64_t client_rpc_us = non_negative_delta(submit_recv, tx_start);
                    int64_t ingress_enqueue_us = map_get_or(_ingress_enqueue_us_map, tid, 0);
                    int64_t batch_wait_us = map_get_or(_batch_wait_map, tid, 0);
                    int64_t block_build_us = map_get_or(_block_build_us_map, tid, 0);
                    int64_t cons_start = map_get_or(_consensus1_start_map, tid, submit_recv);
                    int64_t consensus_commit_us = non_negative_delta(apply_start_us, cons_start);
                    int64_t app_apply_us = non_negative_delta(now, apply_start_us);
                    int64_t latency_us = non_negative_delta(now, tx_start);
                    int64_t mempool_us = client_rpc_us + ingress_enqueue_us + batch_wait_us;
                    int64_t cons1_us = block_build_us + consensus_commit_us + app_apply_us;
                    int64_t phase_sum = mempool_us + cons1_us;
                    
                    LOG(INFO) << "E2E-Latency intra tx=" << tx.tx_id()
                              << " shard=" << FLAGS_group
                              << " Latency=" << latency_us << "us"
                              << " Mempool_Wait=" << mempool_us << "us"
                              << " Consensus1=" << cons1_us << "us"
                              << " PhaseSum=" << phase_sum << "us"
                              << " Client_RPC=" << client_rpc_us << "us"
                              << " Ingress_Queue=" << ingress_enqueue_us << "us"
                              << " Batch_Wait=" << batch_wait_us << "us"
                              << " Block_Build=" << block_build_us << "us"
                              << " Consensus_Commit=" << consensus_commit_us << "us"
                              << " App_Apply=" << app_apply_us << "us"
                              << " Protocol_Internal=0us"
                              << " Kronos_PRBC=0us"
                              << " Kronos_ACS=0us"
                              << " Kronos_VACS=0us";

                    _submit_recv_map.erase(tid);
                    _ingress_enqueue_us_map.erase(tid);
                    _enqueue_done_map.erase(tid);
                    _batch_wait_map.erase(tid);
                    _block_build_us_map.erase(tid);
                    _consensus1_start_map.erase(tid);
                }
                if (is_leader()) {
                    queue_client_reply_locked(
                        tx.tx_id(),
                        ec_available,
                        ec_available ? "Intra tx processed successfully"
                                     : "EC availability gate failed",
                        &client_replies);
                }
            } else {
                // [关键修复] Coordinator 开启2PC前必须把自己存入Pending！否则会导致上面的 not found
                _pending_2pc_txs[tx.tx_id()] = tx;

                // 由 Leader 肩负并唤起异步拉取2PC共识的任务
                if (is_leader() && ec_available) {
                    std::string tx_data;
                    tx.SerializeToString(&tx_data);
                    std::string target_conf = FLAGS_peer_conf;
                    if (_shard_confs.count(tx.receiver_shard())) {
                        target_conf = _shard_confs[tx.receiver_shard()];
                    }
                    CoordinatorLaunch launch;
                    launch.tx_id = tx.tx_id();
                    launch.tx_data = tx_data;
                    launch.receiver_shard = tx.receiver_shard();
                    launch.target_conf = target_conf;
                    coordinator_launches.push_back(launch);
                }
            }
        }

        lock.unlock();
        run_client_replies(&client_replies);
        for (const auto& launch : coordinator_launches) {
            _node->transaction_coordinator()->start(
                launch.tx_id,
                launch.tx_data,
                launch.receiver_shard,
                launch.target_conf);
        }
        for (const auto& l : finish_launches) {
            _node->transaction_coordinator()->finish(
                l.tx_id, l.receiver_shard, l.target_conf, l.committed, l.proof_data);
        }
        return true;
    }
    void on_prepare(const braft::PrepareRequest& request, braft::PrepareResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        if (!is_leader()) {
            response->set_vote(false);
            response->set_message("Not leader");
            return;
        }
        transaction::PrepareRequest app_req;
        app_req.set_tx_id(request.tx_id());
        app_req.set_coordinator_shard(request.coordinator_shard());
        transaction::Transaction tx;
        if (tx.ParseFromString(request.tx_data())) {
            if (!transaction::auth::verify(tx)) {
                response->set_vote(false);
                response->set_message("Transaction ECDSA verification failed");
                return;
            }
            {
                std::unique_lock<std::mutex> lock(_mutex);
                if (_accounts.find(tx.receiver()) == _accounts.end()) {
                    // might trigger abort if receiver account does not exist
                    response->set_vote(false);
                    response->set_message("Receiver account not found");
                    return;
                }
            }
            *app_req.mutable_tx() = tx;
            add_prepare_request(app_req);
            // A vote may only be sent once the prepare record is DURABLE in
            // this shard's Raft log. Waiting here makes a lost prepare
            // impossible: the coordinator cannot commit on a vote that was
            // never applied.
            bool applied = wait_2pc_predicate(
                [this, &request]() {
                    return _pending_2pc_txs.count(request.tx_id()) > 0 ||
                           _applied_2pc_outcomes.count(request.tx_id()) > 0;
                },
                FLAGS_two_pc_apply_wait_ms);
            bool already_finalized = false;
            bool proof_ok = false;
            braft::TwoPCProof proof_copy;
            if (applied) {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_applied_2pc_outcomes.count(request.tx_id()) > 0) {
                    already_finalized = true;
                } else {
                    const int required_ec_acks = (_node && _node->ec_manager())
                        ? _node->ec_manager()->required_acks()
                        : FLAGS_EC_K;
                    auto pit = _2pc_proofs.find(request.tx_id());
                    if (pit != _2pc_proofs.end() &&
                        braft::rpc_auth::verify_twopc_proof(
                            pit->second, request.tx_id(),
                            braft::rpc_auth::TWOPC_PROOF_PREPARE, FLAGS_group) &&
                        (!FLAGS_enable_ec || (pit->second.has_ec_acked() &&
                         pit->second.ec_acked() >= required_ec_acks))) {
                        proof_copy = pit->second;
                        proof_ok = true;
                    }
                }
            }
            if (already_finalized) {
                response->set_vote(false);
                response->set_message("Transaction already finalized");
            } else if (applied && (!braft::FLAGS_require_twopc_proof || proof_ok)) {
                if (proof_ok) {
                    *response->mutable_prepare_proof() = proof_copy;
                }
                response->set_vote(true);
            } else if (applied) {
                response->set_vote(false);
                response->set_message("Prepare proof gate not satisfied");
            } else {
                response->set_vote(false);
                response->set_message("Prepare not committed before timeout");
            }
        } else {
            response->set_vote(false);
            response->set_message("Failed to parse transaction data");
        }
    }

    void on_commit(const braft::CommitRequest& request, braft::CommitResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        if (!is_leader()) {
            response->set_success(false);
            return;
        }
        if (braft::FLAGS_require_twopc_proof) {
            if (!request.has_decision_proof() ||
                !braft::rpc_auth::verify_twopc_proof(
                    request.decision_proof(),
                    request.tx_id(),
                    braft::rpc_auth::TWOPC_PROOF_DECISION_COMMIT)) {
                response->set_success(false);
                response->set_message("Missing or invalid COMMIT TwoPCProof");
                LOG(WARNING) << "2PC commit rejected: invalid decision proof tx=" << request.tx_id();
                return;
            }
        }
        transaction::CommitRequest app_req;
        app_req.set_tx_id(request.tx_id());
        add_commit_request(app_req);
        // Ack ONLY once the tombstone confirms COMMIT was durably applied
        // (never treat "absent from _pending_2pc_txs" as committed).
        bool applied = wait_2pc_predicate(
            [this, &request]() {
                auto it = _applied_2pc_outcomes.find(request.tx_id());
                return it != _applied_2pc_outcomes.end() && it->second == 1;
            },
            FLAGS_two_pc_apply_wait_ms);
        response->set_success(applied);
        if (!applied) {
            LOG(WARNING) << "2PC commit not applied before timeout tx=" << request.tx_id();
        }
    }

    void on_abort(const braft::AbortRequest& request, braft::AbortResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        if (!is_leader()) {
            response->set_success(false);
            return;
        }
        if (braft::FLAGS_require_twopc_proof) {
            if (!request.has_decision_proof() ||
                !braft::rpc_auth::verify_twopc_proof(
                    request.decision_proof(),
                    request.tx_id(),
                    braft::rpc_auth::TWOPC_PROOF_DECISION_ABORT)) {
                response->set_success(false);
                response->set_message("Missing or invalid ABORT TwoPCProof");
                LOG(WARNING) << "2PC abort rejected: invalid decision proof tx=" << request.tx_id();
                return;
            }
        }
        transaction::AbortRequest app_req;
        app_req.set_tx_id(request.tx_id());
        app_req.set_participant_tombstone(true);
        add_abort_request(app_req);
        bool applied = wait_2pc_predicate(
            [this, &request]() {
                auto it = _applied_2pc_outcomes.find(request.tx_id());
                return it != _applied_2pc_outcomes.end() && it->second == -1;
            },
            FLAGS_two_pc_apply_wait_ms);
        response->set_success(applied);
        if (!applied) {
            LOG(WARNING) << "2PC abort not applied before timeout tx=" << request.tx_id();
        }
    }

    friend class BlockchainServiceImpl;
    private:
    braft::Node* _node;
    std::atomic<int64_t> _leader_term;
    std::atomic<int64_t> _block_height;
    // [recovery gate] True only once the node's block height is KNOWN. While it
    // is false the block factory refuses to build a block, so the producer can
    // never consume a height that was not established. Set in init() from
    // -recover_from_ec, and opened ONLY on a full recovery in
    // recover_shard_from_ec().
    std::atomic<bool> _recovery_done;
    
    std::mutex _mutex;
    std::string _last_block_hash;
    std::unordered_map<std::string, AccountState> _accounts;
    std::unordered_map<std::string, Transaction> _pending_2pc_txs;
    // tx_id -> 1 (COMMIT decision) / -1 (ABORT decision). Present only between
    // the DECISION record applying and the FINALIZE record applying.
    std::unordered_map<std::string, int> _decided_2pc;
    // tx_id -> 1 (COMMIT applied) / -1 (ABORT applied). Durable tombstone so
    // absent-from-pending is never confused with already-applied, and delayed
    // Prepares cannot wedge _pending_2pc_txs after an Abort.
    std::unordered_map<std::string, int8_t> _applied_2pc_outcomes;
    // Signed TwoPCProof certificates keyed by tx_id (PREPARE on participant,
    // DECISION_COMMIT/DECISION_ABORT on coordinator).
    std::unordered_map<std::string, braft::TwoPCProof> _2pc_proofs;
    // Yield the brpc bthread while waiting for an FSM apply (never block an OS
    // worker thread on std::condition_variable::wait_for, which starves Raft).
    template <typename Pred>
    bool wait_2pc_predicate(Pred pred, int64_t timeout_ms) {
        const int64_t deadline_us = butil::gettimeofday_us() + timeout_ms * 1000LL;
        while (true) {
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (pred()) {
                    return true;
                }
            }
            if (butil::gettimeofday_us() >= deadline_us) {
                return false;
            }
            bthread_usleep(1000);
        }
    }
    std::unordered_map<std::string, std::string> _shard_confs;
    
    // Timing maps for closed, fine-grained E2E measurement.
    std::unordered_map<std::string, int64_t> _submit_recv_map;
    std::unordered_map<std::string, int64_t> _ingress_enqueue_us_map;
    std::unordered_map<std::string, int64_t> _enqueue_done_map;
    std::unordered_map<std::string, int64_t> _batch_wait_map;
    std::unordered_map<std::string, int64_t> _block_build_us_map;
    std::unordered_map<std::string, int64_t> _consensus1_start_map;
    std::unordered_map<std::string, int64_t> _consensus2_start_map;
    std::unordered_map<std::string, int64_t> _prepare_start_map;
    std::unordered_map<std::string, int64_t> _prepare_recv_map;
    std::unordered_map<std::string, int64_t> _prepare_apply_map;
    std::unordered_map<std::string, int64_t> _commit_recv_map;
    std::unordered_map<std::string, int64_t> _prepare_batch_wait_map;
    std::unordered_map<std::string, int64_t> _prepare_block_build_us_map;
    std::unordered_map<std::string, int64_t> _commit_batch_wait_map;
    std::unordered_map<std::string, int64_t> _commit_block_build_us_map;

    

    std::unordered_map<std::string, std::pair<transaction::SubmitTxResponse*, google::protobuf::Closure*>> _pending_client_rpcs;

    bool register_client_rpc(const std::string& tx_id, transaction::SubmitTxResponse* response, google::protobuf::Closure* done) {
        std::lock_guard<std::mutex> lock(_mutex);
        auto res = _pending_client_rpcs.emplace(tx_id, std::make_pair(response, done));
        return res.second;
    }

};


// --- RPC Service Impl ---

class BlockchainServiceImpl : public BlockchainService {
public:
    explicit BlockchainServiceImpl(BlockchainStateMachine* fsm) : _fsm(fsm) {}



    void SubmitTx(google::protobuf::RpcController* controller,
                const SubmitTxRequest* request,
                SubmitTxResponse* response,
                google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request) ||
            !transaction::auth::verify(request->tx())) {
            cntl->SetFailed(EPERM, "SubmitTx ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });

        int64_t submit_recv_us = butil::gettimeofday_us();
        // LOG(INFO) << "SubmitTx called for " << request->tx().tx_id();
        if (!_fsm->is_leader()) {
            response->set_success(false);
            response->set_message("Not leader");
            g_server_latency << 1;
            if (done) done->Run();
            return;
        }

        // Preserve client-stamped start_timestamp_us (and keep signed Transaction immutable when auth is enabled).
        Transaction tx = request->tx();
        if (!tx.has_start_timestamp_us() && !braft::FLAGS_enable_crypto_auth) {
            tx.set_start_timestamp_us(submit_recv_us);
        }
        if (!_fsm->register_client_rpc(tx.tx_id(), response, done)) {
            response->set_success(false);
            response->set_message("Duplicate tx_id");
            g_server_latency << 1;
            if (done) done->Run();
            return;
        }
        _fsm->record_submit_receive(tx, submit_recv_us);
        
        // keep original behavior: add to mempool and count qps
        _fsm->add_to_mempool(tx);
        g_server_latency << 1;
    }



    void Prepare(google::protobuf::RpcController* controller,
                 const PrepareRequest* request,
                 PrepareResponse* response,
                 google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request) ||
            !transaction::auth::verify(request->tx())) {
            cntl->SetFailed(EPERM, "Prepare ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        response->set_vote(false);
        response->set_message("Legacy BlockchainService::Prepare disabled; use RaftService.prepare");
    }

    void Commit(google::protobuf::RpcController* controller,
                const CommitRequest* request,
                CommitResponse* response,
                google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "Commit ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        response->set_success(false);
        cntl->SetFailed(ENOSYS, "Legacy BlockchainService::Commit disabled; use RaftService.commit");
    }

    void Abort(google::protobuf::RpcController* controller,
               const AbortRequest* request,
               AbortResponse* response,
               google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "Abort ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        response->set_success(false);
        cntl->SetFailed(ENOSYS, "Legacy BlockchainService::Abort disabled; use RaftService.abort");
    }
    
    void QueryAccount(google::protobuf::RpcController* controller,
                      const AccountQueryRequest* request,
                      AccountQueryResponse* response,
                      google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "QueryAccount ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        auto state = _fsm->get_account_state(request->account());
        // LOG(INFO) << "QueryAccount " << request->account() << " returning balance " << state.balance;
        response->set_balance(state.balance);
        response->set_nonce(state.nonce);
    }

    void StoreChunk(google::protobuf::RpcController* controller,
                    const StoreChunkRequest* request,
                    StoreChunkResponse* response,
                    google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "StoreChunk ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        // This legacy BlockchainService path carries no generation tag. An
        // untagged (0,0) store may fill an empty slot but can never overwrite a
        // tagged generation written by the RaftService EC barrier.
        braft::ECManager* ec = _fsm->_node->ec_manager();
        const bool accepted = (ec != NULL) &&
            ec->store_chunk(request->source_shard(), request->block_height(),
                            request->chunk_index(), /*term=*/0, /*ec_seq=*/0,
                            request->chunk_data());
        response->set_success(accepted);
        if (!accepted) {
            response->set_message("chunk rejected (untagged store)");
        }
    }

    void GetChunk(google::protobuf::RpcController* controller,
                  const GetChunkRequest* request,
                  GetChunkResponse* response,
                  google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "GetChunk ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        int64_t term = 0;
        int64_t ec_seq = 0;
        braft::ECManager* ec = _fsm->_node->ec_manager();
        std::string data = ec ? ec->get_chunk(request->source_shard(),
                                              request->block_height(),
                                              request->chunk_index(),
                                              &term, &ec_seq) : "";
        // The BlockchainService message has no generation fields; the tag is
        // only consumed by ECManager's own recovery path (RaftService).
        (void)term;
        (void)ec_seq;
        if (!data.empty()) {
            response->set_success(true);
            response->set_chunk_data(data);
        } else {
            response->set_success(false);
            response->set_message("Chunk not found");
        }
    }

private:
    BlockchainStateMachine* _fsm;
};

} // namespace transaction

DECLARE_double(gearbox_quorum_ratio);

static int count_all_conf_peers(const std::string& all_conf) {
    int total = 0;
    size_t start = 0;
    while (start <= all_conf.size()) {
        size_t semi = all_conf.find(';', start);
        std::string token = (semi == std::string::npos)
            ? all_conf.substr(start)
            : all_conf.substr(start, semi - start);
        size_t colon = token.find(':');
        if (colon != std::string::npos) {
            braft::Configuration conf;
            if (conf.parse_from(token.substr(colon + 1)) == 0) {
                std::vector<braft::PeerId> peers;
                conf.list_peers(&peers);
                total += (int)peers.size();
            }
        }
        if (semi == std::string::npos) {
            break;
        }
        start = semi + 1;
    }
    return total;
}

int main(int argc, char* argv[]) {
    (void)FLAGS_gearbox_quorum_ratio;
    // Parse gflags
    google::ParseCommandLineFlags(&argc, &argv, true);
    // FLAGS_minloglevel = 0;
    // FLAGS_v = 4;
    // brpc
    butil::AtExitManager exit_manager;
    // Explicitly expose bvar
    g_server_latency.expose("custom_latency");
    // rpc server
    brpc::Server server;
    // state machine
    transaction::BlockchainStateMachine fsm;
    // rpc service
    transaction::BlockchainServiceImpl service(&fsm);

    if (server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        // LOG(ERROR) << "Fail to add service";
        return -1;
    }

        std::string ip_str = FLAGS_ip;
    butil::EndPoint point;
    int ret = -1;
    if (!ip_str.empty() && ip_str.front() == '[') {
         // IPv6 with brackets
         std::string buf = ip_str + ":" + std::to_string(FLAGS_port);
         ret = butil::str2endpoint(buf.c_str(), &point);
    } else {
         ret = butil::str2endpoint(ip_str.c_str(), FLAGS_port, &point);
    }
    
    if (ret != 0) {
        // LOG(ERROR) << "Bad IP: " << FLAGS_ip;
        return -1;
    }
        if (braft::add_service(&server, point) != 0) {
        // LOG(ERROR) << "Fail to add raft service";
        return -1;
    }

    brpc::ServerOptions options;
    options.max_concurrency = 0;
    if (server.Start(point, &options) != 0) {
        // LOG(ERROR) << "Fail to start Server";
        return -1;
    }

    braft::Node node(FLAGS_group, braft::PeerId(point));
    braft::NodeOptions node_options;
    if (node_options.initial_conf.parse_from(FLAGS_conf) != 0) {
        // LOG(ERROR) << "Fail to parse configuration `" << FLAGS_conf << "'";
        return -1;
    }
    node_options.election_timeout_ms = FLAGS_election_timeout_ms;
    node_options.fsm = &fsm;
    node_options.node_owns_fsm = false;
    std::string prefix = "local://" + FLAGS_data_path;
    node_options.log_uri = prefix + "/log";
    node_options.raft_meta_uri = prefix + "/raft_meta";
    node_options.snapshot_uri = prefix + "/snapshot";
    node_options.disable_cli = FLAGS_disable_cli;
    node_options.snapshot_interval_s = FLAGS_snapshot_interval;
    node_options.block_interval = FLAGS_block_interval;
    node_options.max_items_per_block = FLAGS_max_items_per_block;
    node_options.enable_ec = FLAGS_enable_ec;
    node_options.all_conf = FLAGS_all_conf;
    if (FLAGS_enable_ec) {
        const int total_nodes = count_all_conf_peers(FLAGS_all_conf);
        if (total_nodes > 0) {
            const int f = (FLAGS_ec_f >= 0) ? FLAGS_ec_f : (total_nodes - 1) / 4;
            const int ec_k = f + 1;
            const int ec_m = total_nodes - ec_k;
            const int ec_req_acks = 2 * f + 1;
            if (f < 0 || ec_k < 1 || ec_m < 0 || ec_req_acks < 1 ||
                ec_req_acks > total_nodes || total_nodes > 65535) {
                LOG(ERROR) << "Invalid EC:(f+1, N) configuration: N=" << total_nodes
                           << " f=" << f << " k=" << ec_k << " m=" << ec_m
                           << " required_acks=" << ec_req_acks;
                return -1;
            }
            node_options.ec_k = ec_k;
            node_options.ec_m = ec_m;
            node_options.ec_required_acks = ec_req_acks;
            LOG(INFO) << "[EC] Configured EC:(f+1, N)=(" << ec_k << ", " << total_nodes
                      << ") f=" << f << " M=" << ec_m
                      << " required_acks=" << ec_req_acks
                      << " (mode=" << (FLAGS_ec_f >= 0 ? "fixed_f" : "auto_N_4f_1") << ")";
        } else {
            node_options.ec_k = FLAGS_EC_K;
            node_options.ec_m = FLAGS_EC_M;
            node_options.ec_required_acks = FLAGS_EC_K;
            LOG(WARNING) << "[EC] -all_conf empty; falling back to legacy EC_K="
                         << FLAGS_EC_K << " EC_M=" << FLAGS_EC_M;
        }
    } else {
        node_options.ec_k = FLAGS_EC_K;
        node_options.ec_m = FLAGS_EC_M;
    }

    if (node.init(node_options) != 0) {
        // LOG(ERROR) << "Fail to init raft node";
        return -1;
    }

    fsm.init(&node);

    // ======== Shard Recovery: EC-based state reconstruction (NEW -- gated) ========
    // This is the ONLY new code path in main(). It runs before RunUntilAskedToQuit
    // so recovery completes before the server accepts client traffic.
    // When --recover_from_ec=false (the default), this is a no-op.
    if (FLAGS_recover_from_ec) {
        LOG(INFO) << "[Shard-Recovery] --recover_from_ec=true, triggering EC recovery...";
        fsm.recover_shard_from_ec(&node);
    }

    // [deferred start] The node joins raft only HERE. node.init() above leaves
    // it in STATE_UNINITIALIZED, which is_active_state() reports as false
    // (raft.h), and it is not in NodeManager -- so for the whole recovery above
    // it rejected every inbound raft RPC and could not be elected. Without this
    // ordering, a node elected leader before its _block_height was known would
    // build blocks starting at height 1 and rewrite the shard's height space
    // (and the EC chunk keys, which ARE the height).
    if (node.start() != 0) {
        LOG(ERROR) << "Fail to start raft node";
        return -1;
    }

    // LOG(INFO) << "Blockchain Shard " << FLAGS_group << " started.";
    server.RunUntilAskedToQuit();
    node.shutdown(NULL);
    node.join();
    return 0;
}
