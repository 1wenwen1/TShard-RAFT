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
#include "ref_committee.h"
#include <openssl/sha.h>
#include <iomanip>
#include <deque>
#include <set>
#include <unordered_map>
#include <map>
#include <mutex>
#include <cstdint>
#include <chrono>
#include <fstream>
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
DEFINE_int32(EC_K, 2, "Erasure Coding K parameter");
DEFINE_int32(EC_M, 1, "Erasure Coding M parameter");
DEFINE_bool(enable_ec, false, "Enable Erasure Coding distribution");

// --- AHL reference committee (R) ---
// R is a dedicated braft group, "RefC", whose raft log orders the 2PC
// coordination logic itself (AHL, SIGMOD'19 Sec. 6.2). It gets its own group of
// nodes; data shards (Shard1..ShardN) are unchanged in count.
DEFINE_string(ref_conf, "",
              "Raft configuration of the reference committee group; empty disables AHL");
DEFINE_string(ref_group, "RefC", "Id of the reference committee group");
DEFINE_bool(is_ref_committee, false,
            "Run as a member of the reference committee (hosts group RefC, no data)");
DEFINE_bool(ref_debug, false, "Emit [Ref-DBG] per-transaction timing lines on R");
// R holds a decided transaction back from the source shard until the
// tx-committee reports it APPLIED the commit (SubmitRefCommitted). This bounds
// that wait: on expiry R lands the decision anyway, so a lost commit-ack
// degrades the ordering guarantee but never leaves the client hanging forever.
// Must comfortably exceed a WAN round trip (100ms netem delay => ~200ms RTT).
DEFINE_int32(ref_ack_timeout_ms, 2000,
             "How long R waits for the tx-committee commit-ack before landing "
             "the decision on the source shard anyway");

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
        _ref.init(FLAGS_ref_conf, FLAGS_ref_group, FLAGS_is_ref_committee);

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
            // Reference-committee items. Populated only by the RefC group; the
            // vector is empty on every data shard.
            for (const auto& data : ref_msgs_data) {
                RefMsg msg;
                if (msg.ParseFromString(data)) *block.add_ref_msgs() = msg;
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
                              + block.commits_size() + block.aborts_size()
                              + block.ref_msgs_size();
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
                block.commits_size() == 0 && block.aborts_size() == 0 &&
                block.ref_msgs_size() == 0) {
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
                  << " EC_K=" << FLAGS_EC_K << " EC_M=" << FLAGS_EC_M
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

            // Apply the recovered block.
            // process_block acquires _mutex internally; safe since no concurrency yet.
            process_block(block);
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
            Block block;
            butil::IOBufAsZeroCopyInputStream wrapper(iter.data());
            if (block.ParseFromZeroCopyStream(&wrapper)) {
                process_block(block);
            }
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
        save_twopc_state(writer->get_path() + "/twopc.bin");
        done->Run();
    }

    void save_twopc_state(const std::string& path) {
        std::ofstream out(path, std::ios::binary);
        if (!out) {
            LOG(WARNING) << "Failed to write " << path;
            return;
        }
        out.write("TSH2PC01", 8);
        uint32_t pending = (uint32_t)_pending_2pc_txs.size();
        out.write((const char*)&pending, 4);
        for (auto& kv : _pending_2pc_txs) {
            std::string txbuf;
            kv.second.SerializeToString(&txbuf);
            uint32_t idlen = (uint32_t)kv.first.size();
            out.write((const char*)&idlen, 4);
            out.write(kv.first.data(), idlen);
            uint32_t tlen = (uint32_t)txbuf.size();
            out.write((const char*)&tlen, 4);
            out.write(txbuf.data(), tlen);
        }
        uint32_t decided = (uint32_t)_decided_2pc.size();
        out.write((const char*)&decided, 4);
        for (auto& kv : _decided_2pc) {
            uint32_t idlen = (uint32_t)kv.first.size();
            out.write((const char*)&idlen, 4);
            out.write(kv.first.data(), idlen);
            int8_t st = (int8_t)kv.second;
            out.write((const char*)&st, 1);
        }
    }

    bool load_twopc_state(const std::string& path) {
        std::ifstream in(path, std::ios::binary);
        if (!in) {
            return false;
        }
        char magic[8];
        in.read(magic, 8);
        if (!in || std::string(magic, 8) != std::string("TSH2PC01", 8)) {
            LOG(WARNING) << "twopc.bin: bad magic, ignoring " << path;
            return false;
        }
        auto rd_u32 = [&in](uint32_t* v) -> bool { return (bool)in.read((char*)v, 4); };
        uint32_t pending = 0;
        if (!rd_u32(&pending)) return false;
        for (uint32_t i = 0; i < pending; ++i) {
            uint32_t idlen = 0;
            if (!rd_u32(&idlen) || idlen > (1u << 20)) return false;
            std::string id(idlen, '\0');
            if (!in.read(&id[0], idlen)) return false;
            uint32_t tlen = 0;
            if (!rd_u32(&tlen) || tlen > (1u << 20)) return false;
            std::string txbuf(tlen, '\0');
            if (!in.read(&txbuf[0], tlen)) return false;
            Transaction tx;
            if (tx.ParseFromString(txbuf)) {
                _pending_2pc_txs[id] = tx;
            }
        }
        uint32_t decided = 0;
        if (!rd_u32(&decided)) return false;
        for (uint32_t i = 0; i < decided; ++i) {
            uint32_t idlen = 0;
            if (!rd_u32(&idlen) || idlen > (1u << 20)) return false;
            std::string id(idlen, '\0');
            if (!in.read(&id[0], idlen)) return false;
            int8_t st = 0;
            if (!in.read((char*)&st, 1)) return false;
            _decided_2pc[id] = (int)st;
        }
        return true;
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
        load_twopc_state(reader->get_path() + "/twopc.bin");
        return 0;
    }

    void on_leader_start(int64_t term) {
        _leader_term.store(term, std::memory_order_release);
        // Re-drive reference-committee work this leader has not yet acted on.
        ref_on_leader_start();

        // [2PC recovery] Undecided -> COMMIT was never sent (the decision is
        // written before delivery), so abort is safe. Decided -> re-drive the
        // recorded outcome and never flip it.
        std::vector<FinishLaunch> launches;
        std::vector<std::string> undecided_aborts;
        {
            std::lock_guard<std::mutex> lock(_mutex);
            for (auto& kv : _pending_2pc_txs) {
                const Transaction& tx = kv.second;
                if (tx.receiver_shard() == FLAGS_group) {
                    continue;   // participant-side prepare: the coordinator owns it
                }
                if (_ref.enabled()) {
                    continue;   // reference committee owns in-flight 2PC decisions
                }
                std::string target_conf = FLAGS_peer_conf;
                auto cit = _shard_confs.find(tx.receiver_shard());
                if (cit != _shard_confs.end()) {
                    target_conf = cit->second;
                }
                auto dit = _decided_2pc.find(kv.first);
                if (dit != _decided_2pc.end()) {
                    launches.push_back(FinishLaunch{kv.first, tx.receiver_shard(),
                                                    target_conf, dit->second > 0});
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
                l.tx_id, l.receiver_shard, l.target_conf, l.committed);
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

    // ==================== AHL reference committee (R) ====================
    // R is a dedicated braft group whose raft log orders the 2PC coordination
    // logic itself (AHL, SIGMOD'19 Sec. 6.2). Only two item kinds are logged --
    // RefBegin and RefVote -- because every other protocol step (PrepareTx
    // dispatch, the decision, CommitTx/AbortTx) is a pure function of those two
    // and of the replica's own leader status.
    //
    // All outbound work is queued as a RefAction and drained AFTER process_block
    // releases _mutex, then run on its own bthread. Doing the RPC inline would
    // hold the FSM mutex for a full WAN round trip per item and stall apply.

    struct RefAction {
        enum Kind { SUBMIT_BEGIN, SEND_PREPARE, SUBMIT_VOTE, SUBMIT_COMMITTED,
                    COMMIT_THEN_DECIDE } kind;
        BlockchainStateMachine* fsm = nullptr;
        std::string tx_id;
        std::string target_shard;
        std::string target_conf;
        std::string tx_data;
        std::string source_shard;
        std::string source_conf;
        std::string message;
        bool ok = false;
        // COMMIT_THEN_DECIDE only: when R applied the logged Begin. R's total
        // span is measured from here, so the source shard can report how much of
        // the tail the reference committee itself accounted for.
        int64_t begin_apply_us = 0;
    };

    static void* ref_action_thread(void* arg) {
        RefAction* a = static_cast<RefAction*>(arg);
        a->fsm->run_ref_action(*a);
        delete a;
        return NULL;
    }

    void queue_ref_action(const RefAction& action) {
        _ref_actions.push_back(action);
    }

    // Runs outside _mutex, on a dedicated bthread.
    void run_ref_action(const RefAction& a) {
        switch (a.kind) {
            case RefAction::SUBMIT_BEGIN:
                _ref.submit_begin(a.tx_id, a.tx_data, a.source_shard,
                                  a.target_shard, a.target_conf);
                break;
            case RefAction::SEND_PREPARE:
                _ref.send_prepare(a.target_shard, a.target_conf, a.tx_id, a.tx_data);
                break;
            // SEND_COMMIT / SEND_ABORT / SUBMIT_DECISION used to live here as
            // three independent kinds. They are gone on purpose: ref_queue_decision
            // now queues the single ordered COMMIT_THEN_DECIDE below, and keeping
            // the old kinds around would leave a ready-made way to re-introduce
            // the unordered dispatch they existed for.
            case RefAction::SUBMIT_VOTE:
                _ref.submit_vote(a.tx_id, a.ok, a.message);
                break;
            case RefAction::SUBMIT_COMMITTED:
                // Tx-committee -> R: my half of the 2PC is durably applied.
                _ref.submit_committed(a.tx_id, a.ok);
                break;
            case RefAction::COMMIT_THEN_DECIDE: {
                // Ref-committee semantics, and the reason this is ONE action
                // rather than the two independent ones it replaced: the decision
                // may only reach the source shard -- and through it the client --
                // AFTER the tx-committee has applied the commit. Firing CommitTx
                // and RefDecision on separate bthreads let a client be told
                // "committed" (and the source shard debit) while a lost CommitTx
                // RPC meant the tx-committee never committed at all: the funds
                // were destroyed.
                bool decided_commit = a.ok;
                if (a.ok) {
                    if (!_ref.send_commit(a.target_shard, a.target_conf, a.tx_id)) {
                        // Delivery failed outright, so the tx-committee never
                        // RECEIVED the commit and cannot have applied one.
                        // Aborting is the safe half of 2PC: the source shard
                        // refunds and the client sees a failure, instead of a
                        // success for a transaction that never landed.
                        //
                        // Note the asymmetry with the timeout path below: once
                        // delivery has SUCCEEDED we must not switch to abort,
                        // because the participant may already have credited.
                        LOG(ERROR) << "[RefCommittee] CommitTx undeliverable -- aborting"
                                   << " tx=" << a.tx_id << " target=" << a.target_shard;
                        decided_commit = false;
                    }
                } else {
                    _ref.send_abort(a.target_shard, a.target_conf, a.tx_id);
                }
                wait_ref_committed_and_decide(a.tx_id, decided_commit,
                                              a.source_shard, a.source_conf,
                                              a.begin_apply_us);
                break;
            }
        }
    }

    // Blocks until the tx-committee reports the commit applied, then releases
    // the decision. Runs on its own bthread with _mutex NOT held, so polling is
    // safe here. On timeout the decision is landed anyway -- a stalled
    // tx-committee must not wedge every client behind this transaction.
    //
    // Aborts skip the wait entirely: an abort credits nobody, so there is no
    // second half to order against.
    void wait_ref_committed_and_decide(const std::string& tx_id, bool commit,
                                       const std::string& source_shard,
                                       const std::string& source_conf,
                                       int64_t begin_apply_us) {
        int64_t ack_wait_us = 0;
        if (commit) {
            const int64_t wait_start_us = butil::gettimeofday_us();
            const int64_t deadline =
                wait_start_us + static_cast<int64_t>(FLAGS_ref_ack_timeout_ms) * 1000;
            bool acked = false;
            while (!acked && butil::gettimeofday_us() < deadline) {
                {
                    std::lock_guard<std::mutex> lock(_ref_commit_mutex);
                    acked = _ref_committed.erase(tx_id) > 0;
                }
                if (!acked) {
                    bthread_usleep(1000);
                }
            }
            ack_wait_us = non_negative_delta(butil::gettimeofday_us(), wait_start_us);
            if (!acked) {
                LOG(WARNING) << "[RefCommittee] no commit-ack within "
                             << FLAGS_ref_ack_timeout_ms << "ms -- landing the decision "
                             << "anyway so the client is not left hanging; tx=" << tx_id;
            }
            // Always drop the slot, even on timeout: an ack that lands just
            // after the deadline would otherwise sit in _ref_committed forever
            // and leak one entry per timed-out transaction. A late ack carries
            // no information once the decision has been landed.
            std::lock_guard<std::mutex> lock(_ref_commit_mutex);
            _ref_committed.erase(tx_id);
        }
        // R's own span, carried to the source shard so it can attribute the
        // reference-committee tail instead of only seeing its total.
        const int64_t ref_total_us =
            begin_apply_us > 0
                ? non_negative_delta(butil::gettimeofday_us(), begin_apply_us)
                : 0;
        // Diagnostic for "Ack_Wait=0us Ref_Total=0us on the source shard":
        // printed on R, so comparing it against the [Ref-DBG] note-decision line
        // on the source shard says whether R computed zeros or the source lost
        // them. Gated so it costs nothing in a normal run.
        if (FLAGS_ref_debug) {
            LOG(INFO) << "[Ref-DBG] decide tx=" << tx_id
                      << " commit=" << commit
                      << " ack_wait_us=" << ack_wait_us
                      << " ref_total_us=" << ref_total_us
                      << " begin_apply_us=" << begin_apply_us;
        }
        _ref.submit_decision(tx_id, commit, source_shard, source_conf,
                             ack_wait_us, ref_total_us);
    }

    // Called from the SubmitRefCommitted RPC, i.e. on a brpc bthread that does
    // NOT hold _mutex. _ref_commit_mutex is a leaf lock: it is never acquired
    // while _mutex is held, so this cannot deadlock against apply.
    void ref_note_committed(const std::string& tx_id) {
        std::lock_guard<std::mutex> lock(_ref_commit_mutex);
        _ref_committed.insert(tx_id);
    }

    // Called from the SubmitRefDecision RPC, i.e. on a brpc bthread that does
    // NOT hold _mutex. Takes _mutex briefly; the handler has already released it
    // (add_commit_request takes and releases it internally), so the two never
    // nest and this cannot deadlock against apply.
    void ref_note_decision(const std::string& tx_id, int64_t ack_wait_us,
                           int64_t ref_total_us) {
        std::lock_guard<std::mutex> lock(_mutex);
        RefDecisionTiming& t = _ref_decision_us[tx_id];
        t.ack_wait_us = ack_wait_us;
        t.ref_total_us = ref_total_us;
        // Paired with R's "[Ref-DBG] decide" line: if R logged non-zero and this
        // logs non-zero but the cross-reply line still prints 0, the loss is in
        // the commit branch's lookup, not on the wire.
        if (FLAGS_ref_debug) {
            LOG(INFO) << "[Ref-DBG] note-decision tx=" << tx_id
                      << " ack_wait_us=" << ack_wait_us
                      << " ref_total_us=" << ref_total_us;
        }
    }

    // Drain _ref_actions and run each on its own bthread. Takes the lock itself
    // so it is safe both after process_block's unlock and from on_leader_start.
    void flush_ref_actions() {
        std::vector<RefAction> actions;
        {
            std::lock_guard<std::mutex> lock(_mutex);
            actions.swap(_ref_actions);
        }
        for (const RefAction& a : actions) {
            RefAction* heap = new RefAction(a);
            bthread_t tid;
            if (bthread_start_background(&tid, NULL,
                                         &BlockchainStateMachine::ref_action_thread,
                                         heap) != 0) {
                LOG(ERROR) << "[RefCommittee] fail to start action bthread";
                delete heap;
            }
        }
    }

    // Source shard: hand a cross-shard tx to R instead of coordinating it here.
    // Queued; the RPC runs on its own bthread after _mutex is released.
    void ref_forward_begin(const std::string& tx_id,
                           const std::string& tx_data,
                           const std::string& target_shard,
                           const std::string& target_conf) {
        if (!_ref.enabled()) {
            return;
        }
        RefAction a;
        a.kind = RefAction::SUBMIT_BEGIN;
        a.fsm = this;
        a.tx_id = tx_id;
        a.tx_data = tx_data;
        a.source_shard = FLAGS_group;
        a.target_shard = target_shard;
        a.target_conf = target_conf;
        queue_ref_action(a);
    }

    // Tx-committee -> R : report the prepare outcome. Queued, not sent inline.
    // Caller must hold _mutex (it is called from inside process_block).
    void ref_send_vote(const std::string& tx_id, bool ok, const std::string& msg) {
        if (!_ref.enabled() || _ref.is_ref_committee()) {
            return;
        }
        RefAction a;
        a.kind = RefAction::SUBMIT_VOTE;
        a.fsm = this;
        a.tx_id = tx_id;
        a.ok = ok;
        a.message = msg;
        queue_ref_action(a);
    }

    // Same, but from an RPC context (on_prepare's reject paths) where _mutex is
    // not held. Takes the lock, queues, releases, then dispatches.
    void ref_send_vote_now(const std::string& tx_id, bool ok, const std::string& msg) {
        if (!_ref.enabled() || _ref.is_ref_committee()) {
            return;
        }
        std::lock_guard<std::mutex> lock(_mutex);
        ref_send_vote(tx_id, ok, msg);
    }

    // R : queue a coordinating item into R's own raft log.
    void ref_add_msg(const RefMsg& msg) {
        std::string data;
        msg.SerializeToString(&data);
        _node->block_producer()->add_ref(data);
    }

    // One entry per cross-shard tx R has been asked to coordinate. This map is
    // a deterministic function of R's log: it is only ever mutated inside
    // process_block (i.e. in on_apply, on every replica, in log order), so all
    // R replicas converge on the same state.
    //
    // Declared HERE, above its first use, because it appears in the parameter
    // list of ref_queue_decision below. A member function's parameter-type-list
    // is NOT a complete-class context (only its body is), so a nested type used
    // there must already be declared at that point.
    struct RefTx {
        std::string source_shard;
        std::string source_conf;
        std::string target_shard;
        std::string target_conf;
        std::string tx_data;
        int64_t begin_apply_us = 0;   // R logged the Begin  (Started)
        int64_t prepare_sent_us = 0;  // leader dispatched PrepareTx
        int64_t vote_apply_us = 0;    // R logged the vote  (Preparing -> decided)
        bool    have_vote = false;
        bool    voted_ok = false;
        bool    committed = false;    // the decision itself
    };

    // R : apply a logged Begin -- this is the "Started" transition. Only the
    // leader drives the wire; followers converge by replaying the same log.
    void on_ref_begin(const RefBegin& begin) {
        RefTx& t = _ref_txs[begin.tx_id()];
        t.source_shard = begin.source_shard();
        t.target_shard = begin.target_shard();
        t.target_conf = begin.target_conf();
        t.tx_data = begin.tx().SerializeAsString();
        t.begin_apply_us = butil::gettimeofday_us();
        if (_shard_confs.count(t.source_shard)) {
            t.source_conf = _shard_confs[t.source_shard];
        }
        if (is_leader()) {
            t.prepare_sent_us = butil::gettimeofday_us();
            RefAction a;
            a.kind = RefAction::SEND_PREPARE;
            a.fsm = this;
            a.tx_id = begin.tx_id();
            a.target_shard = t.target_shard;
            a.target_conf = t.target_conf;
            a.tx_data = t.tx_data;
            queue_ref_action(a);
        }
    }

    // R : apply a logged vote. With one tx-committee per cross-shard tx the
    // counter c of the AHL state machine is 1, so the first vote decides.
    void on_ref_vote(const RefVote& vote) {
        auto it = _ref_txs.find(vote.tx_id());
        if (it == _ref_txs.end() || it->second.have_vote) {
            return;
        }
        RefTx& t = it->second;
        t.have_vote = true;
        t.voted_ok = vote.ok();
        t.vote_apply_us = butil::gettimeofday_us();
        t.committed = vote.ok();
        ref_queue_decision(vote.tx_id(), t);
    }

    // Leader-only, exactly-once per decision.
    void ref_queue_decision(const std::string& tx_id, RefTx& t) {
        if (!is_leader() || _ref_dispatched.count(tx_id)) {
            return;
        }
        _ref_dispatched.insert(tx_id);

        if (FLAGS_ref_debug) {
            LOG(INFO) << "[Ref-DBG] tx=" << tx_id
                      << " begin_to_prepare_us="
                      << non_negative_delta(t.prepare_sent_us, t.begin_apply_us)
                      << " prepare_to_vote_us="
                      << non_negative_delta(t.vote_apply_us, t.prepare_sent_us)
                      << " total_us="
                      << non_negative_delta(t.vote_apply_us, t.begin_apply_us)
                      << " committed=" << t.committed;
        }
        // ONE action, not two. CommitTx to the tx-committee and RefDecision to
        // the source shard were queued separately and so ran on two bthreads
        // with no ordering between them; the client could be answered before --
        // or even though -- the tx-committee never committed. Landing the
        // decision is now conditional on the tx-committee's commit-ack, which is
        // what the AHL reference committee does before a transaction completes.
        RefAction a;
        a.kind = RefAction::COMMIT_THEN_DECIDE;
        a.fsm = this;
        a.tx_id = tx_id;
        a.ok = t.committed;                 // for this kind, ok IS the decision
        a.target_shard = t.target_shard;
        a.target_conf = t.target_conf;
        a.source_shard = t.source_shard;
        a.source_conf = t.source_conf;
        a.begin_apply_us = t.begin_apply_us;
        queue_ref_action(a);
    }

    // A new leader re-drives what the previous one may not have finished.
    void ref_on_leader_start() {
        if (!_ref.enabled()) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(_mutex);
            _ref_dispatched.clear();
            if (!_ref.is_ref_committee()) {
                return;  // nothing queued; no need to flush
            }
            for (auto& kv : _ref_txs) {
                RefTx& t = kv.second;
                if (t.have_vote) {
                    ref_queue_decision(kv.first, t);
                } else {
                    t.prepare_sent_us = butil::gettimeofday_us();
                    RefAction a;
                    a.kind = RefAction::SEND_PREPARE;
                    a.fsm = this;
                    a.tx_id = kv.first;
                    a.target_shard = t.target_shard;
                    a.target_conf = t.target_conf;
                    a.tx_data = t.tx_data;
                    queue_ref_action(a);
                }
            }
        }
        flush_ref_actions();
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
    };

    void process_block(const Block& block) {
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
        // [height] The commit slot advances only on apply. Block build reads it
        // with load()+1, so a block produced but not yet applied keeps the
        // same slot and its EC chunk key stays stable.
        if (!transaction::auth::verify_block(block)) {
            LOG(ERROR) << "Block verification/ECDSA signature failed shard=" << FLAGS_group
                       << " height=" << block.header().height();
            return;
        }
        _block_height.store(block.header().height());
        _last_block_hash = braft::crypto::sha256_string(
            transaction::auth::canonical(block.header()));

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
                  << " total_items=" << (_block_total + block.ref_msgs_size())
                  // ref= is APPENDED after ts=, never inserted: append_csv.py's
                  // BLOCK_COMMITTED_RE expects "aborts=(\d+) total_items=(\d+)"
                  // to be adjacent and treats ts= as optional. On a data shard
                  // ref_msgs is empty, so the prefix is byte-identical to
                  // server.cpp's line and every block-based column keeps working.
                  << " ts=" << block.header().timestamp()
                  << " ref=" << block.ref_msgs_size();

        // 0. Reference-committee items. Only the RefC group ever produces these;
        //    on a data shard the vector is empty and this is a no-op.
        for (const auto& msg : block.ref_msgs()) {
            switch (msg.kind()) {
                case RefMsg::BEGIN:
                    if (msg.has_begin()) on_ref_begin(msg.begin());
                    break;
                case RefMsg::VOTE:
                    if (msg.has_vote()) on_ref_vote(msg.vote());
                    break;
                default:
                    break;
            }
        }

        // 1. Process Prepares (Participant)
        for (const auto& req : block.prepares()) {
            const bool first_time = _pending_2pc_txs.find(req.tx_id()) == _pending_2pc_txs.end();
            _pending_2pc_txs[req.tx_id()] = req.tx();
            if (is_leader()) {
                _prepare_apply_map[req.tx_id()] = butil::gettimeofday_us();
                // AHL: the tx-committee votes only once the prepare is COMMITTED
                // locally -- which is exactly here, not in on_prepare.
                if (first_time) {
                    ref_send_vote(req.tx_id(), true, "prepare committed");
                }
            }
        }

        // 2. Process Commits (Participant应用 & Coordinator自我清理)
        for (const auto& req : block.commits()) {
            if (_pending_2pc_txs.count(req.tx_id())) {
                Transaction tx = _pending_2pc_txs[req.tx_id()];

                if (tx.receiver_shard() == FLAGS_group) {
                    _pending_2pc_txs.erase(req.tx_id());
                    // [Participant] 作为真实的接收方，为目标账户充值
                    int64_t apply_start_us = butil::gettimeofday_us();
                    _accounts[tx.receiver()].balance += tx.amount();
                    
                    // Tell R the commit landed. R holds the decision back from
                    // the source shard until this arrives, so this is the hop
                    // that orders the two halves of the 2PC against each other.
                    // Leader-only: the CommitTx RPC is delivered to this shard's
                    // leader, and 125 replicas each echoing the same ack would be
                    // noise. Deliberately outside the has_start_timestamp_us()
                    // guard below -- that guard is instrumentation, this is
                    // protocol, and a tx without a client stamp still needs it.
                    if (is_leader() && _ref.enabled() && !_ref.is_ref_committee()) {
                        RefAction committed_action;
                        committed_action.kind = RefAction::SUBMIT_COMMITTED;
                        committed_action.fsm = this;
                        committed_action.tx_id = req.tx_id();
                        committed_action.ok = true;
                        queue_ref_action(committed_action);
                    }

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
                    // [Coordinator] DECISION=COMMIT, now durable in this
                    // shard's log. Keep the pending entry (survives a leader
                    // change) and start delivery; the client is NOT replied.
                    if (_decided_2pc.find(req.tx_id()) == _decided_2pc.end()) {
                        _decided_2pc[req.tx_id()] = 1;
                        if (is_leader() && !_ref.enabled()) {
                            std::string target_conf = FLAGS_peer_conf;
                            auto cit = _shard_confs.find(tx.receiver_shard());
                            if (cit != _shard_confs.end()) {
                                target_conf = cit->second;
                            }
                            finish_launches.push_back(
                                FinishLaunch{req.tx_id(), tx.receiver_shard(), target_conf, true});
                        }
                    } else {
                        LOG(INFO) << "  [2PC] duplicate COMMIT decision ignored tx=" << req.tx_id();
                    }
                } else {
                    // [Coordinator] FINALIZE: participant durably applied the
                    // commit. Reply the client and clear the state.
                    _pending_2pc_txs.erase(req.tx_id());
                    _decided_2pc.erase(req.tx_id());
                    //
                    // [Source-side E2E] This is the instant the client is
                    // actually answered, so this span is what the client
                    // experiences. The participant-side `cross-commit` line
                    // cannot show it: that one ends at the receiver's credit,
                    // which happens BEFORE the coordinator learns the outcome.
                    // On AHL the difference is the whole reference-committee
                    // tail -- the tx-committee -> R commit-ack, R's wait for it,
                    // and R -> source decision. Ack_Wait below is precisely that
                    // wait; Ref_Total is R's own span (both of its raft rounds
                    // plus the committee hops) and is 0 on TEEShard, which has
                    // no committee to wait on.
                    //
                    // Leader-only: _pending_2pc_txs exists on every replica, so
                    // an unguarded log here would fire N times per tx (and skew
                    // every line-count column in the CSV). _mutex is already
                    // held by process_block, so the map is read without taking it
                    // again.
                    if (is_leader() && tx.has_start_timestamp_us()) {
                        const int64_t reply_now_us = butil::gettimeofday_us();
                        RefDecisionTiming timing;
                        auto timing_it = _ref_decision_us.find(req.tx_id());
                        if (timing_it != _ref_decision_us.end()) {
                            timing = timing_it->second;
                            _ref_decision_us.erase(timing_it);
                        } else if (FLAGS_ref_debug) {
                            // The whole point of this branch: distinguishes
                            // "R sent zeros" from "the lookup missed". If this
                            // fires, the timing was recorded for a different
                            // leader term than the one emitting, or never landed.
                            LOG(INFO) << "[Ref-DBG] cross-reply MISSING timing tx=" << req.tx_id();
                        }
                        LOG(INFO) << "E2E-Latency cross-reply tx=" << req.tx_id()
                                  << " shard=" << FLAGS_group
                                  << " Latency="
                                  << non_negative_delta(reply_now_us, tx.start_timestamp_us()) << "us"
                                  << " Ack_Wait=" << timing.ack_wait_us << "us"
                                  << " Ref_Total=" << timing.ref_total_us << "us";
                    }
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
                    // [Participant] 本地回滚丢弃，不操作资金
                    _pending_2pc_txs.erase(req.tx_id());
                    LOG(INFO) << "  [2PC] Participant Abort " << req.tx_id();
                } else if (!req.finalize()) {
                    if (_decided_2pc.find(req.tx_id()) == _decided_2pc.end()) {
                        _decided_2pc[req.tx_id()] = -1;
                        _accounts[tx.sender()].balance += tx.amount();
                        if (is_leader() && !_ref.enabled()) {
                            std::string target_conf = FLAGS_peer_conf;
                            auto cit = _shard_confs.find(tx.receiver_shard());
                            if (cit != _shard_confs.end()) {
                                target_conf = cit->second;
                            }
                            finish_launches.push_back(
                                FinishLaunch{req.tx_id(), tx.receiver_shard(), target_conf, false});
                        }
                        LOG(INFO) << "  [2PC] Coordinator abort-refund tx=" << req.tx_id() << " to " << tx.sender();
                    } else {
                        LOG(INFO) << "  [2PC] duplicate ABORT decision ignored tx=" << req.tx_id();
                    }
                } else {
                    if (_decided_2pc.find(req.tx_id()) == _decided_2pc.end()) {
                        _accounts[tx.sender()].balance += tx.amount();
                    }
                    _pending_2pc_txs.erase(req.tx_id());
                    _decided_2pc.erase(req.tx_id());
                    queue_client_reply_locked(req.tx_id(), false, "Cross-shard tx aborted", &client_replies);
                }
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
                    queue_client_reply_locked(tx.tx_id(), true, "Intra tx processed successfully", &client_replies);
                }
            } else {
                // [关键修复] Coordinator 开启2PC前必须把自己存入Pending！否则会导致上面的 not found
                _pending_2pc_txs[tx.tx_id()] = tx;

                // 由 Leader 肩负并唤起异步拉取2PC共识的任务
                if(is_leader()) {
                    std::string tx_data;
                    tx.SerializeToString(&tx_data);
                    std::string target_conf = FLAGS_peer_conf;
                    if (_shard_confs.count(tx.receiver_shard())) {
                        target_conf = _shard_confs[tx.receiver_shard()];
                    }
                    if (_ref.enabled()) {
                        // AHL: the source shard does not coordinate. It hands the
                        // tx to the reference committee, whose raft log orders the
                        // 2PC coordination logic itself. R drives the prepare and
                        // returns the decision, which re-enters this shard as an
                        // ordinary commit/abort item.
                        ref_forward_begin(tx.tx_id(), tx_data,
                                          tx.receiver_shard(), target_conf);
                    } else {
                        CoordinatorLaunch launch;
                        launch.tx_id = tx.tx_id();
                        launch.tx_data = tx_data;
                        launch.receiver_shard = tx.receiver_shard();
                        launch.target_conf = target_conf;
                        coordinator_launches.push_back(launch);
                    }
                }
            }
        }

        lock.unlock();
        // Reference-committee hops run outside the FSM lock, each on its own
        // bthread, so a WAN round trip never stalls apply.
        flush_ref_actions();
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
                l.tx_id, l.receiver_shard, l.target_conf, l.committed);
        }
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
        if (!tx.ParseFromString(request.tx_data())) {
            response->set_vote(false);
            response->set_message("Failed to parse transaction data");
            // AHL: R must learn about a rejection, otherwise it waits forever for
            // a vote that will never come. (The accept path votes later, from
            // process_block, once the prepare is actually committed.)
            ref_send_vote_now(request.tx_id(), false, "parse failed");
            flush_ref_actions();
            return;
        }
        if (!transaction::auth::verify(tx)) {
            response->set_vote(false);
            response->set_message("Transaction ECDSA verification failed");
            ref_send_vote_now(request.tx_id(), false, "tx signature invalid");
            flush_ref_actions();
            return;
        }
        bool receiver_known = false;
        {
            std::unique_lock<std::mutex> lock(_mutex);
            receiver_known = _accounts.find(tx.receiver()) != _accounts.end();
        }
        if (!receiver_known) {
            // might trigger abort if receiver account does not exist
            response->set_vote(false);
            response->set_message("Receiver account not found");
            ref_send_vote_now(request.tx_id(), false, "receiver account not found");
            flush_ref_actions();
            return;
        }
        *app_req.mutable_tx() = tx;
        add_prepare_request(app_req);
        // A vote may only be sent once the prepare record is durable.
        bool applied = wait_2pc_predicate(
            [this, &request]() {
                return _pending_2pc_txs.count(request.tx_id()) > 0;
            },
            FLAGS_two_pc_apply_wait_ms);
        if (applied) {
            response->set_vote(true);
        } else {
            response->set_vote(false);
            response->set_message("Prepare not committed before timeout");
        }
    }

    void on_commit(const braft::CommitRequest& request, braft::CommitResponse* response, google::protobuf::Closure* done) override {
        brpc::ClosureGuard done_guard(done);
        if (!is_leader()) {
            response->set_success(false);
            return;
        }
        transaction::CommitRequest app_req;
        app_req.set_tx_id(request.tx_id());
        add_commit_request(app_req);
        bool applied = wait_2pc_predicate(
            [this, &request]() {
                return _pending_2pc_txs.count(request.tx_id()) == 0;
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
        transaction::AbortRequest app_req;
        app_req.set_tx_id(request.tx_id());
        add_abort_request(app_req);
        bool applied = wait_2pc_predicate(
            [this, &request]() {
                return _pending_2pc_txs.count(request.tx_id()) == 0;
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

    // --- AHL reference committee (R) ---
    transaction::RefCommittee _ref;

    // RefTx is defined up beside on_ref_begin, because ref_queue_decision takes
    // it as a parameter and a parameter list is not a complete-class context.
    std::unordered_map<std::string, RefTx> _ref_txs;

    // Leader-local latch: which decisions this leader has already dispatched.
    // Cleared on leader start so a new leader re-drives anything still pending.
    // Never read by protocol logic -- only guards against double dispatch.
    std::set<std::string> _ref_dispatched;

    // Outbound work queued during process_block and drained after _mutex is
    // released. Never touched outside the FSM lock.
    std::vector<RefAction> _ref_actions;

    // Commit-acks from tx-committees, keyed by tx_id. Written by
    // ref_note_committed on a brpc bthread, drained by
    // wait_ref_committed_and_decide on an action bthread. _ref_commit_mutex is a
    // LEAF lock: it is never acquired while _mutex is held, so the two can never
    // deadlock against each other.
    std::mutex _ref_commit_mutex;
    std::set<std::string> _ref_committed;

    // R's timing for a decided tx, carried in on RefDecision and consumed when
    // the source shard answers the client. Guarded by _mutex -- NOT by
    // _ref_commit_mutex -- because the reader is the commit branch inside
    // process_block, which already holds _mutex. The writer is the
    // SubmitRefDecision RPC, which takes and releases _mutex around
    // add_commit_request first and so never nests the two.
    struct RefDecisionTiming {
        int64_t ack_wait_us = 0;
        int64_t ref_total_us = 0;
    };
    std::unordered_map<std::string, RefDecisionTiming> _ref_decision_us;
    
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
        if (!_fsm->is_leader()) {
            response->set_vote(false);
            response->set_message("Not leader");
            return;
        }
        _fsm->add_prepare_request(*request);
        response->set_vote(true);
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
        if (!_fsm->is_leader()) {
            response->set_success(false);
            return;
        }
        _fsm->add_commit_request(*request);
        response->set_success(true);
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
        if (!_fsm->is_leader()) {
            response->set_success(false);
            return;
        }
        _fsm->add_abort_request(*request);
        response->set_success(true);
    }

    // ---- AHL reference committee (R) --------------------------------------
    // The begin and the vote are the only two items R orders through its log.
    // Both are accepted as soon as they are queued; the protocol completes
    // asynchronously and the outcome reaches the client through the source
    // shard, not through this response.

    void SubmitRefBegin(google::protobuf::RpcController* controller,
                        const RefBegin* request,
                        RefAck* response,
                        google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request) ||
            !transaction::auth::verify(request->tx())) {
            cntl->SetFailed(EPERM, "SubmitRefBegin ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->_ref.is_ref_committee()) {
            response->set_accepted(false);
            response->set_message("Not a reference committee member");
            return;
        }
        if (!_fsm->is_leader()) {
            response->set_accepted(false);
            response->set_message("Not leader");
            return;
        }
        RefMsg msg;
        msg.set_kind(RefMsg::BEGIN);
        *msg.mutable_begin() = *request;
        _fsm->ref_add_msg(msg);
        response->set_accepted(true);
    }

    void SubmitRefVote(google::protobuf::RpcController* controller,
                       const RefVote* request,
                       RefAck* response,
                       google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "SubmitRefVote ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->_ref.is_ref_committee()) {
            response->set_accepted(false);
            response->set_message("Not a reference committee member");
            return;
        }
        if (!_fsm->is_leader()) {
            response->set_accepted(false);
            response->set_message("Not leader");
            return;
        }
        RefMsg msg;
        msg.set_kind(RefMsg::VOTE);
        *msg.mutable_vote() = *request;
        _fsm->ref_add_msg(msg);
        response->set_accepted(true);
    }

    // tx-committee -> R. The commit is applied, so R may now release the
    // decision to the source shard. Deliberately NOT routed through R's raft log
    // like Begin and Vote are: it does not influence what the decision IS (the
    // Vote already fixed that), only WHEN the source shard may learn it, so it
    // needs no consensus round and no follower convergence.
    void SubmitRefCommitted(google::protobuf::RpcController* controller,
                            const RefCommitted* request,
                            RefAck* response,
                            google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "SubmitRefCommitted ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->_ref.is_ref_committee()) {
            response->set_accepted(false);
            response->set_message("Not a reference committee member");
            return;
        }
        if (!_fsm->is_leader()) {
            // A stale ack to a deposed leader is dropped, not queued: the new
            // leader re-drives from its own log (ref_on_leader_start) and will
            // see its own ack.
            response->set_accepted(false);
            response->set_message("Not leader");
            return;
        }
        _fsm->ref_note_committed(request->tx_id());
        response->set_accepted(true);
    }

    // R -> source shard. Re-enters the source shard as an ordinary commit or
    // abort item, so the pre-existing process_block paths refund or reply.
    void SubmitRefDecision(google::protobuf::RpcController* controller,
                           const RefDecision* request,
                           RefAck* response,
                           google::protobuf::Closure* done) {
        brpc::Controller* cntl = static_cast<brpc::Controller*>(controller);
        if (!transaction::auth::verify(*request)) {
            cntl->SetFailed(EPERM, "SubmitRefDecision ECDSA signature verification failed");
            if (done) done->Run();
            return;
        }
        done = braft::crypto::wrap_signing_closure(cntl, done, [response]() {
            return transaction::auth::sign(response);
        });
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->is_leader()) {
            response->set_accepted(false);
            response->set_message("Not leader");
            return;
        }
        // Recorded BEFORE add_commit_request, deliberately. The two _mutex
        // acquisitions are sequential either way (ref_note_decision takes and
        // releases it; add_commit_request takes and releases it internally), so
        // this order does not nest them and cannot deadlock. What it does buy is
        // ordering: add_commit_request queues the commit item that process_block
        // will later read this map for, so recording the timing first removes the
        // window in which the item could be applied before its timing landed.
        _fsm->ref_note_decision(request->tx_id(), request->ack_wait_us(),
                                request->ref_total_us());
        if (request->committed()) {
            CommitRequest req;
            req.set_tx_id(request->tx_id());
            req.set_finalize(true);
            _fsm->add_commit_request(req);
        } else {
            AbortRequest req;
            req.set_tx_id(request->tx_id());
            req.set_finalize(true);
            _fsm->add_abort_request(req);
        }
        response->set_accepted(true);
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

int main(int argc, char* argv[]) {
    (void)FLAGS_gearbox_quorum_ratio;
    // Parse gflags
    google::ParseCommandLineFlags(&argc, &argv, true);
    if (FLAGS_is_ref_committee) {
        LOG(INFO) << "[RefCommittee] starting as reference committee member group="
                  << FLAGS_ref_group << " members=" << FLAGS_ref_conf;
    } else if (!FLAGS_ref_conf.empty()) {
        LOG(INFO) << "[RefCommittee] AHL mode: cross-shard coordination delegated to "
                  << FLAGS_ref_group;
    }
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
    node_options.ec_k = FLAGS_EC_K;
    node_options.ec_m = FLAGS_EC_M;
    node_options.block_interval = FLAGS_block_interval;
    node_options.max_items_per_block = FLAGS_max_items_per_block;
    node_options.enable_ec = FLAGS_enable_ec;
    node_options.all_conf = FLAGS_all_conf;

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
