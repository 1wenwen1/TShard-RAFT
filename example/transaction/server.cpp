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
#include <bvar/bvar.h>
#include "transaction.pb.h"
#include <openssl/sha.h>
#include <iomanip>
#include <deque>
#include <map>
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
DEFINE_int32(block_interval, 100, "Block production interval");
DEFINE_int32(max_items_per_block,5000, "Max items (txs) per block");
DEFINE_int32(EC_K, 2, "Erasure Coding K parameter");
DEFINE_int32(EC_M, 1, "Erasure Coding M parameter");
DEFINE_bool(enable_ec, false, "Enable Erasure Coding distribution");

bvar::LatencyRecorder g_server_latency("server_tx_latency");
bvar::LatencyRecorder g_commit_latency("server_commit_latency");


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
    {
        // hard-coded account for every shard
        // Initial money for testing
        // Parse all_conf if provided
        parse_all_conf();
        
        // Initialize accounts
        if (FLAGS_initial_account_num > 0) {
            for (int i = 0; i < FLAGS_initial_account_num; ++i) {
                std::string acc_name = "User" + std::to_string(i);
                _accounts[acc_name].balance = 10000;
                _accounts[acc_name].nonce = 0;
            }
        }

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

        // use the block producer implemented in braft to batch transactions into blocks
        _node->block_producer()->set_block_factory([this](
            const std::vector<std::string>& txs_data,
            const std::vector<std::string>& prepares_data,
            const std::vector<std::string>& commits_data,
            const std::vector<std::string>& aborts_data
        ) -> braft::ProducedBlock {
            braft::ProducedBlock result;
            Block block;
            
            for (const auto& data : txs_data) {
                Transaction tx;
                if (tx.ParseFromString(data)) {
                    // Record pack time: measures Raft pipeline (mempool-dequeue -> consensus -> apply)
                    tx.set_start_timestamp_us(butil::gettimeofday_us());
                    *block.add_txs() = tx;
                }
            }
            for (const auto& data : prepares_data) {
                PrepareRequest req;
                if (req.ParseFromString(data)) *block.add_prepares() = req;
            }
            for (const auto& data : commits_data) {
                CommitRequest req;
                if (req.ParseFromString(data)) {
                    *block.add_commits() = req;
                    LOG(INFO) << "[DBG-FACTORY] Commit parsed: TxId=" << req.tx_id()
                              << " total_in_block=" << block.commits_size();
                } else {
                    LOG(WARNING) << "[DBG-FACTORY] ParseFromString FAILED, size=" << data.size();
                }
            }
            for (const auto& data : aborts_data) {
                AbortRequest req;
                if (req.ParseFromString(data)) *block.add_aborts() = req;
            }

            if (block.txs_size() == 0 && block.prepares_size() == 0 && 
                block.commits_size() == 0 && block.aborts_size() == 0) {
                return result;
            }

            // Setting Protobuf metadata for the block
            block.mutable_header()->set_height(_block_height.load() + 1);
            block.mutable_header()->set_timestamp(butil::gettimeofday_us());
            block.mutable_header()->set_tx_root("root"); 
            block.mutable_header()->set_state_root("root");
            block.mutable_header()->set_receipt_root("root");
            block.mutable_header()->set_parent_hash("hash");

            //Adapt to ZeroOutputStream for Protobuf serialization
            butil::IOBuf data;
            butil::IOBufAsZeroCopyOutputStream wrapper(&data);
            if (block.SerializeToZeroCopyStream(&wrapper)) {
                result.data = data.to_string();
                result.height = block.header().height();
            }
            return result;
        });

        // start block production thread in background
        
        // Parse all peers from all_conf for EC distribution
        std::vector<braft::PeerId> local_peers;
        std::vector<braft::PeerId> remote_peers;
        
        for (auto& kv : _shard_confs) {
            braft::Configuration conf;
            if (parse_configuration(kv.second, &conf) == 0) {
                std::vector<braft::PeerId> shard_peers;
                conf.list_peers(&shard_peers);
                
                if (kv.first == FLAGS_group) {
                     local_peers.insert(local_peers.end(), shard_peers.begin(), shard_peers.end());
                } else {
                     remote_peers.insert(remote_peers.end(), shard_peers.begin(), shard_peers.end());
                }
            }
        }
        
        std::vector<braft::PeerId> final_peers;
        if (!remote_peers.empty()) {
            // Sort to ensure deterministic order
            std::sort(remote_peers.begin(), remote_peers.end());
            
            // Round-robin rotation based on Shard ID
            // "Round-robin evenly send to all nodes outside this shard"
            int rot_offset = 0;
            if (FLAGS_group.find("Shard") == 0) {
                 try {
                     // Using modulo of size to distribute evenly if many shards
                     int shard_num = std::stoi(FLAGS_group.substr(5));
                     int remote_count = (int)remote_peers.size();
                     if (remote_count > 0) {
                         // A simple hash-like offset to spread out
                         rot_offset = shard_num % remote_count;
                     }
                 } catch (...) {}
            }
            
            if (rot_offset > 0 && rot_offset < (int)remote_peers.size()) {
                std::rotate(remote_peers.begin(), remote_peers.begin() + rot_offset, remote_peers.end());
            }
            
            final_peers.insert(final_peers.end(), remote_peers.begin(), remote_peers.end());
        }
        
        // Append local peers at the end as fallback
        if (!local_peers.empty()) {
             std::sort(local_peers.begin(), local_peers.end());
             final_peers.insert(final_peers.end(), local_peers.begin(), local_peers.end());
        }

        // if (FLAGS_enable_ec && !final_peers.empty()) {
        //     _node->block_producer()->set_ec_peers(final_peers);
        //     LOG(INFO) << "Set " << final_peers.size() << " peers for EC (Remote: " << remote_peers.size() << ", Local: " << local_peers.size() << "). Offset: " << 0;
        // }

        _node->block_producer()->start();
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
                // [fix] Record Raft-commit time on THIS machine; no cross-machine clock skew
                uint64_t block_commit_us = butil::gettimeofday_us();
                process_block(block, block_commit_us);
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

        if (writer->add_file("state.bin") != 0) {
            done->status().set_error(EIO, "Fail to add file to writer");
            done->Run();
            return;
        }

        done->Run();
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
        return 0;
    }

    void on_leader_start(int64_t term) {
        _leader_term.store(term, std::memory_order_release);
        // LOG(INFO) << "Leader start at term " << term;
    }

    void on_leader_stop(const butil::Status& status) {
        _leader_term.store(-1, std::memory_order_release);
        // LOG(INFO) << "Leader stop";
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
        std::string data;
        tx.SerializeToString(&data);
        _node->block_producer()->add_tx(data);
        // LOG(INFO) << "Added tx " << tx.tx_id() << " to mempool.";
    }

    // 2PC Request Pools
    void add_prepare_request(const PrepareRequest& req) {
        std::string data;
        req.SerializeToString(&data);
        _node->block_producer()->add_prepare(data);
    }
    void add_commit_request(const CommitRequest& req) {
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
    void process_block(const Block& block, uint64_t block_commit_us = 0) {
        std::unique_lock<std::mutex> lock(_mutex);
        _block_height.store(block.header().height());
        
        // LOG(INFO) << "Processing Block Height: " << _block_height 
        //           << " Txs: " << block.txs_size() 
        //           << " Prepares: " << block.prepares_size()
        //           << " Commits: " << block.commits_size()
        //           << " Aborts: " << block.aborts_size();

        // 1. Process Prepares (Participant)
        for (const auto& req : block.prepares()) {
            // LOG(INFO) << "  [2PC] Prepare " << req.tx_id() << " from " << req.coordinator_shard();
            _pending_2pc_txs[req.tx_id()] = req.tx();
        }

        // 2. Process Commits (Participant or Coordinator self-cleanup)
        for (const auto& req : block.commits()) {
            if (_pending_2pc_txs.count(req.tx_id())) {
                Transaction tx = _pending_2pc_txs[req.tx_id()];
                if (tx.receiver_shard() == FLAGS_group || tx.receiver_shard().empty()) {
                    // Participant path: credit receiver balance
                    _accounts[tx.receiver()].balance += tx.amount();
                    // LOG(INFO) << "  [2PC] Participant Commit " << req.tx_id() << ". Credited " << tx.amount();
                } else {
                    // Coordinator self-commit: full 2PC complete, measure E2E latency here
                    if (tx.has_start_timestamp_us()) {
                        int64_t full_latency = butil::gettimeofday_us() - (int64_t)tx.start_timestamp_us();
                        g_commit_latency << full_latency;
                        static int cross_counter = 0;
                        if (++cross_counter % 20 == 0) {
                            LOG(INFO) << "[E2E-Latency-Sample] TxId=" << tx.tx_id()
                                      << " Latency=" << full_latency << "us";
                        }
                    }
                }
                _pending_2pc_txs.erase(req.tx_id());
            } else {
                // Coordinator self-commit with no pending entry: already cleaned up or stale duplicate
            }
        }

        // 3. Process Aborts (Participant + Coordinator self-abort with sender refund)
        for (const auto& req : block.aborts()) {
            if (_pending_2pc_txs.count(req.tx_id())) {
                const Transaction& aborted_tx = _pending_2pc_txs[req.tx_id()];
                // Coordinator-side abort: receiver_shard is another shard -> refund sender
                if (!aborted_tx.receiver_shard().empty() &&
                        aborted_tx.receiver_shard() != FLAGS_group) {
                    _accounts[aborted_tx.sender()].balance += aborted_tx.amount();
                    // LOG(INFO) << "  [2PC] Coordinator Abort: refunded " << aborted_tx.amount()
                    //           << " to sender " << aborted_tx.sender();
                }
                _pending_2pc_txs.erase(req.tx_id());
            }
        }

        // 4. Process Transactions (Coordinator)
        for (const auto& tx : block.txs()) {
            // if (tx.nonce() != _accounts[tx.sender()].nonce) {
            //     LOG(WARNING) << "  [Tx] Failed: Invalid nonce " << tx.sender();
            //     continue;
            // }
            if (_accounts[tx.sender()].balance < tx.amount()) {
                // LOG(WARNING) << "  [Tx] Failed: Insufficient funds " << tx.sender();
                continue;
            }
            
            _accounts[tx.sender()].balance -= tx.amount();
            // _accounts[tx.sender()].nonce++;

            if (tx.receiver_shard() == FLAGS_group) {
                _accounts[tx.receiver()].balance += tx.amount();
                // LOG(INFO) << "  [Tx] Intra-shard transfer " << tx.amount() 
                        //   << " from " << tx.sender() << " to " << tx.receiver();
            } else {
                // LOG(INFO) << "  [Tx] Cross-shard transfer " << tx.amount() 
                        //   << " from " << tx.sender() << " to " << tx.receiver() 
                        //   << " on shard " << tx.receiver_shard() << ". Starting 2PC.";
                // Store tx so Section 2 can find it on coordinator self-commit
                _pending_2pc_txs[tx.tx_id()] = tx;
                std::string tx_data;
                tx.SerializeToString(&tx_data);
                std::string target_conf = FLAGS_peer_conf; 
                if (_shard_confs.count(tx.receiver_shard())) { 
                    target_conf = _shard_confs[tx.receiver_shard()]; 
                } 
                _node->transaction_coordinator()->start(tx.tx_id(), tx_data, tx.receiver_shard(), target_conf);
            }

            if (tx.receiver_shard() == FLAGS_group && tx.has_start_timestamp_us()) {
                // Intra-shard only: Raft pipeline latency (pack-time -> apply-time, same machine)
                int64_t latency = butil::gettimeofday_us() - (int64_t)tx.start_timestamp_us();
                g_commit_latency << latency;
                static int counter = 0;
                if (++counter % 500 == 0) {
                    LOG(INFO) << "[E2E-Latency-Sample] TxId=" << tx.tx_id() 
                            << " Latency=" << latency << "us";
                }
            }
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
        if (tx.ParseFromString(request.tx_data())) {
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
            response->set_vote(true);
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
        transaction::CommitRequest app_req;
        app_req.set_tx_id(request.tx_id());
        add_commit_request(app_req);
        response->set_success(true);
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
        response->set_success(true);
    }

    friend class BlockchainServiceImpl;
    private:
    braft::Node* _node;
    std::atomic<int64_t> _leader_term;
    std::atomic<int64_t> _block_height;
    
    std::mutex _mutex;
    std::map<std::string, AccountState> _accounts;
    std::map<std::string, Transaction> _pending_2pc_txs;
    std::map<std::string, std::string> _shard_confs;
};

// --- RPC Service Impl ---

class BlockchainServiceImpl : public BlockchainService {
public:
    explicit BlockchainServiceImpl(BlockchainStateMachine* fsm) : _fsm(fsm) {}

    void SubmitTx(google::protobuf::RpcController* controller,
                  const SubmitTxRequest* request,
                  SubmitTxResponse* response,
                  google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        // LOG(INFO) << "SubmitTx called for " << request->tx().tx_id();
        if (!_fsm->is_leader()) {
            response->set_success(false);
            response->set_message("Not leader");
            g_server_latency << 1;
            return;
        }
        
        // To avoid replay attacks, check nonce
        // [BUG] This check is not atomic with adding to mempool, may lead to race conditions
        // auto state = _fsm->get_account_state(request->tx().sender());
        // if (request->tx().nonce() != state.nonce) {
        //     response->set_success(false);
        //     response->set_message("Invalid nonce. Expected: " + std::to_string(state.nonce));
        //     return;
        // }

        _fsm->add_to_mempool(request->tx());
        response->set_success(true);
        g_server_latency << 1;
    }

    void Prepare(google::protobuf::RpcController* controller,
                 const PrepareRequest* request,
                 PrepareResponse* response,
                 google::protobuf::Closure* done) {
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
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->is_leader()) {
            response->set_success(false);
            return;
        }
        _fsm->add_abort_request(*request);
        response->set_success(true);
    }
    
    void QueryAccount(google::protobuf::RpcController* controller,
                      const AccountQueryRequest* request,
                      AccountQueryResponse* response,
                      google::protobuf::Closure* done) {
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
        brpc::ClosureGuard done_guard(done);
        _fsm->_node->ec_manager()->store_chunk(request->block_height(), request->chunk_index(), request->chunk_data());
        response->set_success(true);
    }

    void GetChunk(google::protobuf::RpcController* controller,
                  const GetChunkRequest* request,
                  GetChunkResponse* response,
                  google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        std::string data = _fsm->_node->ec_manager()->get_chunk(request->block_height(), request->chunk_index());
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

static void* print_stats_thread(void* arg) { 
    while (!brpc::IsAskedToQuit()) { 
        bthread_usleep(1000000L); 
        int64_t qps_in = g_server_latency.qps(1);
        int64_t qps_commit = g_commit_latency.qps(1);
        
        if (qps_in > 0 || qps_commit > 0) { 
            std::cerr << "[STATS] In-QPS=" << qps_in 
                      << " | Commit-TPS=" << qps_commit
                      << std::endl;
        } 
    } 
    return NULL; 
}

int main(int argc, char* argv[]) {
    // Parse gflags
    google::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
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
        // LOG(ERROR) << "Fail to pares configuration `" << FLAGS_conf << "'";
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
    node_options.enable_ec = FLAGS_enable_ec;
    node_options.block_interval = FLAGS_block_interval;

    if (node.init(node_options) != 0) {
        // LOG(ERROR) << "Fail to init raft node";
        return -1;
    }

    fsm.init(&node);
    // Start stats thread
    bthread_t tid;
    //comment out since we implement stats for each TX
    bthread_start_background(&tid, NULL, print_stats_thread, NULL);

    // LOG(INFO) << "Blockchain Shard " << FLAGS_group << " started.";
    server.RunUntilAskedToQuit();
    node.shutdown(NULL);
    node.join();
    return 0;
}
// #include <gflags/gflags.h>
// #include <butil/logging.h>
// #include <butil/time.h>
// #include <brpc/server.h>
// #include <brpc/channel.h>
// #include <bthread/bthread.h>
// #include <braft/raft.h>
// #include <braft/util.h>
// #include <braft/storage.h>
// #include <braft/route_table.h>
// #include <braft/transaction_coordinator.h>
// #include <braft/ec_manager.h>
// #include "braft/block_producer.h"
// #include <bvar/bvar.h>
// #include "transaction.pb.h"
// #include <openssl/sha.h>
// #include <iomanip>
// #include <deque>
// #include <map>
// #include <fstream>
// #include <vector>
// #include <algorithm>

// DEFINE_bool(disable_cli, false, "Disable raft cli service");
// DEFINE_int32(election_timeout_ms, 1000, "Start election in such milliseconds if disconnect with the leader");
// DEFINE_int32(port, 8100, "Listen port of this peer");
// DEFINE_string(ip, "127.0.0.1", "Listening IP");
// DEFINE_int32(snapshot_interval, 30, "Interval between each snapshot");
// DEFINE_string(conf, "", "Initial configuration of the replication group");
// DEFINE_string(data_path, "./data", "Path of data stored on");
// DEFINE_string(group, "Shard1", "Id of the replication group");
// DEFINE_string(peer_conf, "", "Configuration of the peer shard");
// DEFINE_string(all_conf, "", "Configuration of all shards (format: ShardName:Conf;ShardName:Conf)");
// DEFINE_int32(initial_account_num, 10, "Number of initial accounts to create (User0 ... UserN-1)");
// DEFINE_int32(block_interval, 100, "Block production interval in ms (opportunistic: pack as soon as interval OR max_items is reached)");
// DEFINE_int32(max_items_per_block, 10000, "Max items (txs) per block");
// DEFINE_int32(EC_K, 2, "Erasure Coding K parameter");
// DEFINE_int32(EC_M, 1, "Erasure Coding M parameter");
// DEFINE_bool(enable_ec, true, "Enable Erasure Coding distribution");
// DEFINE_bool(cpu_heavy, false, "BlockBench CPUHeavy: run SHA256 chain per tx to simulate contract execution");
// DEFINE_int32(cpu_heavy_iters, 100, "Number of SHA256 iterations per tx in CPUHeavy workload");

// bvar::LatencyRecorder g_server_latency("server_tx_latency");
// bvar::LatencyRecorder g_commit_latency("server_commit_latency");
// bvar::Adder<int64_t> g_input_tx_adder;
// bvar::PerSecond<bvar::Adder<int64_t>> g_input_tx_qps("server_input_qps", &g_input_tx_adder);


// int parse_peer(const std::string& peer_str, braft::PeerId* peer) {
//     std::string ip_str;
//     int port = 0;
//     int idx = 0;
    
//     std::string remaining = peer_str;
//     bool is_ipv6 = false;
    
//     if (!remaining.empty() && remaining[0] == '[') {
//         size_t close_bracket = remaining.find(']');
//         if (close_bracket == std::string::npos) return -1;
//         ip_str = remaining.substr(1, close_bracket - 1);
//         remaining = remaining.substr(close_bracket + 1);
//         is_ipv6 = true;
//     } else {
//         size_t colon = remaining.find(':');
//         if (colon == std::string::npos) return -1;
//         ip_str = remaining.substr(0, colon);
//         remaining = remaining.substr(colon);
//     }
    
//     if (remaining.empty() || remaining[0] != ':') return -1;
//     remaining = remaining.substr(1);
    
//     size_t next_colon = remaining.find(':');
//     try {
//         if (next_colon != std::string::npos) {
//             port = std::stoi(remaining.substr(0, next_colon));
//             idx = std::stoi(remaining.substr(next_colon + 1));
//         } else {
//             port = std::stoi(remaining);
//             idx = 0;
//         }
//     } catch (...) {
//         return -1;
//     }
    
//     butil::EndPoint ep;
//     int ret = -1;
//     if (is_ipv6) {
//         std::string buf = "[" + ip_str + "]:" + std::to_string(port);
//         ret = butil::str2endpoint(buf.c_str(), &ep);
//     } else {
//         ret = butil::str2endpoint(ip_str.c_str(), port, &ep);
//     }
    
//     if (ret != 0) return -1;
//     *peer = braft::PeerId(ep, idx);
//     return 0;
// }

// int parse_configuration(const std::string& conf_str, braft::Configuration* conf) {
//     conf->reset();
//     if (conf_str.empty()) return 0;
    
//     std::string str = conf_str;
//     size_t pos = 0;
//     while ((pos = str.find(',')) != std::string::npos) {
//         std::string token = str.substr(0, pos);
//         braft::PeerId peer;
//         if (parse_peer(token, &peer) != 0) {
//             return -1;
//         }
//         conf->add_peer(peer);
//         str.erase(0, pos + 1);
//     }
//     if (!str.empty()) {
//         braft::PeerId peer;
//         if (parse_peer(str, &peer) != 0) {
//             return -1;
//         }
//         conf->add_peer(peer);
//     }
//     return 0;
// }

// namespace transaction {

// class BlockchainStateMachine : public braft::StateMachine {
// public:
//     struct AccountState {
//         int64_t balance;
//         uint64_t nonce;
//     };

//     struct PendingRequest {
//         SubmitTxResponse* response; 
//         google::protobuf::Closure* done; 
//         uint64_t start_time_us; 
//     };

//     BlockchainStateMachine() 
//         : _node(NULL)
//         , _leader_term(-1)
//         , _block_height(0)
//     {
//         parse_all_conf();
//         if (FLAGS_initial_account_num > 0) {
//             for (int i = 0; i < FLAGS_initial_account_num; ++i) {
//                 std::string acc_name = "User" + std::to_string(i);
//                 _accounts[acc_name].balance = 10000;
//                 _accounts[acc_name].nonce = 0;
//             }
//         }
//         _accounts["A"].balance = 10000;
//         _accounts["B"].balance = 10000;
//         // BlockBench SmallBank special accounts:
//         // __bank__   - "infinite" source for DepositChecking (WL_SMALLBANK)
//         // __savings__ - accumulator for TransactSavings (WL_SMALLBANK)
//         // __nop__    - zero-balance sink for DoNothing NOP transactions (WL_DONOTHING)
//         _accounts["__bank__"].balance     = 1000000000LL;
//         _accounts["__bank__"].nonce       = 0;
//         _accounts["__savings__"].balance  = 0;
//         _accounts["__savings__"].nonce    = 0;
//         _accounts["__nop__"].balance      = 0;
//         _accounts["__nop__"].nonce        = 0;
//     }
    
//     void parse_all_conf() {
//         if (FLAGS_all_conf.empty()) return;
//         std::string confs = FLAGS_all_conf;
//         size_t pos = 0;
//         std::string token;
//         while ((pos = confs.find(";")) != std::string::npos) {
//             token = confs.substr(0, pos);
//             parse_single_conf(token);
//             confs.erase(0, pos + 1);
//         }
//         parse_single_conf(confs);
//     }

//     void parse_single_conf(const std::string& entry) {
//         size_t colon_pos = entry.find(":");
//         if (colon_pos == std::string::npos) return;
//         std::string name = entry.substr(0, colon_pos);
//         std::string conf = entry.substr(colon_pos + 1);
//         _shard_confs[name] = conf;
//     }

//     virtual ~BlockchainStateMachine() {
//         if (_node) _node->block_producer()->stop();
//     }

//     void init(braft::Node* node) {
//         _node = node;
//         _node->block_producer()->set_block_factory([this](
//             const std::vector<std::string>& txs_data,
//             const std::vector<std::string>& prepares_data,
//             const std::vector<std::string>& commits_data,
//             const std::vector<std::string>& aborts_data
//         ) -> braft::ProducedBlock {
//             braft::ProducedBlock result;
//             Block block;
            
//             for (const auto& data : txs_data) {
//                 Transaction tx;
//                 if (tx.ParseFromString(data)) {
//                      // Set start time at server side (Block Producer)
//                      tx.set_start_timestamp_us(butil::gettimeofday_us());
//                      *block.add_txs() = tx;
//                 }
//             }
//             for (const auto& data : prepares_data) {
//                 PrepareRequest req;
//                 if (req.ParseFromString(data)) *block.add_prepares() = req;
//             }
//             for (const auto& data : commits_data) {
//                 CommitRequest req;
//                 if (req.ParseFromString(data)) *block.add_commits() = req;
//             }
//             for (const auto& data : aborts_data) {
//                 AbortRequest req;
//                 if (req.ParseFromString(data)) *block.add_aborts() = req;
//             }

//             if (block.txs_size() == 0 && block.prepares_size() == 0 && 
//                 block.commits_size() == 0 && block.aborts_size() == 0) {
//                 return result;
//             }

//             block.mutable_header()->set_height(_block_height.load() + 1);
//             block.mutable_header()->set_timestamp(butil::gettimeofday_us());
//             block.mutable_header()->set_tx_root("root"); 
//             block.mutable_header()->set_state_root("root");
//             block.mutable_header()->set_receipt_root("root");
//             block.mutable_header()->set_parent_hash("hash");

//             butil::IOBuf data;
//             butil::IOBufAsZeroCopyOutputStream wrapper(&data);
//             if (block.SerializeToZeroCopyStream(&wrapper)) {
//                 result.data = data.to_string();
//                 result.height = block.header().height();
//             }
//             return result;
//         });

//         if (FLAGS_enable_ec) {
//             _node->block_producer()->set_ec_configuration(FLAGS_enable_ec, FLAGS_all_conf, FLAGS_group);
//         }

//         _node->block_producer()->start();
//     }

//     void on_apply(braft::Iterator& iter) {
//         for (; iter.valid(); iter.next()) {
//             Block block;
//             butil::IOBufAsZeroCopyInputStream wrapper(iter.data());
//             if (block.ParseFromZeroCopyStream(&wrapper)) {
//                 process_block(block);
//             }
//             if (iter.done()) {
//                 iter.done()->Run();
//             }
//         }
//     }

//     void on_snapshot_save(braft::SnapshotWriter* writer, braft::Closure* done) {
//         std::string path = writer->get_path() + "/state.bin";
//         std::ofstream out(path);
//         std::unique_lock<std::mutex> lock(_mutex);
//         out << _block_height.load() << std::endl;
//         out << _accounts.size() << std::endl;
//         for (auto& kv : _accounts) {
//             out << kv.first << " " << kv.second.balance << " " << kv.second.nonce << std::endl;
//         }
//         out.close();

//         // Save Pending Transactions for 2PC
//         std::string pending_path = writer->get_path() + "/pending.bin";
//         std::ofstream pout(pending_path, std::ios::binary);
//         uint64_t p_size = _pending_2pc_txs.size();
//         pout.write((char*)&p_size, sizeof(p_size));
//         for (auto& kv : _pending_2pc_txs) {
//              std::string tx_data;
//              kv.second.SerializeToString(&tx_data);
//              uint64_t d_size = tx_data.size();
//              pout.write((char*)&d_size, sizeof(d_size));
//              pout.write(tx_data.data(), d_size);
//         }
//         pout.close();

//         // Save committed txs
//         std::string committed_path = writer->get_path() + "/committed.bin";
//         std::ofstream cout(committed_path, std::ios::binary);
//         uint64_t c_size = _committed_txs.size();
//         cout.write((char*)&c_size, sizeof(c_size));
//         for (auto& kv : _committed_txs) {
//             uint64_t tx_len = kv.first.size();
//             cout.write((char*)&tx_len, sizeof(tx_len));
//             cout.write(kv.first.data(), tx_len);
//             cout.write((char*)&kv.second, sizeof(kv.second));
//         }
//         cout.close();

//         if (writer->add_file("state.bin") != 0) {
//             done->status().set_error(EIO, "Fail to add state.bin to snapshot");
//             done->Run();
//             return;
//         }
//         if (writer->add_file("pending.bin") != 0) {
//             done->status().set_error(EIO, "Fail to add pending.bin to snapshot");
//             done->Run();
//             return;
//         }
//         if (writer->add_file("committed.bin") != 0) {
//             done->status().set_error(EIO, "Fail to add committed.bin to snapshot");
//             done->Run();
//             return;
//         }

//         done->Run();
//     }

//     int on_snapshot_load(braft::SnapshotReader* reader) {
//         std::string path = reader->get_path() + "/state.bin";
//         std::ifstream in(path);
//         if (!in) return -1;
//         std::unique_lock<std::mutex> lock(_mutex);
//         int64_t h;
//         in >> h;
//         _block_height.store(h);
//         size_t size;
//         in >> size;
//         _accounts.clear();
//         for (size_t i = 0; i < size; i++) {
//             std::string acc;
//             int64_t bal;
//             uint64_t nonce;
//             in >> acc >> bal >> nonce;
//             _accounts[acc] = {bal, nonce};
//         }
//         in.close();

//         // Load Pending Transactions for 2PC
//         _pending_2pc_txs.clear();
//         std::string pending_path = reader->get_path() + "/pending.bin";
//         std::ifstream pin(pending_path, std::ios::binary);
//         if (pin) {
//             uint64_t p_size;
//             if (pin.read((char*)&p_size, sizeof(p_size))) {
//                 for (uint64_t i = 0; i < p_size; ++i) {
//                      uint64_t d_size;
//                      pin.read((char*)&d_size, sizeof(d_size));
//                      std::string tx_data(d_size, 0);
//                      pin.read(&tx_data[0], d_size);
//                      transaction::Transaction tx;
//                      tx.ParseFromString(tx_data);
//                      _pending_2pc_txs[tx.tx_id()] = tx;
//                 }
//             }
//         }

//         // Load committed txs
//         _committed_txs.clear();
//         std::string committed_path = reader->get_path() + "/committed.bin";
//         std::ifstream cin(committed_path, std::ios::binary);
//         if (cin) {
//             uint64_t c_size;
//             if (cin.read((char*)&c_size, sizeof(c_size))) {
//                 for (uint64_t i = 0; i < c_size; ++i) {
//                     uint64_t tx_len;
//                     cin.read((char*)&tx_len, sizeof(tx_len));
//                     std::string tx_id(tx_len, 0);
//                     cin.read(&tx_id[0], tx_len);
//                     uint64_t ts;
//                     cin.read((char*)&ts, sizeof(ts));
//                     _committed_txs[tx_id] = ts;
//                 }
//             }
//         }

//         return 0;
//     }

//     void on_leader_start(int64_t term) {
//         _leader_term.store(term, std::memory_order_release);
//     }

//     void on_leader_stop(const butil::Status& status) {
//         _leader_term.store(-1, std::memory_order_release);
//     }

//     void on_shutdown() {
//     }

//     void on_error(const ::braft::Error& e) {
//     }

//     void on_configuration_committed(const ::braft::Configuration& conf) {
//     }

//     void add_to_mempool(const Transaction& tx) {
//         std::string data;
//         tx.SerializeToString(&data);
//         _node->block_producer()->add_tx(data);
//     }

//     void add_prepare_request(const PrepareRequest& req) {
//         std::string data;
//         req.SerializeToString(&data);
//         _node->block_producer()->add_prepare(data);
//     }
//     void add_commit_request(const CommitRequest& req) {
//         std::string data;
//         req.SerializeToString(&data);
//         _node->block_producer()->add_commit(data);
//     }
//     void add_abort_request(const AbortRequest& req) {
//         std::string data;
//         req.SerializeToString(&data);
//         _node->block_producer()->add_abort(data);
//     }

//     // --- NEW: Pending Request Management ---
//     void register_pending_tx(const std::string& tx_id, SubmitTxResponse* resp, google::protobuf::Closure* done) {
//         std::unique_lock<std::mutex> lock(_mutex);
//         _pending_client_requests[tx_id] = {resp, done, butil::gettimeofday_us()};
//     }
//     // ---------------------------------------

//     AccountState get_account_state(const std::string& acc) {
//         std::unique_lock<std::mutex> lock(_mutex);
//         return _accounts[acc];
//     }

//     bool is_leader() const { return _leader_term.load(std::memory_order_acquire) > 0; }
// private:
//     void process_block(const Block& block) {
//         DECLARE_bool(cpu_heavy);
//         DECLARE_int32(cpu_heavy_iters);
//         std::unique_lock<std::mutex> lock(_mutex);
//         _block_height.store(block.header().height());

//         for (const auto& req : block.prepares()) {
//             LOG(INFO) << "  [2PC] Prepare " << req.tx_id() << " from " << req.coordinator_shard();
//             _pending_2pc_txs[req.tx_id()] = req.tx();
//         }

//         for (const auto& req : block.commits()) {
//             if (_pending_2pc_txs.count(req.tx_id())) {
//                 Transaction tx = _pending_2pc_txs[req.tx_id()];
//                 _accounts[tx.receiver()].balance += tx.amount();
//                 _pending_2pc_txs.erase(req.tx_id());
//                 // Mark as committed to handle duplicates
//                 _committed_txs[req.tx_id()] = butil::gettimeofday_us();
                
//                 LOG(INFO) << "  [2PC] Commit " << req.tx_id() << ". Credited " << tx.amount() << " to " << tx.receiver() << ". New Balance: " << _accounts[tx.receiver()].balance;
//             } else if (_committed_txs.count(req.tx_id())) {
//                 LOG(INFO) << "  [2PC] Duplicate commit ignored: " << req.tx_id();
//             } else {
//                 LOG(WARNING) << "  [2PC] Commit failed: Tx " << req.tx_id() << " not found in pending.";
//             }
//         }

//         // Cleanup old committed txs (keep for 60s)
//         uint64_t now = butil::gettimeofday_us();
//         for (auto it = _committed_txs.begin(); it != _committed_txs.end(); ) {
//             if (now - it->second > 60000000) { 
//                 it = _committed_txs.erase(it);
//             } else {
//                 ++it;
//             }
//         }

//         for (const auto& req : block.aborts()) {
//             if (_pending_2pc_txs.count(req.tx_id())) {
//                 _pending_2pc_txs.erase(req.tx_id());
//                 LOG(INFO) << "  [2PC] Abort " << req.tx_id();
//             }
//         }

//         for (const auto& tx : block.txs()) {
//             uint64_t start_time = butil::gettimeofday_us();

//             // ---- WL3: DoNothing -----------------------------------------
//             // NOP transactions: skip all execution, only Raft commit counted.
//             // This isolates pure consensus layer cost.
//             if (tx.sender() == "__nop__") {
//                 g_commit_latency << 1;
//                 continue;
//             }

//             // ---- WL5: CPUHeavy ------------------------------------------
//             // Simulate computation-intensive execution (e.g. WASM/EVM contract).
//             // SHA256 chain: each iteration feeds previous hash as input.
//             if (FLAGS_cpu_heavy) {
//                 unsigned char hash[SHA256_DIGEST_LENGTH];
//                 std::string payload = tx.sender() + tx.receiver() +
//                                       std::to_string(tx.amount());
//                 for (int ci = 0; ci < FLAGS_cpu_heavy_iters; ++ci) {
//                     SHA256(reinterpret_cast<const unsigned char*>(payload.c_str()),
//                            payload.size(), hash);
//                     payload.assign(reinterpret_cast<char*>(hash), SHA256_DIGEST_LENGTH);
//                 }
//             }

//             // ---- Balance check ------------------------------------------
//             // WL1 WriteCheck (nonce==999): allow overdraft to simulate check writing.
//             // All other workloads: enforce non-negative balance.
//             bool allow_overdraft = (tx.nonce() == 999);
//             if (!allow_overdraft && _accounts[tx.sender()].balance < tx.amount()) {
//                 LOG(WARNING) << "  [Tx] Failed: Insufficient funds " << tx.sender();
//                 continue;
//             }

//             if (tx.has_start_timestamp_us()) {
//                 int64_t current_time = butil::gettimeofday_us();
//                 int64_t latency = current_time - tx.start_timestamp_us();
                
//                 LOG(INFO) << "[E2E-Latency] TxId=" << tx.tx_id() 
//                         << " Latency=" << latency << "us"
//                         << " (Wait=" << (latency / 1000.0) << "ms)";
//             }
            
//             _accounts[tx.sender()].balance -= tx.amount();

//             if (tx.receiver_shard() == FLAGS_group) {
//                 _accounts[tx.receiver()].balance += tx.amount();
//                 LOG(INFO) << "  [Tx] Intra-shard transfer " << tx.amount() 
//                           << " from " << tx.sender() << " to " << tx.receiver();
//             } else {
//                 LOG(INFO) << "  [Tx] Cross-shard transfer " << tx.amount() 
//                           << " from " << tx.sender() << " to " << tx.receiver() 
//                           << " on shard " << tx.receiver_shard() << ". Starting 2PC.";
//                 std::string tx_data;
//                 tx.SerializeToString(&tx_data);
//                 std::string target_conf = FLAGS_peer_conf; 
//                 if (_shard_confs.count(tx.receiver_shard())) { 
//                     target_conf = _shard_confs[tx.receiver_shard()]; 
//                 } 
//                 _node->transaction_coordinator()->start(tx.tx_id(), tx_data, tx.receiver_shard(), target_conf);
//             }

//             // --- NEW: Notify Client ---
//             if (_pending_client_requests.count(tx.tx_id())) {
//                 PendingRequest& req = _pending_client_requests[tx.tx_id()];
//                 req.response->set_success(true);
//                 req.done->Run();
//                 uint64_t latency = butil::gettimeofday_us() - req.start_time_us;
//                 g_server_latency << latency;
//                 _pending_client_requests.erase(tx.tx_id());
//             }
//             // --------------------------

//             uint64_t end_time = butil::gettimeofday_us();
//             g_commit_latency << (end_time - start_time);
//         }
//     }

//     void on_prepare(const braft::PrepareRequest& request, braft::PrepareResponse* response, google::protobuf::Closure* done) override {
//         brpc::ClosureGuard done_guard(done);
//         if (!is_leader()) {
//             response->set_vote(false);
//             response->set_message("Not leader");
//             return;
//         }
//         transaction::PrepareRequest app_req;
//         app_req.set_tx_id(request.tx_id());
//         app_req.set_coordinator_shard(request.coordinator_shard());
//         transaction::Transaction tx;
//         if (tx.ParseFromString(request.tx_data())) {
//             {
//                 std::unique_lock<std::mutex> lock(_mutex);
//                 if (_accounts.find(tx.receiver()) == _accounts.end()) {
//                     LOG(WARNING) << "[2PC-Prepare-Fail] Receiver account not found: " << tx.receiver() 
//                                  << " for Tx: " << request.tx_id();
//                     response->set_vote(false);
//                     response->set_message("Receiver account not found");
//                     return;
//                 }
//             }
//             *app_req.mutable_tx() = tx;
//             add_prepare_request(app_req);
//             response->set_vote(true);
//         } else {
//             LOG(WARNING) << "[2PC-Prepare-Fail] Parse error for Tx: " << request.tx_id();
//             response->set_vote(false);
//             response->set_message("Failed to parse transaction data");
//         }
//     }

//     void on_commit(const braft::CommitRequest& request, braft::CommitResponse* response, google::protobuf::Closure* done) override {
//         brpc::ClosureGuard done_guard(done);
//         if (!is_leader()) {
//             response->set_success(false);
//             return;
//         }
//         transaction::CommitRequest app_req;
//         app_req.set_tx_id(request.tx_id());
//         add_commit_request(app_req);
//         response->set_success(true);
//     }

//     void on_abort(const braft::AbortRequest& request, braft::AbortResponse* response, google::protobuf::Closure* done) override {
//         brpc::ClosureGuard done_guard(done);
//         if (!is_leader()) {
//             response->set_success(false);
//             return;
//         }
//         transaction::AbortRequest app_req;
//         app_req.set_tx_id(request.tx_id());
//         add_abort_request(app_req);
//         response->set_success(true);
//     }

//     friend class BlockchainServiceImpl;
//     private:
//     braft::Node* _node;
//     std::atomic<int64_t> _leader_term;
//     std::atomic<int64_t> _block_height;
    
//     std::mutex _mutex;
//     std::map<std::string, AccountState> _accounts;
//     std::map<std::string, Transaction> _pending_2pc_txs;
//     std::map<std::string, std::string> _shard_confs;
//     // --- NEW: Pending Map ---
//     std::map<std::string, PendingRequest> _pending_client_requests;
//     std::map<std::string, uint64_t> _committed_txs;
//     // ------------------------
// };

// class BlockchainServiceImpl : public BlockchainService {
// public:
//     explicit BlockchainServiceImpl(BlockchainStateMachine* fsm) : _fsm(fsm) {}

//     void SubmitTx(google::protobuf::RpcController* controller,
//                   const SubmitTxRequest* request,
//                   SubmitTxResponse* response,
//                   google::protobuf::Closure* done) {
//         g_input_tx_adder << 1;
//         // --- MODIFIED: Removed ClosureGuard ---
//         // brpc::ClosureGuard done_guard(done);
//         // ------------------------------------
//         LOG(INFO) << "SubmitTx called for " << request->tx().tx_id();
//         // uint64_t start_time = butil::gettimeofday_us();
//         if (!_fsm->is_leader()) {
//             // --- NEW: Handle Done ---
//             brpc::ClosureGuard done_guard(done);
//             // ------------------------
//             response->set_success(false);
//             response->set_message("Not leader");
//             return;
//         }
        
//         // --- MODIFIED: Register + No Immediate Reply ---
//         _fsm->register_pending_tx(request->tx().tx_id(), response, done);
//         _fsm->add_to_mempool(request->tx());
//         // response->set_success(true);
//         // -----------------------------------------------
//     }

//     void Prepare(google::protobuf::RpcController* controller,
//                  const PrepareRequest* request,
//                  PrepareResponse* response,
//                  google::protobuf::Closure* done) {
//         brpc::ClosureGuard done_guard(done);
//         if (!_fsm->is_leader()) {
//             response->set_vote(false);
//             response->set_message("Not leader");
//             return;
//         }
//         _fsm->add_prepare_request(*request);
//         response->set_vote(true);
//     }

//     void Commit(google::protobuf::RpcController* controller,
//                 const CommitRequest* request,
//                 CommitResponse* response,
//                 google::protobuf::Closure* done) {
//         brpc::ClosureGuard done_guard(done);
//         if (!_fsm->is_leader()) {
//             response->set_success(false);
//             return;
//         }
//         _fsm->add_commit_request(*request);
//         response->set_success(true);
//     }

//     void Abort(google::protobuf::RpcController* controller,
//                const AbortRequest* request,
//                AbortResponse* response,
//                google::protobuf::Closure* done) {
//         brpc::ClosureGuard done_guard(done);
//         if (!_fsm->is_leader()) {
//             response->set_success(false);
//             return;
//         }
//         _fsm->add_abort_request(*request);
//         response->set_success(true);
//     }
    
//     void QueryAccount(google::protobuf::RpcController* controller,
//                       const AccountQueryRequest* request,
//                       AccountQueryResponse* response,
//                       google::protobuf::Closure* done) {
//         brpc::ClosureGuard done_guard(done);
//         auto state = _fsm->get_account_state(request->account());
//         response->set_balance(state.balance);
//         response->set_nonce(state.nonce);
//     }

//     void StoreChunk(google::protobuf::RpcController* controller,
//                     const StoreChunkRequest* request,
//                     StoreChunkResponse* response,
//                     google::protobuf::Closure* done) {
//         brpc::ClosureGuard done_guard(done);
//         _fsm->_node->ec_manager()->store_chunk(request->block_height(), request->chunk_index(), request->chunk_data());
//         response->set_success(true);
//     }

//     void GetChunk(google::protobuf::RpcController* controller,
//                   const GetChunkRequest* request,
//                   GetChunkResponse* response,
//                   google::protobuf::Closure* done) {
//         brpc::ClosureGuard done_guard(done);
//         std::string data = _fsm->_node->ec_manager()->get_chunk(request->block_height(), request->chunk_index());
//         if (!data.empty()) {
//             response->set_success(true);
//             response->set_chunk_data(data);
//         } else {
//             response->set_success(false);
//             response->set_message("Chunk not found");
//         }
//     }

// private:
//     BlockchainStateMachine* _fsm;
// };

// } // namespace transaction

// static void* print_stats_thread(void* arg) { 
//     while (!brpc::IsAskedToQuit()) { 
//         bthread_usleep(1000000L); 
//         int64_t qps_in = g_input_tx_qps.get_value(1);
//         int64_t qps_proc = g_server_latency.qps(1);
//         int64_t qps_commit = g_commit_latency.qps(1);
        
//         if (qps_in > 0 || qps_proc > 0 || qps_commit > 0) { 
//             std::cerr << "[STATS] In-QPS=" << qps_in 
//                       << " | Out-QPS=" << qps_proc
//                       << " | Commit-TPS=" << qps_commit
//                       << " | Client-Latency=" << g_server_latency.latency(1) << "us"
//                       << " | Avg-Commit-Latency=" << g_commit_latency.latency(1) << "us"
//                       << std::endl;
//         } 
//     } 
//     return NULL; 
// }

// int main(int argc, char* argv[]) {
//     google::ParseCommandLineFlags(&argc, &argv, true);
//     google::InitGoogleLogging(argv[0]);
//     FLAGS_logtostderr = true;
//     butil::AtExitManager exit_manager;
//     g_server_latency.expose("custom_latency");
//     brpc::Server server;
//     transaction::BlockchainStateMachine fsm;
//     transaction::BlockchainServiceImpl service(&fsm);

//     if (server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
//         return -1;
//     }

//     std::string ip_str = FLAGS_ip;
//     butil::EndPoint point;
//     int ret = -1;
//     if (!ip_str.empty() && ip_str.front() == '[') {
//          std::string buf = ip_str + ":" + std::to_string(FLAGS_port);
//          ret = butil::str2endpoint(buf.c_str(), &point);
//     } else {
//          ret = butil::str2endpoint(ip_str.c_str(), FLAGS_port, &point);
//     }
    
//     if (ret != 0) {
//         LOG(ERROR) << "Bad IP: " << FLAGS_ip;
//         return -1;
//     }
//         if (braft::add_service(&server, point) != 0) {
//         LOG(ERROR) << "Fail to add raft service";
//         return -1;
//     }

//     brpc::ServerOptions options;
//     options.max_concurrency = 0;
//     if (server.Start(point, &options) != 0) {
//         LOG(ERROR) << "Fail to start Server";
//         return -1;
//     }

//     braft::Node node(FLAGS_group, braft::PeerId(point));
//     braft::NodeOptions node_options;
//     if (node_options.initial_conf.parse_from(FLAGS_conf) != 0) {
//         LOG(ERROR) << "Fail to parse configuration `" << FLAGS_conf << "'";
//         return -1;
//     }
//     node_options.election_timeout_ms = FLAGS_election_timeout_ms;
//     node_options.fsm = &fsm;
//     node_options.node_owns_fsm = false;
//     std::string prefix = "local://" + FLAGS_data_path;
//     node_options.log_uri = prefix + "/log";
//     node_options.raft_meta_uri = prefix + "/raft_meta";
//     node_options.snapshot_uri = prefix + "/snapshot";
//     node_options.disable_cli = FLAGS_disable_cli;
//     node_options.snapshot_interval_s = FLAGS_snapshot_interval;
//     node_options.ec_k = FLAGS_EC_K;
//     node_options.ec_m = FLAGS_EC_M;
//     node_options.block_interval = FLAGS_block_interval;
//     node_options.enable_ec = FLAGS_enable_ec;
//     node_options.all_conf = FLAGS_all_conf;
//     node_options.max_items_per_block = FLAGS_max_items_per_block;

//     if (node.init(node_options) != 0) {
//         LOG(ERROR) << "Fail to init raft node";
//         return -1;
//     }

//     fsm.init(&node);
//     bthread_t tid;
//     bthread_start_background(&tid, NULL, print_stats_thread, NULL);

//     LOG(INFO) << "Blockchain Shard " << FLAGS_group << " started.";
//     server.RunUntilAskedToQuit();
//     node.shutdown(NULL);
//     node.join();
//     return 0;
// }
