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
#include "transaction.pb.h"
#include "ec_helper.h"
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
DEFINE_int32(snapshot_interval, 30, "Interval between each snapshot");
DEFINE_string(conf, "", "Initial configuration of the replication group");
DEFINE_string(data_path, "./data", "Path of data stored on");
DEFINE_string(group, "Shard1", "Id of the replication group");
DEFINE_string(peer_conf, "", "Configuration of the peer shard");
DEFINE_int32(block_interval_ms, 2000, "Block production interval");
DEFINE_int32(EC_K, 2, "Erasure Coding K parameter");
DEFINE_int32(EC_M, 1, "Erasure Coding M parameter");

namespace transaction {

// --- State Machine ---

class BlockchainStateMachine : public braft::StateMachine {
public:
    struct AccountState {
        int64_t balance;
        uint64_t nonce;
    };

    BlockchainStateMachine() 
        : _node(NULL)
        , _leader_term(-1)
        , _block_height(0)
        , _running(false)
        , _ec(new ErasureCoder(FLAGS_EC_K, FLAGS_EC_M))
    {
        // Initial money for testing
        _accounts["A"].balance = 10000;
        _accounts["B"].balance = 10000;
    }
    
    virtual ~BlockchainStateMachine() {
        delete _ec;
        _running = false;
        if (_block_timer_tid != 0) {
            bthread_stop(_block_timer_tid);
            bthread_join(_block_timer_tid, NULL);
        }
    }

    void init(braft::Node* node) {
        _node = node;
        _running = true;

        // Initialize all peers list
        std::vector<std::string> peers;
        // Parse FLAGS_conf
        std::string conf_str = FLAGS_conf;
        size_t pos = 0;
        while ((pos = conf_str.find(",")) != std::string::npos) {
            peers.push_back(conf_str.substr(0, pos)); //extract one peer
            conf_str.erase(0, pos + 1); //delete processed part(including comma)
        }
        peers.push_back(conf_str); //last peer
        
        for (const auto& p : peers) {
            if (p.empty()) continue;
            std::string peer_str = p;
            braft::PeerId peer;
            if (peer.parse(peer_str) == 0) { //built-in parse
                _all_peers.push_back(peer);
            } else {
                LOG(WARNING) << "Invalid peer string: " << peer_str;
            }
        }
        // Sort to ensure deterministic order across all nodes
        std::sort(_all_peers.begin(), _all_peers.end());
        
        LOG(INFO) << "Initialized EC with " << _all_peers.size() << " peers.";
        //start block producer thread in background
        bthread_start_background(&_block_timer_tid, NULL, block_producer_thread, this);
    }

    // --- Raft StateMachine Impl ---
    // Refer to raft.h for details of these virtual functions.

    void on_apply(braft::Iterator& iter) {
        for (; iter.valid(); iter.next()) {
            Block block;
            butil::IOBufAsZeroCopyInputStream wrapper(iter.data());
            if (block.ParseFromZeroCopyStream(&wrapper)) {
                process_block(block);
            }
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
        LOG(INFO) << "Leader start at term " << term;
    }

    void on_leader_stop(const butil::Status& status) {
        _leader_term.store(-1, std::memory_order_release);
        LOG(INFO) << "Leader stop";
    }

    void on_shutdown() {
        LOG(INFO) << "This node is down";
    }

    void on_error(const ::braft::Error& e) {
        LOG(ERROR) << "Met raft error " << e;
    }

    void on_configuration_committed(const ::braft::Configuration& conf) {
        LOG(INFO) << "Configuration committed: " << conf;
    }

    // --- Logic ---

    void add_to_mempool(const Transaction& tx) {
        std::unique_lock<std::mutex> lock(_pool_mutex);
        _mempool.push_back(tx);
    }

    void add_incoming_receipt(const Receipt& r) {
        std::unique_lock<std::mutex> lock(_pool_mutex);
        _incoming_receipt_pool.push_back(r);
    }

    AccountState get_account_state(const std::string& acc) {
        std::unique_lock<std::mutex> lock(_mutex);
        return _accounts[acc];
    }

    bool is_leader() const { return _leader_term.load(std::memory_order_acquire) > 0; }

private:
    void process_block(const Block& block) {
        std::unique_lock<std::mutex> lock(_mutex);
        _block_height.store(block.header().height());
        
        LOG(INFO) << "Processing Block Height: " << _block_height 
                  << " Txs: " << block.txs_size() 
                  << " InReceipts: " << block.incoming_receipts_size();

        // 1. Process Incoming Receipts (Credit)
        for (const auto& receipt : block.incoming_receipts()) {
            _accounts[receipt.receiver()].balance += receipt.amount();
            LOG(INFO) << "  [Receipt] Credit " << receipt.amount() << " to " << receipt.receiver() 
                      << " from " << receipt.from_shard();
        }

        // 2. Process Transactions
        for (const auto& tx : block.txs()) {
            // Check nonce
            if (tx.nonce() != _accounts[tx.sender()].nonce) {
                LOG(WARNING) << "  [Tx] Failed: Invalid nonce " << tx.sender() << " Expected: " << _accounts[tx.sender()].nonce << " Got: " << tx.nonce();
                continue;
            }

            // Check balance
            if (_accounts[tx.sender()].balance < tx.amount()) {
                LOG(WARNING) << "  [Tx] Failed: Insufficient funds " << tx.sender();
                continue;
            }
            
            _accounts[tx.sender()].balance -= tx.amount();
            _accounts[tx.sender()].nonce++;

            if (tx.receiver_shard() == FLAGS_group) {
                // Intra-shard
                _accounts[tx.receiver()].balance += tx.amount();
                LOG(INFO) << "  [Tx] Intra-shard transfer " << tx.amount() 
                          << " from " << tx.sender() << " to " << tx.receiver();
            } else {
                // Cross-shard
                LOG(INFO) << "  [Tx] Cross-shard transfer " << tx.amount() 
                          << " from " << tx.sender() << " to " << tx.receiver() 
                          << " on shard " << tx.receiver_shard();
            }
        }
    }

    static void* block_producer_thread(void* arg) {
        BlockchainStateMachine* fsm = (BlockchainStateMachine*)arg;
        while (fsm->_running) {
            bthread_usleep(FLAGS_block_interval_ms * 1000); //block pulling interval
            if (fsm->is_leader()) {
                fsm->produce_block();
            }
        }
        return NULL;
    }

    struct DistributeArgs {
        BlockchainStateMachine* fsm;
        int64_t height;
        std::vector<std::string> chunks;
    };

    // start chunk distribution in a separate background thread
    static void* distribute_chunks_thread(void* arg) { 
        DistributeArgs* args = (DistributeArgs*)arg;
        args->fsm->distribute_chunks(args->height, args->chunks);
        delete args;
        return NULL;
    }

    void distribute_chunks(int64_t height, const std::vector<std::string>& chunks) {
        int success_count = 0; 
        
        for (size_t i = 0; i < chunks.size() && i < _all_peers.size(); ++i) {
             brpc::Channel channel;
             if (channel.Init(_all_peers[i].addr, NULL) != 0) {
                 LOG(WARNING) << "Fail to init channel to " << _all_peers[i];
                 continue;
             }
             transaction::BlockchainService_Stub stub(&channel);
             brpc::Controller cntl;
             transaction::StoreChunkRequest request;
             request.set_block_height(height);
             request.set_chunk_index(i);
             request.set_chunk_data(chunks[i]);
             request.set_source_shard(FLAGS_group);
             
             transaction::StoreChunkResponse response;
             stub.StoreChunk(&cntl, &request, &response, NULL);
             
             if (!cntl.Failed() && response.success()) {
                 success_count++;
             } else {
                 LOG(WARNING) << "Failed to store chunk " << i << " to " << _all_peers[i] << ": " << cntl.ErrorText();
             }
        }
        
        if (success_count >= FLAGS_EC_K) {
             LOG(INFO) << "EC Distribution Complete for height " << height << ". ACKs: " << success_count;
             verify_reconstruction(height, chunks);
        } else {
             LOG(WARNING) << "EC Distribution Failed for height " << height << ". ACKs: " << success_count;
        }
    }

    void verify_reconstruction(int64_t height, const std::vector<std::string>& original_chunks) {
        std::vector<std::string> fetched_chunks;
        std::vector<int> fetched_indices;
        
        for (size_t i = 0; i < _all_peers.size(); ++i) {
             brpc::Channel channel;
             if (channel.Init(_all_peers[i].addr, NULL) != 0) continue;
             
             transaction::BlockchainService_Stub stub(&channel);
             brpc::Controller cntl;
             transaction::GetChunkRequest request;
             request.set_block_height(height);
             request.set_chunk_index(i);
             
             transaction::GetChunkResponse response;
             stub.GetChunk(&cntl, &request, &response, NULL);
             
             if (!cntl.Failed() && response.success()) {
                 fetched_chunks.push_back(response.chunk_data());
                 fetched_indices.push_back(i);
                 if (fetched_chunks.size() >= FLAGS_EC_K) break;
             }
        }
        
        if (fetched_chunks.size() >= FLAGS_EC_K) {
            std::string decoded_data;
            int chunk_size = original_chunks[0].size();
            if (_ec->decode(fetched_chunks, fetched_indices, chunk_size, decoded_data)) {
                // Construct expected data (concatenation of first K original chunks)
                std::string expected_data;
                for(int i=0; i<FLAGS_EC_K; ++i) expected_data += original_chunks[i];
                
                if (decoded_data == expected_data) {
                    LOG(INFO) << "EC Verification Success: Decoded data matches original for height " << height;
                } else {
                    LOG(ERROR) << "EC Verification Failed: Data mismatch for height " << height;
                }
            } else {
                LOG(ERROR) << "EC Verification Failed: Decode error for height " << height;
            }
        } else {
            LOG(ERROR) << "EC Verification Failed: Not enough chunks (" << fetched_chunks.size() << "/" << FLAGS_EC_K << ") for height " << height;
        }
    }

    void produce_block() {
        Block block;
        std::vector<Transaction> txs_to_process;
        std::vector<Receipt> receipts_to_process;

        {
            std::unique_lock<std::mutex> lock(_pool_mutex);
            // read txs and receipts from mempool
            txs_to_process.insert(txs_to_process.end(), _mempool.begin(), _mempool.end());
            _mempool.clear();
            receipts_to_process.insert(receipts_to_process.end(), _incoming_receipt_pool.begin(), _incoming_receipt_pool.end());
            _incoming_receipt_pool.clear();
        }

        if (txs_to_process.empty() && receipts_to_process.empty()) {
            return; 
        }

        for (const auto& r : receipts_to_process) {
            *block.add_incoming_receipts() = r;
        }

        for (const auto& tx : txs_to_process) {
            *block.add_txs() = tx;
            // generate outgoing receipt if cross-shard
            if (tx.receiver_shard() != FLAGS_group) {
                Receipt* r = block.add_outgoing_receipts();
                r->set_tx_id(tx.tx_id());
                r->set_sender(tx.sender());
                r->set_receiver(tx.receiver());
                r->set_amount(tx.amount());
                r->set_from_shard(FLAGS_group);
                r->set_to_shard(tx.receiver_shard());
                r->set_status(true);
            }
        }

        block.mutable_header()->set_height(_block_height.load() + 1);
        block.mutable_header()->set_timestamp(butil::gettimeofday_us());
        block.mutable_header()->set_tx_root("root"); 
        block.mutable_header()->set_state_root("root");
        block.mutable_header()->set_receipt_root("root");
        block.mutable_header()->set_parent_hash("hash");

        butil::IOBuf data;
        butil::IOBufAsZeroCopyOutputStream wrapper(&data);
        // serialize block for erasure coding and raft apply
        if (!block.SerializeToZeroCopyStream(&wrapper)) {
            LOG(ERROR) << "Fail to serialize block";
            return;
        }

        // --- EC Logic ---
        std::string block_str = data.to_string();
        std::vector<std::string> chunks;
        //distribute chunks in background thread
        if (_ec->encode(block_str, chunks)) {
             LOG(INFO) << "EC Encoded block height " << block.header().height() << " into " << chunks.size() << " chunks";
             
             DistributeArgs* args = new DistributeArgs{this, block.header().height(), chunks};
             bthread_t tid;
             bthread_start_background(&tid, NULL, distribute_chunks_thread, args);
        }
        // ----------------

        //commit block via raft
        braft::Task task;
        task.data = &data;
        task.done = new BlockCommitClosure(this, block);
        _node->apply(task);
    }

    class BlockCommitClosure : public braft::Closure {
    public:
        BlockCommitClosure(BlockchainStateMachine* fsm, const Block& block) 
            : _fsm(fsm), _block(block) {}
        
        void Run() {
            if (status().ok()) {
                _fsm->post_commit_actions(_block);
            } else {
                LOG(WARNING) << "Block commit failed: " << status();
                _fsm->on_block_commit_failed(_block);
            }
            delete this;
        }
    private:
        BlockchainStateMachine* _fsm;
        Block _block;
    };

    struct SendReceiptArgs {
        BlockchainStateMachine* fsm;
        std::string target_shard;
        PushReceiptRequest req;
    };

    static void* send_receipts_thread(void* arg) {
        SendReceiptArgs* args = (SendReceiptArgs*)arg;
        args->fsm->send_receipts_with_retry(args->target_shard, args->req);
        delete args;
        return NULL;
    }

    void post_commit_actions(const Block& block) {
        LOG(INFO) << "Post commit actions. Outgoing receipts: " << block.outgoing_receipts_size();
        //group receipts by target shard
        std::map<std::string, PushReceiptRequest> requests;
        for (const auto& r : block.outgoing_receipts()) {
            *requests[r.to_shard()].add_receipts() = r;
        }

        for (auto& kv : requests) {
            std::string target_shard = kv.first;
            LOG(INFO) << "Sending receipts to shard: " << target_shard;
            PushReceiptRequest& req = kv.second;
            req.set_source_block_height(block.header().height());
            req.set_source_shard(FLAGS_group);
            
            SendReceiptArgs* args = new SendReceiptArgs{this, target_shard, req};
            bthread_t tid;
            //send receipts in background thread with retry logic
            if (bthread_start_background(&tid, NULL, send_receipts_thread, args) != 0) {
                LOG(ERROR) << "Fail to start send_receipts_thread";
                delete args;
            }
        }
    }

    void send_receipts_with_retry(std::string target_shard, PushReceiptRequest req) {
        while (true) {
            braft::PeerId leader;
            if (braft::rtb::select_leader(target_shard, &leader) != 0) {
                LOG(WARNING) << "Could not find leader for shard " << target_shard << ", refreshing...";
                braft::rtb::update_configuration(target_shard, FLAGS_peer_conf);
                braft::rtb::refresh_leader(target_shard, 1000);
                bthread_usleep(1000000);
                continue;
            }
            
            brpc::Channel channel;
            if (channel.Init(leader.addr, NULL) != 0) {
                LOG(ERROR) << "Fail to init channel to " << leader;
                bthread_usleep(1000000);
                continue;
            }
            
            transaction::BlockchainService_Stub stub(&channel);
            brpc::Controller cntl;
            // Set timeout for RPC
            cntl.set_timeout_ms(2000);
            transaction::PushReceiptResponse response;
            stub.PushReceipts(&cntl, &req, &response, NULL);
            
            if (!cntl.Failed()) {
                // in case of not leader(re-selected), response.success() will be false
                if (response.success()) {
                    LOG(INFO) << "Successfully pushed receipts to " << target_shard << " (Leader: " << leader << ")";
                    break;
                } else {
                    LOG(WARNING) << "PushReceipts returned success=false from " << leader << " (Not Leader?)";
                    braft::rtb::refresh_leader(target_shard, 1000);
                    bthread_usleep(1000000);
                }
            } else {
                LOG(WARNING) << "Failed to push receipts to " << target_shard << " (Leader: " << leader << "): " << cntl.ErrorText();
                bthread_usleep(1000000);
            }
        }
    }

    void on_block_commit_failed(const Block& block) {
        LOG(WARNING) << "Block commit failed for height " << block.header().height() << ". Re-adding " 
                     << block.txs_size() << " txs and " << block.incoming_receipts_size() << " receipts to pool.";
        
        std::unique_lock<std::mutex> lock(_pool_mutex);
        // Re-add transactions to the front (preserve order)
        for (auto it = block.txs().rbegin(); it != block.txs().rend(); ++it) {
            _mempool.push_front(*it);
        }
        
        // Re-add receipts
        for (auto it = block.incoming_receipts().rbegin(); it != block.incoming_receipts().rend(); ++it) {
            _incoming_receipt_pool.push_front(*it);
        }
    }

    private:
    void store_chunk(int64_t height, int index, const std::string& data) {
        std::unique_lock<std::mutex> lock(_chunk_mutex);
        _chunks_storage[height][index] = data;
        LOG(INFO) << "Stored chunk " << index << " for height " << height << " size " << data.size();
    }

    public:
    std::string get_chunk(int64_t height, int index) {
        std::unique_lock<std::mutex> lock(_chunk_mutex);
        if (_chunks_storage.count(height) && _chunks_storage[height].count(index)) {
            return _chunks_storage[height][index];
        }
        return "";
    }

    friend class BlockchainServiceImpl;
    private:
    braft::Node* _node;
    std::atomic<int64_t> _leader_term;
    std::atomic<int64_t> _block_height;
    std::atomic<bool> _running;
    bthread_t _block_timer_tid;

    std::mutex _mutex;
    std::map<std::string, AccountState> _accounts;

    std::mutex _pool_mutex;
    std::deque<Transaction> _mempool;
    std::deque<Receipt> _incoming_receipt_pool;

    ErasureCoder* _ec;
    std::vector<braft::PeerId> _all_peers;
    std::mutex _chunk_mutex;
    std::map<int64_t, std::map<int, std::string>> _chunks_storage;
};

class BlockchainServiceImpl : public BlockchainService {
public:
    explicit BlockchainServiceImpl(BlockchainStateMachine* fsm) : _fsm(fsm) {}

    void SubmitTx(google::protobuf::RpcController* controller,
                  const SubmitTxRequest* request,
                  SubmitTxResponse* response,
                  google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->is_leader()) {
            response->set_success(false);
            response->set_message("Not leader");
            return;
        }
        
        // Validate Nonce
        auto state = _fsm->get_account_state(request->tx().sender());
        if (request->tx().nonce() != state.nonce) {
            response->set_success(false);
            response->set_message("Invalid nonce. Expected: " + std::to_string(state.nonce));
            return;
        }

        _fsm->add_to_mempool(request->tx());
        response->set_success(true);
    }

    void PushReceipts(google::protobuf::RpcController* controller,
                      const PushReceiptRequest* request,
                      PushReceiptResponse* response,
                      google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        if (!_fsm->is_leader()) {
            response->set_success(false);
            response->set_message("Not leader");
            return;
        }
        for (const auto& r : request->receipts()) {
            _fsm->add_incoming_receipt(r);
        }
        LOG(INFO) << "Received " << request->receipts_size() << " receipts from " << request->source_shard();
        response->set_success(true);
    }
    
    void QueryAccount(google::protobuf::RpcController* controller,
                      const AccountQueryRequest* request,
                      AccountQueryResponse* response,
                      google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        auto state = _fsm->get_account_state(request->account());
        response->set_balance(state.balance);
        response->set_nonce(state.nonce);
    }

    void StoreChunk(google::protobuf::RpcController* controller,
                    const StoreChunkRequest* request,
                    StoreChunkResponse* response,
                    google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        _fsm->store_chunk(request->block_height(), request->chunk_index(), request->chunk_data());
        response->set_success(true);
    }

    void GetChunk(google::protobuf::RpcController* controller,
                  const GetChunkRequest* request,
                  GetChunkResponse* response,
                  google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        std::string data = _fsm->get_chunk(request->block_height(), request->chunk_index());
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

int main(int argc, char* argv[]) {
    google::ParseCommandLineFlags(&argc, &argv, true);
    butil::AtExitManager exit_manager;

    brpc::Server server;
    transaction::BlockchainStateMachine fsm;
    transaction::BlockchainServiceImpl service(&fsm);

    if (server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    if (braft::add_service(&server, FLAGS_port) != 0) {
        LOG(ERROR) << "Fail to add raft service";
        return -1;
    }

    if (server.Start(FLAGS_port, NULL) != 0) {
        LOG(ERROR) << "Fail to start server";
        return -1;
    }

    braft::NodeOptions node_options;
    if (node_options.initial_conf.parse_from(FLAGS_conf) != 0) {
        LOG(ERROR) << "Fail to parse configuration `" << FLAGS_conf << '\'';
        return -1;
    }
    node_options.election_timeout_ms = FLAGS_election_timeout_ms;
    node_options.fsm = &fsm;
    node_options.node_owns_fsm = false;
    node_options.snapshot_interval_s = FLAGS_snapshot_interval;
    std::string prefix = "local://" + FLAGS_data_path;
    node_options.log_uri = prefix + "/log";
    node_options.raft_meta_uri = prefix + "/raft_meta";
    node_options.snapshot_uri = prefix + "/snapshot";
    node_options.disable_cli = FLAGS_disable_cli;

    butil::ip_t ip;
    if (butil::str2ip("127.0.0.1", &ip) != 0) {
        LOG(ERROR) << "Bad IP";
        return -1;
    }
    braft::Node node(FLAGS_group, braft::PeerId(butil::EndPoint(ip, FLAGS_port)));
    if (node.init(node_options) != 0) {
        LOG(ERROR) << "Fail to init raft node";
        return -1;
    }

    fsm.init(&node);

    LOG(INFO) << "Blockchain Shard " << FLAGS_group << " started.";
    server.RunUntilAskedToQuit();
    node.shutdown(NULL);
    node.join();
    return 0;
}
