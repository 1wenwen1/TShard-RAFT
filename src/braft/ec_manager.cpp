#include "braft/ec_manager.h"
#include "braft/node.h"
#include "braft/raft.pb.h"
#include "braft/util.h"
#include "braft/ballot_box.h"
#include <brpc/channel.h>
#include <butil/logging.h>
#include <bthread/bthread.h>
#include <butil/time.h>

namespace braft {

ECManager::ECManager(int k, int m) : _k(k), _m(m), _coder(new ErasureCoder(k, m)), _node(NULL), _ballot_box(NULL) {}

ECManager::~ECManager() {
    delete _coder;
}

void ECManager::init(NodeImpl* node, BallotBox* ballot_box) {
    _node = node;
    _ballot_box = ballot_box;
}

void ECManager::store_chunk(int64_t height, int index, const std::string& data) {
    std::unique_lock<std::mutex> lock(_chunk_mutex);
    _chunks_storage[height][index] = data;
    LOG(INFO) << "Stored chunk " << index << " for height " << height << " size " << data.size();
}

std::string ECManager::get_chunk(int64_t height, int index) {
    std::unique_lock<std::mutex> lock(_chunk_mutex);
    if (_chunks_storage.count(height) && _chunks_storage[height].count(index)) {
        return _chunks_storage[height][index];
    }
    return "";
}

// The main function called in block_producer to encode and distribute data
bool ECManager::encode_and_distribute(const std::string& data, int64_t block_height, const std::vector<std::pair<PeerId, std::string>>& peers, const std::string& group_id) {
    std::vector<std::string> chunks;
    if (_coder->encode(data, chunks)) {
        LOG(INFO) << "EC Encoded block height " << block_height << " into " << chunks.size() << " chunks";
        distribute_chunks(data, block_height, chunks, peers, group_id);
        return true;
    }
    return false;
}

// The real logic of distributing chunks to peers
void ECManager::distribute_chunks(const std::string& original_data, int64_t height, const std::vector<std::string>& chunks, const std::vector<std::pair<PeerId, std::string>>& peers, const std::string& group_id) {
    int success_count = 0;
    for (size_t i = 0; i < chunks.size() && i < peers.size(); ++i) {
        brpc::Channel channel;
        if (channel.Init(peers[i].first.addr, NULL) != 0) {
            LOG(WARNING) << "Fail to init channel to " << peers[i].first;
            continue;
        }
        RaftService_Stub stub(&channel);
        brpc::Controller cntl;
        StoreChunkRequest request;
        request.set_block_height(height);
        request.set_chunk_index(i);
        request.set_chunk_data(chunks[i]);
        request.set_source_shard(group_id);
        request.set_group_id(peers[i].second);
        request.set_peer_id(peers[i].first.to_string());
        
        StoreChunkResponse response;
        stub.store_chunk(&cntl, &request, &response, NULL);

        if (!cntl.Failed() && response.success()) {
            success_count++;
        } else {
            LOG(WARNING) << "Failed to store chunk " << i << " to " << peers[i].first << ": " << cntl.ErrorText();
        }
    }

    if (success_count >= _k) {
        LOG(INFO) << "EC Distribution Complete for height " << height << ". ACKs: " << success_count;
    } else {
        LOG(WARNING) << "EC Distribution Failed for height " << height << ". ACKs: " << success_count;
    }
}

bool ECManager::verify_reconstruction(const std::string& original_data, int64_t height, const std::vector<std::string>& original_chunks, const std::vector<std::pair<PeerId, std::string>>& peers) {
    std::vector<std::string> fetched_chunks;
    std::vector<int> fetched_indices;
    
    // 1. Fetch chunks via RPC (GetChunk)
    for (size_t i = 0; i < peers.size(); ++i) {
        brpc::Channel channel;
        if (channel.Init(peers[i].first.addr, NULL) != 0) continue;
        
        RaftService_Stub stub(&channel);
        brpc::Controller cntl;
        GetChunkRequest request;
        request.set_block_height(height);
        request.set_chunk_index(i);
        request.set_group_id(peers[i].second);
        request.set_peer_id(peers[i].first.to_string());
        
        GetChunkResponse response;
        stub.get_chunk(&cntl, &request, &response, NULL);
        
        if (!cntl.Failed() && response.success()) {
            fetched_chunks.push_back(response.chunk_data());
            fetched_indices.push_back(i);
            if (fetched_chunks.size() >= (size_t)_k) break;
        }
    }
    
    // 2. Decode and Verify
    if (fetched_chunks.size() >= (size_t)_k) {
        std::string decoded_data;
        int chunk_size = (original_data.size() + _k - 1) / _k;
        if (chunk_size == 0) chunk_size = 1;

        if (_coder->decode(fetched_chunks, fetched_indices, chunk_size, decoded_data)) {
            if (decoded_data.size() >= original_data.size()) {
                std::string recovered_block = decoded_data.substr(0, original_data.size());
                
                if (recovered_block == original_data) {
                    LOG(INFO) << "EC Verification Success: Decoded data matches original block for height " << height;
                    return true;
                } else {
                    LOG(ERROR) << "EC Verification Failed: Content mismatch for height " << height;
                }
            } else {
                LOG(ERROR) << "EC Verification Failed: Decoded size smaller than original for height " << height;
            }
        } else {
            LOG(ERROR) << "EC Verification Failed: Decode error for height " << height;
        }
    } else {
        LOG(ERROR) << "EC Verification Failed: Not enough chunks (" << fetched_chunks.size() << "/" << _k << ") for height " << height;
    }
    return false;
}

void ECManager::track_log_entry(int64_t log_index, const std::string& context_id) {
    std::unique_lock<std::mutex> lock(_task_mutex);
    if (_pending_tasks_by_id.count(context_id)) {
        auto task = _pending_tasks_by_id[context_id];
        _pending_tasks_by_index[log_index] = task;
    }
}

int64_t ECManager::allowed_commit_index() {
    std::unique_lock<std::mutex> lock(_task_mutex);
    if (_pending_tasks_by_index.empty()) {
        return std::numeric_limits<int64_t>::max();
    }
    
    for (auto it = _pending_tasks_by_index.begin(); it != _pending_tasks_by_index.end(); ++it) {
        std::lock_guard<std::mutex> t_lock(it->second->mutex);
        if (!it->second->finished) {
            return it->first - 1;
        }
    }
    return std::numeric_limits<int64_t>::max();
}

// ------ Async Implementation with Streaming ACKs ------

struct AsyncArgs {
    ECManager* mgr;
    std::string data;
    int64_t height;
    std::vector<std::pair<PeerId, std::string>> peers;
    std::string group_id;
    std::string ctx_id;
};

// Closure to handle async StoreChunk RPCs
class StoreChunkClosure : public google::protobuf::Closure {
public:
    StoreChunkClosure(std::shared_ptr<ECManager::ECTask> task, 
                      brpc::Controller* cntl, 
                      StoreChunkResponse* response,
                      brpc::Channel* channel,
                      StoreChunkRequest* request,
                      BallotBox* ballot_box)
        : _task(task), _cntl(cntl), _response(response), _channel(channel), _request(request), _ballot_box(ballot_box) {}

    void Run() {
        std::unique_ptr<StoreChunkClosure> self_guard(this);
        std::unique_ptr<brpc::Controller> cntl_guard(_cntl);
        std::unique_ptr<StoreChunkResponse> response_guard(_response);
        std::unique_ptr<brpc::Channel> channel_guard(_channel);
        std::unique_ptr<StoreChunkRequest> request_guard(_request);

        if (!_cntl->Failed() && _response->success()) {
             std::lock_guard<std::mutex> lock(_task->mutex);
             _task->received_acks++;
             // Mark finished as soon as we hit K acks
             if (!_task->finished && _task->received_acks >= _task->required_acks) {
                 _task->finished = true;
                 LOG(INFO) << "Async EC Task Finished [Ctx: " << _task->context_id 
                           << "] Early Success with ACKs: " << _task->received_acks;
                 if (_ballot_box) {
                     _ballot_box->check_and_commit();
                 }
             }
        } else {
            if (_cntl->Failed()) {
                LOG(WARNING) << "Async StoreChunk Failed: " << _cntl->ErrorText();
            } else {
                LOG(WARNING) << "Async StoreChunk Application Fail";
            }
        }
    }
private:
    std::shared_ptr<ECManager::ECTask> _task;
    brpc::Controller* _cntl;
    StoreChunkResponse* _response;
    brpc::Channel* _channel;
    StoreChunkRequest* _request;
    BallotBox* _ballot_box;
};

static void* run_distribute_bg(void* arg) {
    AsyncArgs* a = (AsyncArgs*)arg;
    a->mgr->internal_distribute_wrapper(a->data, a->height, {}, a->peers, a->group_id, a->ctx_id);
    delete a;
    return NULL;
}

std::string ECManager::encode_and_distribute_async(const std::string& data, int64_t block_height, 
                                            const std::vector<std::pair<PeerId, std::string>>& peers, 
                                            const std::string& group_id) {
    std::string ctx_id = std::to_string(block_height) + "_" + std::to_string(butil::gettimeofday_us());
    
    LOG(INFO) << "Starting Async EC Distribution [Task: " << ctx_id 
              << "] Height: " << block_height 
              << " DataSize: " << data.size()
              << " Peers: " << peers.size();

    auto task = std::make_shared<ECTask>();
    task->context_id = ctx_id;
    task->height = block_height;
    task->start_time_ms = butil::monotonic_time_ms();
    task->required_acks = _k;
    task->received_acks = 0;
    task->finished = false;
    
    {
        std::unique_lock<std::mutex> lock(_task_mutex);
        _pending_tasks_by_id[ctx_id] = task;
    }

    AsyncArgs* args = new AsyncArgs{this, data, block_height, peers, group_id, ctx_id};
    
    bthread_t tid;
    if (bthread_start_background(&tid, NULL, run_distribute_bg, args) != 0) {
        LOG(ERROR) << "Failed to start bthread for EC distribution [Task: " << ctx_id << "]";
        delete args;
        {
            std::unique_lock<std::mutex> lock(_task_mutex);
            _pending_tasks_by_id.erase(ctx_id);
        }
        return ""; 
    }
    
    return ctx_id;
}

void ECManager::internal_distribute_wrapper(const std::string& data, int64_t height, 
                           const std::vector<std::string>& chunks, 
                           const std::vector<std::pair<PeerId, std::string>>& peers, 
                           const std::string& group_id, const std::string& ctx_id) {
    LOG(INFO) << "Processing Async EC Task [Task: " << ctx_id << "] on background thread.";
    
    std::shared_ptr<ECTask> task;
    {
        std::unique_lock<std::mutex> lock(_task_mutex);
        if (_pending_tasks_by_id.count(ctx_id)) {
            task = _pending_tasks_by_id[ctx_id];
        }
    }
    
    if (!task) {
        LOG(ERROR) << "Task " << ctx_id << " not found in internal wrapper";
        return;
    }

    std::vector<std::string> encoded_chunks;
    if (!_coder->encode(data, encoded_chunks)) {
        LOG(WARNING) << "EC Encode failed for async task [Task: " << ctx_id << "]";
        std::lock_guard<std::mutex> t_lock(task->mutex);
        task->finished = true; 
        return;
    }

    LOG(INFO) << "EC Encoding Success [Task: " << ctx_id << "] Chunks: " << encoded_chunks.size() << ". Sending RPCs...";
    
    for (size_t i = 0; i < encoded_chunks.size() && i < peers.size(); ++i) {
        brpc::Channel* channel = new brpc::Channel();
        if (channel->Init(peers[i].first.addr, NULL) != 0) {
            LOG(WARNING) << "Fail to init channel to " << peers[i].first;
            delete channel;
            continue;
        }

        RaftService_Stub stub(channel);
        brpc::Controller* cntl = new brpc::Controller();
        StoreChunkRequest* request = new StoreChunkRequest();
        StoreChunkResponse* response = new StoreChunkResponse();

        request->set_block_height(height);
        request->set_chunk_index(i);
        request->set_chunk_data(encoded_chunks[i]);
        request->set_source_shard(group_id);
        request->set_group_id(peers[i].second);
        request->set_peer_id(peers[i].first.to_string());
        
        StoreChunkClosure* done = new StoreChunkClosure(task, cntl, response, channel, request, _ballot_box);
        stub.store_chunk(cntl, request, response, done);
    }
}

std::string ECManager::encode_and_distribute_async(const butil::IOBuf& data) {
    std::string s_data = data.to_string();
    std::string context_id = std::to_string(butil::gettimeofday_us());
    std::vector<std::pair<PeerId, std::string>> peers;
    
    if (_node) {
        std::vector<PeerId> peer_ids;
        _node->list_peers(&peer_ids);
        std::string gid = _node->node_id().group_id;
        for (const auto& pid : peer_ids) {
            peers.push_back({pid, gid});
        }
    }

    return encode_and_distribute_async(s_data, 0, peers, context_id);
}

} // namespace braft
