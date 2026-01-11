#include "braft/ec_manager.h"
#include "braft/node.h"
#include "braft/raft.pb.h"
#include <brpc/channel.h>
#include <butil/logging.h>
#include <bthread/bthread.h>

namespace braft {

ECManager::ECManager(int k, int m) : _k(k), _m(m), _coder(new ErasureCoder(k, m)), _node(NULL) {}

ECManager::~ECManager() {
    delete _coder;
}

void ECManager::init(NodeImpl* node) {
    _node = node;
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
// first, encode the data into k+m chunks (coding function implemented in ErasureCoder)
// then, distribute the chunks to peers
bool ECManager::encode_and_distribute(const std::string& data, int64_t block_height, const std::vector<PeerId>& peers, const std::string& group_id) {
    std::vector<std::string> chunks;
    if (_coder->encode(data, chunks)) {
        LOG(INFO) << "EC Encoded block height " << block_height << " into " << chunks.size() << " chunks";
        distribute_chunks(block_height, chunks, peers, group_id);
        return true;
    }
    return false;
}

// The real logic of distributing chunks to peers
// StoreChunk RPC is called on each peer to store its chunk
void ECManager::distribute_chunks(int64_t height, const std::vector<std::string>& chunks, const std::vector<PeerId>& peers, const std::string& group_id) {
    int success_count = 0;
    for (size_t i = 0; i < chunks.size() && i < peers.size(); ++i) {
        brpc::Channel channel;
        if (channel.Init(peers[i].addr, NULL) != 0) {
            LOG(WARNING) << "Fail to init channel to " << peers[i];
            continue;
        }
        RaftService_Stub stub(&channel);
        brpc::Controller cntl;
        StoreChunkRequest request;
        request.set_block_height(height);
        request.set_chunk_index(i);
        request.set_chunk_data(chunks[i]);
        request.set_source_shard(group_id);
        
        StoreChunkResponse response;
        stub.store_chunk(&cntl, &request, &response, NULL);

    // Collect ACKs
        if (!cntl.Failed() && response.success()) {
            success_count++;
        } else {
            LOG(WARNING) << "Failed to store chunk " << i << " to " << peers[i] << ": " << cntl.ErrorText();
        }
    }

    if (success_count >= _k) {
        LOG(INFO) << "EC Distribution Complete for height " << height << ". ACKs: " << success_count;
        verify_reconstruction(height, chunks, peers);
    } else {
        LOG(WARNING) << "EC Distribution Failed for height " << height << ". ACKs: " << success_count;
    }
}

bool ECManager::verify_reconstruction(int64_t height, const std::vector<std::string>& original_chunks, const std::vector<PeerId>& peers) {
    std::vector<std::string> fetched_chunks;
    std::vector<int> fetched_indices;
    
    for (size_t i = 0; i < peers.size(); ++i) {
        brpc::Channel channel;
        if (channel.Init(peers[i].addr, NULL) != 0) continue;
        
        RaftService_Stub stub(&channel);
        brpc::Controller cntl;
        GetChunkRequest request;
        request.set_block_height(height);
        request.set_chunk_index(i);
        
        GetChunkResponse response;
        stub.get_chunk(&cntl, &request, &response, NULL);
        
        if (!cntl.Failed() && response.success()) {
            fetched_chunks.push_back(response.chunk_data());
            fetched_indices.push_back(i);
            if (fetched_chunks.size() >= (size_t)_k) break;
        }
    }
    
    if (fetched_chunks.size() >= (size_t)_k) {
        std::string decoded_data;
        int chunk_size = original_chunks[0].size();
        if (_coder->decode(fetched_chunks, fetched_indices, chunk_size, decoded_data)) {
            std::string expected_data;
            for(int i=0; i<_k; ++i) expected_data += original_chunks[i];
            
            if (decoded_data == expected_data) {
                LOG(INFO) << "EC Verification Success: Decoded data matches original for height " << height;
                return true;
            } else {
                LOG(ERROR) << "EC Verification Failed: Data mismatch for height " << height;
            }
        } else {
            LOG(ERROR) << "EC Verification Failed: Decode error for height " << height;
        }
    } else {
        LOG(ERROR) << "EC Verification Failed: Not enough chunks (" << fetched_chunks.size() << "/" << _k << ") for height " << height;
    }
    return false;
}

} // namespace braft
