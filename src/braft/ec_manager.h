#ifndef BRAFT_EC_MANAGER_H
#define BRAFT_EC_MANAGER_H

#include <map>
#include <string>
#include <vector>
#include <mutex>
#include "braft/erasure_coder.h"
#include "braft/configuration.h"

namespace braft {

class NodeImpl;

class ECManager {
public:
    ECManager(int k, int m);
    ~ECManager();

    void init(NodeImpl* node);

    // Core logic
    bool encode_and_distribute(const std::string& data, int64_t block_height, const std::vector<PeerId>& peers, const std::string& group_id);
    void store_chunk(int64_t height, int index, const std::string& data);
    std::string get_chunk(int64_t height, int index);
    bool verify_reconstruction(int64_t height, const std::vector<std::string>& original_chunks, const std::vector<PeerId>& peers);

private:
    void distribute_chunks(int64_t height, const std::vector<std::string>& chunks, const std::vector<PeerId>& peers, const std::string& group_id);

    int _k;
    int _m;
    ErasureCoder* _coder;
    NodeImpl* _node;
    
    std::mutex _chunk_mutex;
    std::map<int64_t, std::map<int, std::string>> _chunks_storage;
};

} // namespace braft

#endif // BRAFT_EC_MANAGER_H
