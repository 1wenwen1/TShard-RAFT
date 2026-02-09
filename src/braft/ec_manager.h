#ifndef BRAFT_EC_MANAGER_H
#define BRAFT_EC_MANAGER_H

#include <map>
#include <string>
#include <vector>
#include <mutex>
#include <memory>
#include <butil/iobuf.h>
#include "braft/erasure_coder.h"
#include "braft/configuration.h"

namespace braft {

class NodeImpl;

class BallotBox;

class ECManager {
public:
    ECManager(int k, int m);
    ~ECManager();

    void init(NodeImpl* node, BallotBox* ballot_box);

    struct ECTask {
        std::string context_id;
        int64_t height;
        int64_t start_time_ms;
        int required_acks;
        int received_acks;
        bool finished;
        std::mutex mutex;
    };

    // Async interface
    std::string encode_and_distribute_async(const butil::IOBuf& data);
    std::string encode_and_distribute_async(const std::string& data, int64_t block_height, 
                                            const std::vector<std::pair<PeerId, std::string>>& peers, 
                                            const std::string& group_id);
    
    // Internal helper for background execution
    void internal_distribute_wrapper(const std::string& data, int64_t height, 
                           const std::vector<std::string>& chunks, 
                           const std::vector<std::pair<PeerId, std::string>>& peers, 
                           const std::string& group_id, const std::string& ctx_id);

    void track_log_entry(int64_t log_index, const std::string& context_id);
    int64_t allowed_commit_index();

    bool encode_and_distribute(const std::string& data, int64_t block_height, const std::vector<std::pair<PeerId, std::string>>& peers, const std::string& group_id);

    void store_chunk(int64_t height, int index, const std::string& data);
    std::string get_chunk(int64_t height, int index);
    bool verify_reconstruction(const std::string& original_data, int64_t height, 
                               const std::vector<std::string>& original_chunks, 
                               const std::vector<std::pair<PeerId, std::string>>& peers);
                               
private:
    void distribute_chunks(const std::string& original_data, int64_t height, 
                           const std::vector<std::string>& chunks, 
                           const std::vector<std::pair<PeerId, std::string>>& peers, 
                           const std::string& group_id);

    int _k;
    int _m;
    ErasureCoder* _coder;
    NodeImpl* _node;
    BallotBox* _ballot_box;
    
    std::mutex _chunk_mutex;
    std::map<int64_t, std::map<int, std::string>> _chunks_storage;

    std::mutex _task_mutex;
    std::map<std::string, std::shared_ptr<ECTask>> _pending_tasks_by_id;
    std::map<int64_t, std::shared_ptr<ECTask>> _pending_tasks_by_index;
};

} // namespace braft

#endif // BRAFT_EC_MANAGER_H
