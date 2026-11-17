#ifndef BRAFT_TRANSACTION_COORDINATOR_H
#define BRAFT_TRANSACTION_COORDINATOR_H

#include <string>
#include <vector>
#include <mutex>
#include <unordered_map>
#include <memory>
#include "braft/configuration.h"
#include <functional>

namespace brpc {
class Channel;
}

namespace braft {

class NodeImpl;

class TransactionCoordinator {
public:
    TransactionCoordinator();
    ~TransactionCoordinator();

    void init(NodeImpl* node);

    struct CoordinatorArgs {
        TransactionCoordinator* coordinator;
        std::string tx_id;
        std::string tx_data;
        std::string target_shard;
        std::string peer_conf;
    };

    void start(const std::string& tx_id, const std::string& tx_data, const std::string& target_shard, const std::string& peer_conf);

    // Internal use
    void run_coordinator(std::string tx_id, std::string tx_data, std::string target_shard, std::string peer_conf);

private:
    NodeImpl* _node;

    // Channel cache: reuse brpc channels to avoid per-transaction TCP connection
    // storms that overwhelm the target machine's accept queue.
    std::mutex _channel_mutex;
    std::unordered_map<std::string, std::shared_ptr<brpc::Channel>> _channel_cache;

    // Returns a cached or newly-created channel for |leader|.
    // Returns nullptr when channel Init fails (caller must retry).
    std::shared_ptr<brpc::Channel> get_channel(const PeerId& leader);
};

} // namespace braft

#endif // BRAFT_TRANSACTION_COORDINATOR_H
