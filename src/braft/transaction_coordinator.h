#ifndef BRAFT_TRANSACTION_COORDINATOR_H
#define BRAFT_TRANSACTION_COORDINATOR_H

#include <string>
#include <vector>
#include "braft/configuration.h"
#include <functional>

namespace braft {

class NodeImpl;

class TransactionCoordinator {
public:
    TransactionCoordinator();
    ~TransactionCoordinator();

    void init(NodeImpl* node);

    using TransactionDoneCallback = std::function<void(const std::string& tx_id, bool success, int64_t done_timestamp_us)>;

    struct CoordinatorArgs {
        TransactionCoordinator* coordinator;
        std::string tx_id;
        std::string tx_data;
        std::string target_shard;
        std::string peer_conf;
        TransactionDoneCallback done_cb;
    };

    void start(const std::string& tx_id, const std::string& tx_data, const std::string& target_shard, const std::string& peer_conf, const TransactionDoneCallback& done_cb);
    
    // Internal use
    void run_coordinator(std::string tx_id, std::string tx_data, std::string target_shard, std::string peer_conf, const TransactionDoneCallback& done_cb);

private:
    NodeImpl* _node;
};

} // namespace braft

#endif // BRAFT_TRANSACTION_COORDINATOR_H
