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
};

} // namespace braft

#endif // BRAFT_TRANSACTION_COORDINATOR_H
