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

    // Second half of a DECIDED cross-shard tx. The decision record is already
    // durable in the source shard's log; this delivers Commit/Abort to the
    // participant until it is durably applied there, then enqueues the
    // FINALIZE record (which replies the client and clears the pending state).
    // Safe to call repeatedly: delivery is idempotent on the participant.
    void finish(const std::string& tx_id, const std::string& target_shard,
                const std::string& peer_conf, bool committed,
                const std::string& proof_data = "");

    // Internal use
    void run_coordinator(std::string tx_id, std::string tx_data, std::string target_shard, std::string peer_conf);

private:
    static void* finish_thread(void* arg);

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
