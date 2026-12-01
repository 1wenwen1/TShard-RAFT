#ifndef BRAFT_BLOCK_PRODUCER_H
#define BRAFT_BLOCK_PRODUCER_H

#include <string>
#include <vector>
#include <deque>
#include <mutex>
#include <atomic>
#include <functional>
#include <utility>
#include <bthread/bthread.h>
#include "braft/raft.pb.h"
#include "braft/configuration.h"

namespace braft {

class NodeImpl;

// block definition
struct ProducedBlock {
    std::string data;
    int64_t height;
};

// block factory function type
// used to generate blocks from txs and 2pc requests
//
// |ref_msgs| carries AHL reference-committee items (RefBegin / RefVote). It is
// always empty on data shards; only the RefC group populates it.
typedef std::function<ProducedBlock(
    const std::vector<std::string>& txs,
    const std::vector<std::string>& prepares,
    const std::vector<std::string>& commits,
    const std::vector<std::string>& aborts,
    const std::vector<std::string>& ref_msgs
)> BlockFactory;

class BlockProducer {
public:
    BlockProducer();
    // Constructor matching legacy usage if needed (though node.cpp seems to use default + init)
    BlockProducer(NodeImpl* node, int block_interval, int max_items_per_block);
    virtual ~BlockProducer();

    // Init method called by NodeImpl
    void init(NodeImpl* node, int block_interval, int max_items_per_block = 0);
    
    //start/stop block producer thread
    void start();
    void stop();

    // set block factory
    void set_block_factory(BlockFactory factory);
    // Legacy init that sets factory (if needed by other code)
    int init(const BlockFactory& factory);

    void add_tx(const std::string& tx_data);
    void add_prepare(const std::string& req_data);
    void add_commit(const std::string& req_data);
    void add_abort(const std::string& req_data);
    // AHL reference-committee item (serialized transaction::RefMsg).
    void add_ref(const std::string& msg_data);

    static void* block_producer_thread(void* arg);
    void produce_block();

    // [Block-TPS saturation] called by the block closure when an applied block
    // finishes (committed or failed), to release one in-flight slot. No-op unless
    // -saturate_blocks_for_tps is on.
    void on_block_done();

    // retry when failed to append block
    void readd_items(
        const std::vector<std::string>& txs,
        const std::vector<std::string>& prepares,
        const std::vector<std::string>& commits,
        const std::vector<std::string>& aborts,
        const std::vector<std::string>& ref_msgs
    );

    void set_ec_configuration(bool enable_ec, const std::string& all_conf, const std::string& current_group);
    void set_ec_peers(const std::vector<std::pair<PeerId, std::string>>& peers);
    const std::vector<std::pair<PeerId, std::string>>& get_ec_peers() const;


private:
    NodeImpl* _node;
    int _block_interval;
    int _max_items_per_block;
    bool _running;
    bthread_t _tid;
    std::mutex _pool_mutex;
    // data pools
    std::deque<std::string> _mempool;
    std::deque<std::string> _prepare_pool;
    std::deque<std::string> _commit_pool;
    std::deque<std::string> _abort_pool;
    // Reference-committee items. Empty on data shards; drained ahead of
    // _mempool on the RefC group so votes are ordered promptly.
    std::deque<std::string> _ref_pool;
    
    // block factory
    BlockFactory _factory;

    bool _enable_ec;
    std::string _current_group;
    std::vector<std::pair<PeerId, std::string>> _remote_peers;
    void parse_all_conf(const std::string& all_conf, const std::string& current_group);

    // [Block-TPS saturation] count of applied-but-not-yet-committed saturated
    // blocks, used for bounded-in-flight backpressure. Only consulted when
    // -saturate_blocks_for_tps is on.
    std::atomic<int> _inflight{0};
};

} // namespace braft

#endif // BRAFT_BLOCK_PRODUCER_H
