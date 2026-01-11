#include "braft/block_producer.h"
#include "braft/node.h"
#include "braft/ec_manager.h"
#include <butil/logging.h>
#include <butil/time.h>
#include <butil/iobuf.h>

namespace braft {

// BlockProducer Closure implementation
// called when the block is committed to the Raft log
class BlockProducerClosure : public Closure {
public:
    BlockProducerClosure(BlockProducer* producer,
                         const std::vector<std::string>& txs,
                         const std::vector<std::string>& prepares,
                         const std::vector<std::string>& commits,
                         const std::vector<std::string>& aborts)
        : _producer(producer), _txs(txs), _prepares(prepares), _commits(commits), _aborts(aborts) {}

    void Run() {
        // if the block commit failed, re-add the items to the pool
        if (!status().ok()) {
            LOG(WARNING) << "Block commit failed: " << status() << ". Re-adding items to pool.";
            _producer->readd_items(_txs, _prepares, _commits, _aborts);
        }
        // clean up all the allocated resources
        delete this;
    }

private:
    BlockProducer* _producer;
    std::vector<std::string> _txs;
    std::vector<std::string> _prepares;
    std::vector<std::string> _commits;
    std::vector<std::string> _aborts;
};

BlockProducer::BlockProducer() : _node(NULL), _block_interval_ms(1000), _running(false), _tid(0) {}

BlockProducer::~BlockProducer() {
    stop();
}

// Initialize the block producer with the node and block interval
void BlockProducer::init(NodeImpl* node, int block_interval_ms) {
    _node = node;
    _block_interval_ms = block_interval_ms;
}

// Start the block producer thread
void BlockProducer::start() {
    if (_running) return;
    _running = true;
    bthread_start_background(&_tid, NULL, block_producer_thread, this);
}

void BlockProducer::stop() {
    _running = false;
    if (_tid != 0) {
        bthread_stop(_tid);
        bthread_join(_tid, NULL);
        _tid = 0;
    }
}

// set the block factory function
void BlockProducer::set_block_factory(BlockFactory factory) {
    _factory = factory;
}

void BlockProducer::add_tx(const std::string& tx_data) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    _mempool.push_back(tx_data);
}

void BlockProducer::add_prepare(const std::string& req_data) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    _prepare_pool.push_back(req_data);
}

void BlockProducer::add_commit(const std::string& req_data) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    _commit_pool.push_back(req_data);
}

void BlockProducer::add_abort(const std::string& req_data) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    _abort_pool.push_back(req_data);
}

// add items back to the pools
void BlockProducer::readd_items(
    const std::vector<std::string>& txs,
    const std::vector<std::string>& prepares,
    const std::vector<std::string>& commits,
    const std::vector<std::string>& aborts
) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    for (auto it = txs.rbegin(); it != txs.rend(); ++it) _mempool.push_front(*it);
    for (auto it = prepares.rbegin(); it != prepares.rend(); ++it) _prepare_pool.push_front(*it);
    for (auto it = commits.rbegin(); it != commits.rend(); ++it) _commit_pool.push_front(*it);
    for (auto it = aborts.rbegin(); it != aborts.rend(); ++it) _abort_pool.push_front(*it);
}

void* BlockProducer::block_producer_thread(void* arg) {
    BlockProducer* bp = (BlockProducer*)arg;
    while (bp->_running) {
        bthread_usleep(bp->_block_interval_ms * 1000);
        if (bp->_node && bp->_node->is_leader()) {
            bp->produce_block();
        }
    }
    return NULL;
}

// Produce a block from the pools and submit it to Raft
void BlockProducer::produce_block() {
    std::vector<std::string> txs;
    std::vector<std::string> prepares;
    std::vector<std::string> commits;
    std::vector<std::string> aborts;

    {
        std::unique_lock<std::mutex> lock(_pool_mutex);
        if (_mempool.empty() && _prepare_pool.empty() && _commit_pool.empty() && _abort_pool.empty()) {
            return;
        }
        
        txs.insert(txs.end(), _mempool.begin(), _mempool.end());
        _mempool.clear();
        
        prepares.insert(prepares.end(), _prepare_pool.begin(), _prepare_pool.end());
        _prepare_pool.clear();
        
        commits.insert(commits.end(), _commit_pool.begin(), _commit_pool.end());
        _commit_pool.clear();
        
        aborts.insert(aborts.end(), _abort_pool.begin(), _abort_pool.end());
        _abort_pool.clear();
    }

    if (!_factory) {
        LOG(WARNING) << "BlockProducer: No factory set, dropping items.";
        return;
    }

    // generate the block using the factory
    ProducedBlock block = _factory(txs, prepares, commits, aborts);
    if (block.data.empty()) {
        readd_items(txs, prepares, commits, aborts);
        return;
    }

    // EC encode and distribute
    // peers to distribute to
    // not yet implemented
    std::vector<PeerId> peers;
    if (_node->list_peers(&peers).ok()) {
        std::string group_id = _node->node_id().group_id;
        
        if (_node->ec_manager()->encode_and_distribute(block.data, block.height, peers, group_id)) {
             LOG(INFO) << "EC Encoded and Distributed block height " << block.height;
        } else {
             LOG(ERROR) << "EC Encode/Distribute failed for height " << block.height;
        }
    }

    // submit the block to Raft as a Task
    Task task;
    task.data = new butil::IOBuf();
    task.data->append(block.data);
    task.done = new BlockProducerClosure(this, txs, prepares, commits, aborts);
    _node->apply(task);
}

} // namespace braft
