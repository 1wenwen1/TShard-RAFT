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

BlockProducer::BlockProducer() : _node(NULL), _block_interval(1000), _max_items_per_block(0), _running(false), _tid(0), _enable_ec(false) {}

BlockProducer::~BlockProducer() {
    stop();
}

// Initialize the block producer with the node and block interval
void BlockProducer::init(NodeImpl* node, int block_interval, int max_items_per_block) {
    _node = node;
    _block_interval = block_interval;
    _max_items_per_block = max_items_per_block;
}

// Start the block producer thread
void BlockProducer::start() {
    if (_running) return;
    _running = true;
    if (bthread_start_background(&_tid, NULL, block_producer_thread, this) != 0) {
        LOG(ERROR) << "Failed to start block producer thread";
        _running = false;
    }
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
    BlockProducer* producer = (BlockProducer*)arg;
    while (producer->_running && bthread_stopped(bthread_self()) == 0) {
        int64_t start_time = butil::gettimeofday_us();
        
        if (producer->_node && producer->_node->is_leader()) {
            producer->produce_block();
        }
        
        int64_t elapsed = butil::gettimeofday_us() - start_time;
        // _block_interval is in milliseconds
        int64_t interval_us = producer->_block_interval * 1000LL;
        int64_t sleep_time = interval_us - elapsed;
        
        if (sleep_time > 0) {
            bthread_usleep(sleep_time);
        } else {
            // yield CPU briefly if overloaded
            bthread_usleep(1000);
        }
    }
    return NULL;
}

// Set the Erasure Coding configuration
void BlockProducer::set_ec_configuration(bool enable_ec, const std::string& all_conf, const std::string& current_group) {
    _enable_ec = enable_ec;
    if (_enable_ec) {
        parse_all_conf(all_conf, current_group);
    }
}

// Parse the EC configuration string
void BlockProducer::parse_all_conf(const std::string& all_conf, const std::string& current_group) {
    _remote_peers.clear();
    _current_group = current_group;
    
    std::string conf_copy = all_conf;
    size_t pos = 0;
    std::string token;
    while ((pos = conf_copy.find(";")) != std::string::npos) {
        token = conf_copy.substr(0, pos);
        
        size_t colon_pos = token.find(":");
        if (colon_pos != std::string::npos) {
            std::string shard_name = token.substr(0, colon_pos);
            std::string conf_str = token.substr(colon_pos + 1);
            
            if (shard_name != _current_group) {
                Configuration conf;
                if (conf.parse_from(conf_str) == 0) {
                    std::vector<PeerId> peers;
                    conf.list_peers(&peers);
                    for (const auto& p : peers) {
                        _remote_peers.push_back(std::make_pair(p, shard_name));
                    }
                } else {
                    LOG(WARNING) << "BlockProducer failed to parse conf for shard: " << shard_name;
                }
            }
        }
        conf_copy.erase(0, pos + 1);
    }

    if (!conf_copy.empty()) {
         size_t colon_pos = conf_copy.find(":");
         if (colon_pos != std::string::npos) {
            std::string shard_name = conf_copy.substr(0, colon_pos);
             if (shard_name != _current_group) {
                std::string conf_str = conf_copy.substr(colon_pos + 1);
                Configuration conf;
                if (conf.parse_from(conf_str) == 0) {
                    std::vector<PeerId> peers;
                    conf.list_peers(&peers);
                    for (const auto& p : peers) {
                        _remote_peers.push_back(std::make_pair(p, shard_name));
                    }
                }
             }
         }
    }
    
    LOG(INFO) << "EC Configuration Loaded: Enable = " << _enable_ec 
              << ", Remote Peers Count=" << _remote_peers.size();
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
        
        if (_max_items_per_block > 0) {
            size_t total = 0;
            // prioritize aborts, commits, then prepares, then txs
            while (total < (size_t)_max_items_per_block && !_abort_pool.empty()) {
                aborts.push_back(_abort_pool.front());
                _abort_pool.pop_front();
                total++;
            }
            while (total < (size_t)_max_items_per_block && !_commit_pool.empty()) {
                commits.push_back(_commit_pool.front());
                _commit_pool.pop_front();
                total++;
            }
            while (total < (size_t)_max_items_per_block && !_prepare_pool.empty()) {
                prepares.push_back(_prepare_pool.front());
                _prepare_pool.pop_front();
                total++;
            }
            while (total < (size_t)_max_items_per_block && !_mempool.empty()) {
                txs.push_back(_mempool.front());
                _mempool.pop_front();
                total++;
            }
        } else {
            txs.insert(txs.end(), _mempool.begin(), _mempool.end());
            _mempool.clear();
            prepares.insert(prepares.end(), _prepare_pool.begin(), _prepare_pool.end());
            _prepare_pool.clear();
            commits.insert(commits.end(), _commit_pool.begin(), _commit_pool.end());
            _commit_pool.clear();
            aborts.insert(aborts.end(), _abort_pool.begin(), _abort_pool.end());
            _abort_pool.clear();
        }
    }

    if (!_factory) {
        LOG(WARNING) << "BlockProducer: No factory set, dropping items.";
        return;
    }
    
    if (txs.size() > 0 || prepares.size() > 0 || commits.size() > 0 || aborts.size() > 0) {
        // LOG(INFO) << "PRODUCED items: max_items=" << _max_items_per_block << " txs=" << txs.size() << " pre=" << prepares.size() << " com=" << commits.size() << " ab=" << aborts.size();
    }

    // generate the block using the factory
    ProducedBlock block = _factory(txs, prepares, commits, aborts);
    if (block.data.empty()) {
        readd_items(txs, prepares, commits, aborts);
        return;
    }

    // submit the block to Raft as a Task
    Task task;
    task.data = new butil::IOBuf();
    task.data->append(block.data);
    task.done = new BlockProducerClosure(this, txs, prepares, commits, aborts);
    _node->apply(task);
}


void BlockProducer::set_ec_peers(const std::vector<std::pair<PeerId, std::string>>& peers) {
    _remote_peers = peers;
}

const std::vector<std::pair<PeerId, std::string>>& BlockProducer::get_ec_peers() const {
    return _remote_peers;
}

} // namespace braft
