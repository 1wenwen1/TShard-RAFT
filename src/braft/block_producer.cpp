#include "braft/block_producer.h"
#include "braft/node.h"
#include "braft/ec_manager.h"
#include <gflags/gflags.h>
#include <butil/logging.h>
#include <butil/time.h>
#include <butil/iobuf.h>

// [Block-TPS saturation] Measurement mode. When on, the leader always emits a
// full-batch block every production tick (padding under-full blocks with no-op
// txs in the application block factory), under bounded in-flight backpressure.
// This makes Block_TPS = blocks/s * batch reflect the system's saturated commit
// capacity regardless of offered QPS, instead of collapsing to zero when the
// mempool drains. Off by default; correctness/normal runs are unaffected.
// NOTE: gflags must be defined at global scope (NOT inside namespace braft),
// otherwise the symbol becomes braft::fLB::FLAGS_... and global DECLARE_bool in
// server.cpp cannot resolve it.
DEFINE_bool(saturate_blocks_for_tps, false,
            "Always produce full-batch blocks (padded) under bounded in-flight so "
            "Block_TPS reflects saturated capacity; off by default.");
DEFINE_int32(saturate_block_max_inflight, 2,
             "Max applied-but-uncommitted saturated blocks before a production "
             "tick is skipped (backpressure). Only used with -saturate_blocks_for_tps.");
DEFINE_bool(ec_bound_block_inflight, true,
            "When EC is enabled, allow at most ONE block in flight. The EC chunk "
            "key is ProducedBlock::height, which the block factory assigns at BUILD "
            "time as `_block_height + 1`, while _block_height only advances in "
            "process_block, i.e. at APPLY time. With two or more blocks in flight "
            "both read the same _block_height, get the SAME key, and "
            "ec_manager.cpp's _chunks_storage[shard][height][index] = data "
            "overwrites one block's chunk with the other's -- non-uniformly across "
            "the K+M holders, so the stored fragments stop coming from a single "
            "encode and liberasurecode_decode(force_metadata_check=1) returns -207 "
            "(EINVALIDPARAMS) -> 'decode failed with K+M chunks' -> PARTIAL "
            "RECOVERY. Bounding in-flight to 1 keeps _block_height current at build "
            "time, so the key is unique and gapless by construction, with no new "
            "state to restore across a recovery. Set false to reproduce the "
            "collision. NOT the same thing as -saturate_blocks_for_tps, which also "
            "pads empty pools into full blocks.");

DEFINE_int32(ec_distribute_timeout_ms, 2000,
             "[EC barrier] How long the leader waits for the required number of "
             "holder ACKs before giving up on a block. On timeout the block is NOT "
             "proposed: the holders would hold a partial chunk set, and a "
             "committed-but-unrecoverable block is worse than a retried one. The "
             "items go back to the pools and the next tick reuses the same height "
             "with a newer (term, ec_seq) tag, which supersedes any partial "
             "generation left behind.");

namespace braft {

// How many un-applied blocks the producer may have in flight; 0 == unbounded.
// Two independent reasons to bound it, and the tighter one wins:
//   * -saturate_blocks_for_tps  : Block_TPS measurement mode (also pads pools)
//   * -ec_bound_block_inflight  : keeps the EC chunk key unique (see the flag)
static int max_blocks_in_flight(bool ec_enabled) {
    int bound = 0;
    if (ec_enabled && FLAGS_ec_bound_block_inflight) {
        bound = 1;
    }
    if (FLAGS_saturate_blocks_for_tps) {
        int m = FLAGS_saturate_block_max_inflight > 0
              ? FLAGS_saturate_block_max_inflight : 1;
        if (bound == 0 || m < bound) {
            bound = m;
        }
    }
    return bound;
}

// BlockProducer Closure implementation
// called when the block is committed to the Raft log
class BlockProducerClosure : public Closure {
public:
    BlockProducerClosure(BlockProducer* producer,
                         const std::vector<std::string>& txs,
                         const std::vector<std::string>& prepares,
                         const std::vector<std::string>& commits,
                         const std::vector<std::string>& aborts,
                         const std::vector<std::string>& ref_msgs)
        : _producer(producer), _txs(txs), _prepares(prepares), _commits(commits),
          _aborts(aborts), _ref_msgs(ref_msgs) {}

    void Run() {
        // if the block commit failed, re-add the items to the pool
        if (!status().ok()) {
            LOG(WARNING) << "Block commit failed: " << status() << ". Re-adding items to pool.";
            _producer->readd_items(_txs, _prepares, _commits, _aborts, _ref_msgs);
        }
        // [Block-TPS saturation] release one in-flight slot (no-op unless flag on)
        _producer->on_block_done();
        // clean up all the allocated resources
        delete this;
    }

private:
    BlockProducer* _producer;
    std::vector<std::string> _txs;
    std::vector<std::string> _prepares;
    std::vector<std::string> _commits;
    std::vector<std::string> _aborts;
    std::vector<std::string> _ref_msgs;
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

void BlockProducer::add_ref(const std::string& msg_data) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    _ref_pool.push_back(msg_data);
}

// add items back to the pools
void BlockProducer::readd_items(
    const std::vector<std::string>& txs,
    const std::vector<std::string>& prepares,
    const std::vector<std::string>& commits,
    const std::vector<std::string>& aborts,
    const std::vector<std::string>& ref_msgs
) {
    std::unique_lock<std::mutex> lock(_pool_mutex);
    for (auto it = txs.rbegin(); it != txs.rend(); ++it) _mempool.push_front(*it);
    for (auto it = prepares.rbegin(); it != prepares.rend(); ++it) _prepare_pool.push_front(*it);
    for (auto it = commits.rbegin(); it != commits.rend(); ++it) _commit_pool.push_front(*it);
    for (auto it = aborts.rbegin(); it != aborts.rend(); ++it) _abort_pool.push_front(*it);
    for (auto it = ref_msgs.rbegin(); it != ref_msgs.rend(); ++it) _ref_pool.push_front(*it);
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
    std::vector<std::string> ref_msgs;

    // [Block-TPS saturation] bounded in-flight backpressure: do not drain the
    // pools or apply a new block while too many saturated blocks are still in
    // flight, so the commit rate (and thus Block_TPS) tracks consensus capacity
    // for full blocks rather than flooding the raft apply queue.
    // [EC key safety] the same bound is what keeps the EC chunk key unique: see
    // -ec_bound_block_inflight. max_blocks_in_flight() returns the tighter of the
    // two reasons (or 0 for unbounded).
    const int _inflight_bound = max_blocks_in_flight(_enable_ec);
    if (_inflight_bound > 0 &&
        _inflight.load(std::memory_order_relaxed) >= _inflight_bound) {
        return;
    }

    {
        std::unique_lock<std::mutex> lock(_pool_mutex);
        if (_mempool.empty() && _prepare_pool.empty() && _commit_pool.empty()
            && _abort_pool.empty() && _ref_pool.empty()) {
            // [Block-TPS saturation] in measurement mode keep producing: fall
            // through with empty real items so the factory pads a full block.
            if (!FLAGS_saturate_blocks_for_tps) {
                return;
            }
        }

        if (_max_items_per_block > 0) {
            const size_t limit = (size_t)_max_items_per_block;
            size_t total = 0;

            while (total < limit && !_abort_pool.empty()) {
                aborts.push_back(_abort_pool.front());
                _abort_pool.pop_front();
                total++;
            }
            while (total < limit && !_commit_pool.empty()) {
                commits.push_back(_commit_pool.front());
                _commit_pool.pop_front();
                total++;
            }
            while (total < limit && !_prepare_pool.empty()) {
                prepares.push_back(_prepare_pool.front());
                _prepare_pool.pop_front();
                total++;
            }
            // Reference-committee items drain ahead of user txs so a vote is
            // never starved behind a BeginTx backlog on the RefC group.
            while (total < limit && !_ref_pool.empty()) {
                ref_msgs.push_back(_ref_pool.front());
                _ref_pool.pop_front();
                total++;
            }
            while (total < limit && !_mempool.empty()) {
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
            ref_msgs.insert(ref_msgs.end(), _ref_pool.begin(), _ref_pool.end());
            _ref_pool.clear();
        }
    }

    if (!_factory) {
        LOG(WARNING) << "BlockProducer: No factory set, dropping items.";
        return;
    }

    if (txs.size() > 0 || prepares.size() > 0 || commits.size() > 0
        || aborts.size() > 0 || ref_msgs.size() > 0) {
        // LOG(INFO) << "PRODUCED items: max_items=" << _max_items_per_block << " txs=" << txs.size() << " pre=" << prepares.size() << " com=" << commits.size() << " ab=" << aborts.size();
    }

    // generate the block using the factory
    ProducedBlock block = _factory(txs, prepares, commits, aborts, ref_msgs);
    if (block.data.empty()) {
        readd_items(txs, prepares, commits, aborts, ref_msgs);
        return;
    }

    // [EC barrier] EC chunks are distributed BEFORE the block enters the Raft
    // log, and the block is proposed only after enough holders have accepted
    // their chunk. This makes "committed => recoverable" structural: an entry
    // can never be replicated (let alone committed) without its chunk set.
    // A failure returns the items to the pools and does not consume a height;
    // the next tick reuses the same height with a larger ec_seq, and the
    // (term, ec_seq) tag on every chunk keeps the old generation from ever
    // mixing into the new one (see ECManager::store_chunk).
    if (_enable_ec) {
        ECManager* ec_mgr = (_node ? _node->ec_manager() : NULL);
        if (ec_mgr == NULL || _remote_peers.empty()) {
            LOG(ERROR) << "EC is enabled but ec_manager/peers are missing; "
                       << "refusing to propose block height=" << block.height;
            readd_items(txs, prepares, commits, aborts, ref_msgs);
            return;
        }
        const int64_t term = _node->leader_term();
        if (term < 0) {
            // Leadership was lost between the loop's is_leader() check and
            // here. Do not distribute: a chunk tagged with the new term would
            // collide with the actual new leader's generation.
            LOG(WARNING) << "Not leader anymore; block height=" << block.height
                         << " not proposed";
            readd_items(txs, prepares, commits, aborts, ref_msgs);
            return;
        }
        const int64_t ec_seq = ec_mgr->next_attempt_seq();
        const int required_acks = ec_mgr->k();
        if (!ec_mgr->encode_and_distribute_sync(
                block.data, block.height, _remote_peers, _current_group,
                term, ec_seq, required_acks, FLAGS_ec_distribute_timeout_ms)) {
            LOG(WARNING) << "EC barrier failed for height=" << block.height
                         << "; block not proposed, items returned to the pools";
            readd_items(txs, prepares, commits, aborts, ref_msgs);
            return;
        }
    }

    // submit the block to Raft as a Task
    Task task;
    task.data = new butil::IOBuf();
    task.data->append(block.data);
    task.height = block.height;
    task.done = new BlockProducerClosure(this, txs, prepares, commits, aborts, ref_msgs);
    // [Block-TPS saturation] reserve an in-flight slot before applying; the slot
    // is released in BlockProducerClosure::Run -> on_block_done().
    // [EC key safety] the slot is also what bounds the EC key's uniqueness, so it
    // is maintained whenever either reason wants a bound. BlockProducerClosure::Run
    // always calls on_block_done() (success or failure), so the slot cannot leak.
    if (max_blocks_in_flight(_enable_ec) > 0) {
        _inflight.fetch_add(1, std::memory_order_relaxed);
    }
    _node->apply(task);
}

// [Block-TPS saturation] release one in-flight slot when an applied block
// finishes (committed or failed). No-op unless a bound is active.
void BlockProducer::on_block_done() {
    if (max_blocks_in_flight(_enable_ec) > 0) {
        _inflight.fetch_sub(1, std::memory_order_relaxed);
    }
}


void BlockProducer::set_ec_peers(const std::vector<std::pair<PeerId, std::string>>& peers) {
    _remote_peers = peers;
}

const std::vector<std::pair<PeerId, std::string>>& BlockProducer::get_ec_peers() const {
    return _remote_peers;
}

} // namespace braft
