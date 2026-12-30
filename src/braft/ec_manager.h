#ifndef BRAFT_EC_MANAGER_H
#define BRAFT_EC_MANAGER_H

#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <utility>
#include <vector>
#include "braft/erasure_coder.h"
#include "braft/configuration.h"

namespace braft {

class NodeImpl;

// Lock-free EC latency accumulator — hot-path only does fetch_add.
// A background timer dumps one line to stderr every kDumpIntervalSec seconds.
struct ECLatencyStats {
    std::atomic<int64_t> encode_count{0};
    std::atomic<int64_t> encode_total_us{0};
    std::atomic<int64_t> encode_max_us{0};
    std::atomic<int64_t> elapsed_count{0};
    std::atomic<int64_t> elapsed_total_us{0};
    std::atomic<int64_t> elapsed_max_us{0};

    void record_encode_us(int64_t us);
    void record_elapsed_us(int64_t us);
    void dump_and_reset();
};

class ECManager {
public:
    ECManager(int k, int m);
    ~ECManager();

    void init(NodeImpl* node);

    int k() const { return _k; }
    int m() const { return _m; }
    int required_acks() const { return _required_acks; }
    void set_required_acks(int r) {
        if (r > 0) {
            _required_acks = r;
        }
    }

    // Leader-local monotonic id of one distribution attempt. Together with the
    // leader term it tags every chunk of that attempt: holders keep, per
    // (source_shard, height, index), only the chunk with the largest
    // (term, ec_seq). That is what makes it safe to reuse a block height after
    // an aborted attempt, and what stops a late RPC from a deposed leader from
    // overwriting a newer generation.
    int64_t next_attempt_seq() {
        return _attempt_seq.fetch_add(1, std::memory_order_relaxed) + 1;
    }

    // Blocking EC availability gate. Encodes |data| into K+M chunks and sends
    // them to |peers|[0..K+M) in parallel using cached brpc::Channels; returns
    // true iff at least |required_acks| holders accepted their chunk before
    // |timeout_ms| elapsed.
    //
    // Called after intra-shard Raft consensus commits (in on_apply on the
    // leader) and WITHOUT any mutex held, since it blocks for up to |timeout_ms|.
    bool encode_and_distribute_sync(
            const std::string& data, int64_t block_height,
            const std::vector<std::pair<PeerId, std::string>>& peers,
            const std::string& group_id, int64_t term, int64_t ec_seq,
            int required_acks, int64_t timeout_ms);

    // Retrieve the latest successful EC barrier certificate metadata for a
    // block height produced by this node (leader). Returns false if no EC
    // barrier record exists for |block_height|.
    bool get_barrier_info(int64_t block_height,
                          int64_t* term, int64_t* ec_seq, int* acked) const;

    // Returns true iff the chunk was accepted. A tagged chunk whose
    // (term, ec_seq) is smaller than the slot's current tag is rejected, so an
    // older generation can never overwrite a newer one. An empty slot accepts
    // any tag (including the untagged (0,0) store used by the legacy
    // BlockchainService EC RPC).
    bool store_chunk(const std::string& source_shard, int64_t height, int index,
                     int64_t term, int64_t ec_seq, const std::string& data);

    // Returns the stored payload (empty if absent) and, on hit, its generation
    // tag through |term|/|ec_seq|.
    std::string get_chunk(const std::string& source_shard, int64_t height, int index,
                          int64_t* term, int64_t* ec_seq);

    bool verify_reconstruction(const std::string& original_data, int64_t height,
                               const std::string& self_shard,
                               const std::vector<std::string>& original_chunks,
                               const std::vector<std::pair<PeerId, std::string>>& peers);

    // ======== Shard Recovery API (gated by --recover_from_ec flag) ========
    // Reconstruct a single block from EC chunks stored on remote peers.
    // self_shard names the shard being recovered: only chunks produced by that
    // shard are fetched. Chunks are grouped by their (term, ec_seq) generation
    // and only the newest generation is decoded; an older group is never used
    // as a fallback. Returns the original block data, or empty on failure.
    std::string reconstruct_block(const std::string& self_shard, int64_t height,
        const std::vector<std::pair<PeerId, std::string>>& peers);

    // Discover the maximum recoverable block height by binary-searching
    // GetChunk RPCs against remote peers. Returns 0 if no chunks found.
    int64_t discover_max_height(const std::string& self_shard,
        const std::vector<std::pair<PeerId, std::string>>& peers);

private:
    struct StoredChunk {
        int64_t term = 0;
        int64_t ec_seq = 0;
        std::string data;
    };

    struct BarrierInfo {
        int64_t term = 0;
        int64_t ec_seq = 0;
        int acked = 0;
    };

    void start_stats_dump_timer();

    int _k;
    int _m;
    int _required_acks;
    ErasureCoder* _coder;
    NodeImpl* _node;
    std::atomic<int64_t> _attempt_seq{0};

    std::mutex _chunk_mutex;
    // [source_shard][height][chunk_index] -> newest generation of that chunk
    std::map<std::string, std::map<int64_t, std::map<int, StoredChunk>>> _chunks_storage;

    mutable std::mutex _barrier_mutex;
    std::map<int64_t, BarrierInfo> _last_barrier;
};

} // namespace braft

#endif // BRAFT_EC_MANAGER_H
