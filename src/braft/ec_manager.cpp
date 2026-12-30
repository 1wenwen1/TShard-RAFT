#include "braft/ec_manager.h"
#include "braft/crypto_auth.h"
#include "braft/node.h"
#include "braft/raft.pb.h"
#include "braft/util.h"
#include <brpc/channel.h>
#include <butil/logging.h>
#include <bthread/bthread.h>
#include <bthread/unstable.h>
#include <butil/time.h>
#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <memory>

namespace braft {

DECLARE_int32(raft_rpc_channel_connect_timeout_ms);

// ---- Lock-free EC latency accumulator (hot path: fetch_add only) ----

void ECLatencyStats::record_encode_us(int64_t us) {
    encode_count.fetch_add(1, std::memory_order_relaxed);
    encode_total_us.fetch_add(us, std::memory_order_relaxed);
    int64_t prev = encode_max_us.load(std::memory_order_relaxed);
    while (us > prev && !encode_max_us.compare_exchange_weak(prev, us,
            std::memory_order_relaxed, std::memory_order_relaxed)) {}
}

void ECLatencyStats::record_elapsed_us(int64_t us) {
    elapsed_count.fetch_add(1, std::memory_order_relaxed);
    elapsed_total_us.fetch_add(us, std::memory_order_relaxed);
    int64_t prev = elapsed_max_us.load(std::memory_order_relaxed);
    while (us > prev && !elapsed_max_us.compare_exchange_weak(prev, us,
            std::memory_order_relaxed, std::memory_order_relaxed)) {}
}

void ECLatencyStats::dump_and_reset() {
    int64_t enc_cnt   = encode_count.exchange(0, std::memory_order_relaxed);
    int64_t enc_total = encode_total_us.exchange(0, std::memory_order_relaxed);
    int64_t enc_max   = encode_max_us.exchange(0, std::memory_order_relaxed);
    int64_t ela_cnt   = elapsed_count.exchange(0, std::memory_order_relaxed);
    int64_t ela_total = elapsed_total_us.exchange(0, std::memory_order_relaxed);
    int64_t ela_max   = elapsed_max_us.exchange(0, std::memory_order_relaxed);

    if (enc_cnt == 0 && ela_cnt == 0) return;

    int64_t enc_avg = enc_cnt > 0 ? enc_total / enc_cnt : 0;
    int64_t ela_avg = ela_cnt > 0 ? ela_total / ela_cnt : 0;

    fprintf(stderr,
            "[EC-Stats] encode_samples=%" PRId64 " encode_avg_us=%" PRId64 " encode_max_us=%" PRId64 " "
            "elapsed_samples=%" PRId64 " elapsed_avg_us=%" PRId64 " elapsed_max_us=%" PRId64 "\n",
            enc_cnt, enc_avg, enc_max,
            ela_cnt, ela_avg, ela_max);
    fflush(stderr);
}

static const int kStatsDumpIntervalSec = 5;
static std::atomic<bool> g_stats_dump_running{false};
static ECLatencyStats g_latency_stats;

static void* stats_dump_thread(void* arg) {
    (void)arg;
    while (g_stats_dump_running.load(std::memory_order_relaxed)) {
        bthread_usleep(kStatsDumpIntervalSec * 1000000L);
        g_latency_stats.dump_and_reset();
    }
    return NULL;
}

void ECManager::start_stats_dump_timer() {
    bool expected = false;
    if (!g_stats_dump_running.compare_exchange_strong(expected, true, std::memory_order_relaxed)) {
        return;
    }
    bthread_t tid;
    if (bthread_start_background(&tid, NULL, stats_dump_thread, NULL) != 0) {
        g_stats_dump_running.store(false, std::memory_order_relaxed);
        LOG(ERROR) << "Failed to start EC stats dump bthread";
    } else {
        LOG(INFO) << "EC stats dump timer started (interval=" << kStatsDumpIntervalSec << "s, via stderr)";
    }
}

// ---- ECManager ----

ECManager::ECManager(int k, int m)
    : _k(k), _m(m), _required_acks(k), _coder(new ErasureCoder(k, m)), _node(NULL) {}

ECManager::~ECManager() {
    delete _coder;
}

void ECManager::init(NodeImpl* node) {
    _node = node;
    start_stats_dump_timer();
}

bool ECManager::store_chunk(const std::string& source_shard, int64_t height, int index,
                            int64_t term, int64_t ec_seq, const std::string& data) {
    // [EC-DBG] throttled: confirm what the target node actually receives.
    static std::atomic<int64_t> _sc_counter{0};
    int64_t _sc = _sc_counter.fetch_add(1, std::memory_order_relaxed);
    if (_sc % 50 == 0) {
        LOG(INFO) << "[EC-DBG] store_chunk shard=" << source_shard
                  << " height=" << height << " idx=" << index
                  << " term=" << term << " ec_seq=" << ec_seq
                  << " size=" << data.size() << " total=" << _sc;
    }
    std::unique_lock<std::mutex> lock(_chunk_mutex);
    StoredChunk& slot = _chunks_storage[source_shard][height][index];

    // Empty slot: accept any tag. This is also the path taken by the
    // BlockchainService EC RPC, whose request carries no tag (0,0); it can fill
    // an empty slot but can never overwrite a tagged generation.
    if (slot.data.empty()) {
        slot.term = term;
        slot.ec_seq = ec_seq;
        slot.data = data;
        return true;
    }

    if (slot.term > term) {
        return false;
    }
    if (slot.term == term) {
        if (slot.ec_seq > ec_seq) {
            return false;
        }
        if (slot.ec_seq == ec_seq) {
            // Idempotent retry of the same attempt: accept only the same bytes.
            return slot.data == data;
        }
    }
    slot.term = term;
    slot.ec_seq = ec_seq;
    slot.data = data;
    return true;
}

std::string ECManager::get_chunk(const std::string& source_shard, int64_t height, int index,
                                 int64_t* term, int64_t* ec_seq) {
    if (term) *term = 0;
    if (ec_seq) *ec_seq = 0;
    std::unique_lock<std::mutex> lock(_chunk_mutex);
    auto sit = _chunks_storage.find(source_shard);
    if (sit != _chunks_storage.end()) {
        auto hit = sit->second.find(height);
        if (hit != sit->second.end()) {
            auto iit = hit->second.find(index);
            if (iit != hit->second.end()) {
                if (!iit->second.data.empty()) {
                    if (term) *term = iit->second.term;
                    if (ec_seq) *ec_seq = iit->second.ec_seq;
                    return iit->second.data;
                }
            }
        }
    }
    // [EC-DBG] recovery probe MISS — distinguish "node has no chunk" from "RPC failed".
    LOG(INFO) << "[EC-DBG] get_chunk MISS shard=" << source_shard
              << " height=" << height << " idx=" << index
              << " heights_held=" << (sit == _chunks_storage.end() ? 0 : (int)sit->second.size());
    return "";
}

bool ECManager::verify_reconstruction(const std::string& original_data, int64_t height, const std::string& self_shard, const std::vector<std::string>& original_chunks, const std::vector<std::pair<PeerId, std::string>>& peers) {
    std::vector<std::string> fetched_chunks;
    std::vector<int> fetched_indices;

    for (size_t i = 0; i < peers.size(); ++i) {
        brpc::Channel channel;
        brpc::ChannelOptions ec_opt;
        ec_opt.connect_timeout_ms = FLAGS_raft_rpc_channel_connect_timeout_ms;
        ec_opt.timeout_ms = -1;
        if (channel.Init(peers[i].first.addr, &ec_opt) != 0) continue;

        RaftService_Stub stub(&channel);
        brpc::Controller cntl;
        GetChunkRequest request;
        request.set_block_height(height);
        request.set_chunk_index(i);
        request.set_source_shard(self_shard);
        request.set_group_id(peers[i].second);
        request.set_peer_id(peers[i].first.to_string());
        if (!rpc_auth::sign(&request)) {
            continue;
        }

        GetChunkResponse response;
        stub.get_chunk(&cntl, &request, &response, NULL);

        if (!cntl.Failed() && rpc_auth::verify(response) && response.success()) {
            fetched_chunks.push_back(response.chunk_data());
            fetched_indices.push_back(i);
            if (fetched_chunks.size() >= (size_t)_k) break;
        }
    }

    if (fetched_chunks.size() >= (size_t)_k) {
        std::string decoded_data;
        const int chunk_size = (int)fetched_chunks[0].size();

        if (_coder->decode(fetched_chunks, fetched_indices, chunk_size, decoded_data)) {
            if (decoded_data.size() >= original_data.size()) {
                std::string recovered_block = decoded_data.substr(0, original_data.size());

                if (recovered_block == original_data) {
                    LOG(INFO) << "EC Verification Success: Decoded data matches original block for height " << height;
                    return true;
                } else {
                    LOG(ERROR) << "EC Verification Failed: Content mismatch for height " << height;
                }
            } else {
                LOG(ERROR) << "EC Verification Failed: Decoded size smaller than original for height " << height;
            }
        } else {
            LOG(ERROR) << "EC Verification Failed: Decode error for height " << height;
        }
    } else {
        LOG(ERROR) << "EC Verification Failed: Not enough chunks (" << fetched_chunks.size() << "/" << _k << ") for height " << height;
    }
    return false;
}

// ======== Synchronous EC availability gate (runs AFTER consensus) ========
//
// Every chunk of one attempt carries the same (term, ec_seq) tag. Holders keep
// the largest tag per slot, so a late StoreChunk from a deposed leader or an
// earlier attempt can never mix into the generation that actually got committed.
// Recovery groups by this tag and decodes only the newest group.

namespace {

// Persistent channel cache for outbound StoreChunk RPCs so distributing N
// chunks (e.g. N=1000) reuses TCP connections instead of dialing N fresh
// channels per committed block. brpc::Channel is thread-safe for concurrent use.
std::shared_ptr<brpc::Channel> send_channel(const PeerId& peer) {
    static std::mutex mu;
    static std::map<std::string, std::shared_ptr<brpc::Channel>> cache;
    const std::string key = peer.to_string();
    std::lock_guard<std::mutex> guard(mu);
    auto it = cache.find(key);
    if (it != cache.end()) {
        return it->second;
    }
    std::shared_ptr<brpc::Channel> ch(new brpc::Channel());
    brpc::ChannelOptions opt;
    opt.connect_timeout_ms = FLAGS_raft_rpc_channel_connect_timeout_ms;
    opt.timeout_ms = -1;  // per-RPC deadline is set on brpc::Controller
    if (ch->Init(peer.addr, &opt) != 0) {
        return std::shared_ptr<brpc::Channel>();
    }
    cache[key] = ch;
    return ch;
}

// Shared by every send bthread of one attempt. The barrier returns as soon as
// |required_acks| chunks are accepted, so the context must outlive the caller:
// each in-flight send holds a shared_ptr and the last one frees it. The chunks
// live here (not on the barrier's stack) for the same reason.
struct BarrierCtx {
    std::vector<std::string> chunks;
    std::atomic<int> acks{0};
    std::atomic<int> inflight{0};
};

struct ChunkSendArg {
    std::shared_ptr<BarrierCtx> ctx;
    PeerId peer;
    std::string holder_group;
    std::string source_shard;
    int64_t height;
    int chunk_index;
    int64_t term;
    int64_t ec_seq;
    int64_t deadline_us;
};

void* chunk_send_bthread(void* varg) {
    std::unique_ptr<ChunkSendArg> a((ChunkSendArg*)varg);
    BarrierCtx* ctx = a->ctx.get();
    bool ok = false;
    do {
        int64_t remaining_ms = (a->deadline_us - butil::gettimeofday_us()) / 1000;
        if (remaining_ms <= 0) {
            break;
        }
        if (remaining_ms > 0x7fffffffLL) {
            remaining_ms = 0x7fffffffLL;
        }

        std::shared_ptr<brpc::Channel> ch = send_channel(a->peer);
        if (!ch) {
            LOG(WARNING) << "[EC] Fail to init cached channel to " << a->peer;
            break;
        }

        RaftService_Stub stub(ch.get());
        brpc::Controller cntl;
        cntl.set_timeout_ms((int)remaining_ms);
        cntl.set_max_retry(0);
        StoreChunkRequest request;
        request.set_block_height(a->height);
        request.set_chunk_index(a->chunk_index);
        request.set_chunk_data(ctx->chunks[a->chunk_index]);
        request.set_source_shard(a->source_shard);
        request.set_group_id(a->holder_group);
        request.set_peer_id(a->peer.to_string());
        request.set_term(a->term);
        request.set_ec_seq(a->ec_seq);
        if (!rpc_auth::sign(&request)) {
            LOG(WARNING) << "[EC] store_chunk failed to ECDSA-sign height=" << a->height
                         << " chunk=" << a->chunk_index << " to " << a->peer;
            break;
        }

        StoreChunkResponse response;
        stub.store_chunk(&cntl, &request, &response, NULL);

        if (!cntl.Failed()) {
            if (!rpc_auth::verify(response)) {
                LOG(WARNING) << "[EC] store_chunk response ECDSA verification failed height="
                             << a->height << " chunk=" << a->chunk_index << " from " << a->peer;
            } else if (response.success()) {
                ok = true;
            } else {
                LOG(WARNING) << "[EC] store_chunk rejected/failed height=" << a->height
                             << " chunk=" << a->chunk_index << " to " << a->peer
                             << " err=holder rejected (stale generation)";
            }
        } else {
            LOG(WARNING) << "[EC] store_chunk rejected/failed height=" << a->height
                         << " chunk=" << a->chunk_index << " to " << a->peer
                         << " err=" << cntl.ErrorText();
        }
    } while (false);

    if (ok) {
        ctx->acks.fetch_add(1, std::memory_order_relaxed);
    }
    ctx->inflight.fetch_sub(1, std::memory_order_relaxed);
    return NULL;
}

}  // namespace

bool ECManager::encode_and_distribute_sync(
        const std::string& data, int64_t block_height,
        const std::vector<std::pair<PeerId, std::string>>& peers,
        const std::string& group_id, int64_t term, int64_t ec_seq,
        int required_acks, int64_t timeout_ms) {
    const int64_t start_us = butil::gettimeofday_us();

    std::shared_ptr<BarrierCtx> ctx = std::make_shared<BarrierCtx>();
    if (!_coder->encode(data, ctx->chunks)) {
        LOG(WARNING) << "[EC] encode failed at height=" << block_height;
        return false;
    }
    g_latency_stats.record_encode_us(butil::gettimeofday_us() - start_us);

    if (required_acks <= 0) {
        required_acks = _k;
    }
    const int targets = std::min((int)ctx->chunks.size(), (int)peers.size());
    if (targets < required_acks) {
        LOG(ERROR) << "[EC] not enough holders at height=" << block_height
                   << ": targets=" << targets << " required=" << required_acks;
        return false;
    }

    const int64_t deadline_us = start_us + timeout_ms * 1000;
    ctx->inflight.store(targets, std::memory_order_relaxed);
    for (int i = 0; i < targets; ++i) {
        ChunkSendArg* a = new ChunkSendArg();
        a->ctx = ctx;
        a->peer = peers[i].first;
        a->holder_group = peers[i].second;
        a->source_shard = group_id;
        a->height = block_height;
        a->chunk_index = i;
        a->term = term;
        a->ec_seq = ec_seq;
        a->deadline_us = deadline_us;
        bthread_t tid;
        if (bthread_start_background(&tid, NULL, chunk_send_bthread, a) != 0) {
            chunk_send_bthread(a);   // cannot start a bthread: send inline
        }
    }

    // Threshold semantics: return on the K-th accepted chunk, not on the
    // slowest holder. Outstanding sends keep running; they are harmless (the
    // same generation, and a newer attempt uses a larger ec_seq).
    while (ctx->acks.load(std::memory_order_relaxed) < required_acks &&
           ctx->inflight.load(std::memory_order_relaxed) > 0) {
        if (butil::gettimeofday_us() >= deadline_us) {
            break;
        }
        bthread_usleep(200);
    }

    const int acks = ctx->acks.load(std::memory_order_relaxed);
    const int64_t elapsed_us = butil::gettimeofday_us() - start_us;
    g_latency_stats.record_elapsed_us(elapsed_us);

    LOG(INFO) << "[EC-DBG] barrier height=" << block_height
              << " term=" << term << " ec_seq=" << ec_seq
              << " acks=" << acks << "/" << targets
              << " required=" << required_acks
              << " elapsed_us=" << elapsed_us;

    if (acks < required_acks) {
        LOG(WARNING) << "[EC] barrier FAILED at height=" << block_height
                     << ": " << acks << "/" << required_acks
                     << " ACKs — availability proof withheld";
        return false;
    }
    {
        std::lock_guard<std::mutex> lock(_barrier_mutex);
        _last_barrier[block_height] = BarrierInfo{term, ec_seq, acks};
    }
    return true;
}

bool ECManager::get_barrier_info(int64_t block_height,
                                 int64_t* term, int64_t* ec_seq, int* acked) const {
    std::lock_guard<std::mutex> lock(_barrier_mutex);
    auto it = _last_barrier.find(block_height);
    if (it == _last_barrier.end()) {
        return false;
    }
    if (term) *term = it->second.term;
    if (ec_seq) *ec_seq = it->second.ec_seq;
    if (acked) *acked = it->second.acked;
    return true;
}

// ======== Shard Recovery Implementation ========

// ---- Recovery channel cache ------------------------------------------------
// reconstruct_block() runs once per block (thousands of times per recovery).
// Creating a brpc::Channel per chunk fetch means a fresh TCP connect every time;
// caching by peer keeps the connections alive across blocks. brpc::Channel is
// safe for concurrent use, which the parallel fetch below relies on.
static std::shared_ptr<brpc::Channel> recovery_channel(const PeerId& peer) {
    static std::mutex mu;
    static std::map<std::string, std::shared_ptr<brpc::Channel>> cache;
    const std::string key = peer.to_string();
    std::lock_guard<std::mutex> guard(mu);
    auto it = cache.find(key);
    if (it != cache.end()) {
        return it->second;
    }
    std::shared_ptr<brpc::Channel> ch(new brpc::Channel());
    brpc::ChannelOptions opt;
    opt.connect_timeout_ms = 500;   // short timeout for recovery: 500ms per peer
    opt.timeout_ms = 2000;          // RPC timeout
    if (ch->Init(peer.addr, &opt) != 0) {
        return std::shared_ptr<brpc::Channel>();
    }
    cache[key] = ch;
    return ch;
}

// One chunk fetch. Runs on its own bthread so the K+M fetches of a single block
// overlap instead of costing K+M serial round trips. Uses shared ownership so
// reconstruct_block() can return once enough chunks arrive without waiting on
// slow or unreachable peers.
struct ChunkFetchSlot {
    bool ok = false;
    int chunk_index = 0;
    int64_t term = 0;
    int64_t ec_seq = 0;
    std::string data;
    std::atomic<bool> done{false};
};

struct RecoveryFetchCtx {
    std::string self_shard;
    int64_t height = 0;
    std::vector<std::pair<PeerId, std::string>> peers;
    std::unique_ptr<ChunkFetchSlot[]> slots;
    std::atomic<int> ok_count{0};
    std::atomic<int> inflight{0};
};

struct ChunkFetchArg {
    std::shared_ptr<RecoveryFetchCtx> ctx;
    int slot_index = 0;
    int chunk_index = 0;
    int64_t deadline_us = 0;
};

static void* chunk_fetch_bthread(void* varg) {
    std::unique_ptr<ChunkFetchArg> a((ChunkFetchArg*)varg);
    RecoveryFetchCtx* ctx = a->ctx.get();
    ChunkFetchSlot& slot = ctx->slots[a->slot_index];
    slot.ok = false;
    slot.chunk_index = a->chunk_index;
    slot.term = 0;
    slot.ec_seq = 0;

    int64_t remaining_ms = (a->deadline_us - butil::gettimeofday_us()) / 1000;
    if (remaining_ms > 0) {
        if (remaining_ms > 0x7fffffffLL) {
            remaining_ms = 0x7fffffffLL;
        }
        const auto& target = ctx->peers[a->slot_index];
        std::shared_ptr<brpc::Channel> ch = recovery_channel(target.first);
        if (ch) {
            RaftService_Stub stub(ch.get());
            brpc::Controller cntl;
            cntl.set_timeout_ms((int)remaining_ms);
            cntl.set_max_retry(0);
            GetChunkRequest request;
            request.set_block_height(ctx->height);
            request.set_chunk_index(a->chunk_index);
            request.set_source_shard(ctx->self_shard);
            request.set_group_id(target.second);
            request.set_peer_id(target.first.to_string());
            if (rpc_auth::sign(&request)) {
                GetChunkResponse response;
                stub.get_chunk(&cntl, &request, &response, NULL);
                if (!cntl.Failed() && rpc_auth::verify(response) &&
                    response.success() && !response.chunk_data().empty()) {
                    slot.ok = true;
                    slot.term = response.term();
                    slot.ec_seq = response.ec_seq();
                    slot.data = response.chunk_data();
                } else {
                    LOG(WARNING) << "[Shard-Recovery] chunk fetch failed idx=" << a->chunk_index
                                 << " from " << target.first << " for height=" << ctx->height
                                 << " err=" << (cntl.Failed() ? cntl.ErrorText() : "success=false/empty");
                }
            }
        }
    }

    const bool got_ok = slot.ok;
    slot.done.store(true, std::memory_order_release);
    if (got_ok) {
        ctx->ok_count.fetch_add(1, std::memory_order_release);
    }
    ctx->inflight.fetch_sub(1, std::memory_order_release);
    return NULL;
}

std::string ECManager::reconstruct_block(const std::string& self_shard, int64_t height,
    const std::vector<std::pair<PeerId, std::string>>& peers) {
    if (_coder == NULL || _k <= 0 || peers.empty()) {
        LOG(WARNING) << "[Shard-Recovery] reconstruct_block: invalid params k="
                     << _k << " peers=" << peers.size();
        return "";
    }

    std::vector<std::string> fetched_chunks;
    std::vector<int> fetched_indices;

    // Fetch all K+M candidate chunks CONCURRENTLY and return once enough
    // responses arrive (wait for min(n_try, _required_acks) so Byzantine/stale
    // generations cannot mask the committed 2f+1 quorum, or until all finish /
    // deadline expires).
    const int kpm = _k + _m;
    const int n_try = std::min((int)peers.size(), kpm);
    const int target_ok = std::min(n_try, std::max(_k, _required_acks));
    const int64_t deadline_us = butil::gettimeofday_us() + 2000LL * 1000LL;

    std::shared_ptr<RecoveryFetchCtx> ctx = std::make_shared<RecoveryFetchCtx>();
    ctx->self_shard = self_shard;
    ctx->height = height;
    ctx->peers.assign(peers.begin(), peers.begin() + n_try);
    ctx->slots = std::make_unique<ChunkFetchSlot[]>(n_try);
    ctx->inflight.store(n_try, std::memory_order_relaxed);

    for (int i = 0; i < n_try; ++i) {
        ChunkFetchArg* a = new ChunkFetchArg();
        a->ctx = ctx;
        a->slot_index = i;
        a->chunk_index = i % kpm;
        a->deadline_us = deadline_us;
        bthread_t tid;
        if (bthread_start_background(&tid, NULL, chunk_fetch_bthread, a) != 0) {
            chunk_fetch_bthread(a);   // cannot start a bthread: fetch inline
        }
    }

    while (ctx->ok_count.load(std::memory_order_acquire) < target_ok &&
           ctx->inflight.load(std::memory_order_acquire) > 0) {
        if (butil::gettimeofday_us() >= deadline_us) {
            break;
        }
        bthread_usleep(200);
    }

    // Group fetched chunks by generation tag. Only read slots whose release
    // flag is set so late bthreads never race with the caller.
    typedef std::pair<int64_t, int64_t> EcTag;
    std::map<EcTag, std::vector<std::pair<int, std::string>>> groups;
    for (int i = 0; i < n_try; ++i) {
        if (ctx->slots[i].done.load(std::memory_order_acquire) && ctx->slots[i].ok) {
            groups[EcTag(ctx->slots[i].term, ctx->slots[i].ec_seq)].push_back(
                std::make_pair(ctx->slots[i].chunk_index, ctx->slots[i].data));
        }
    }

    if (groups.empty()) {
        LOG(WARNING) << "[Shard-Recovery] reconstruct_block height=" << height
                     << ": no chunks fetched";
        return "";
    }
    if (groups.size() > 1) {
        LOG(WARNING) << "[Shard-Recovery] height=" << height << ": "
                     << groups.size()
                     << " EC generations present; decoding only the newest tag";
    }
    std::map<EcTag, std::vector<std::pair<int, std::string>>>::reverse_iterator newest =
            groups.rbegin();
    if (newest->second.size() < (size_t)_k) {
        LOG(ERROR) << "[Shard-Recovery] reconstruct_block height=" << height
                   << " newest generation (term=" << newest->first.first
                   << ", ec_seq=" << newest->first.second << ") has only "
                   << newest->second.size() << "/" << _k
                   << " chunks; refusing to fall back to an older generation";
        return "";
    }
    for (size_t i = 0; i < newest->second.size(); ++i) {
        fetched_indices.push_back(newest->second[i].first);
        fetched_chunks.push_back(newest->second[i].second);
    }

    // Decode using the collected chunks
    std::string decoded_data;
    int chunk_size = 0;
    // chunk size is derived from the first fetched chunk
    if (!fetched_chunks.empty()) {
        chunk_size = (int)fetched_chunks[0].size();
    }
    if (chunk_size == 0) {
        LOG(ERROR) << "[Shard-Recovery] reconstruct_block: zero chunk size for height=" << height;
        return "";
    }

    if (_coder->decode(fetched_chunks, fetched_indices, chunk_size, decoded_data)) {
        // Throttled to every 100th height: at 40 recovering nodes x ~2800 blocks
        // this single line used to emit >100k lines per recovery and made the log
        // fetch the slowest part of the run. Failures below stay unthrottled.
        if (height % 100 == 0) {
            LOG(INFO) << "[Shard-Recovery] reconstruct_block height=" << height
                      << " decoded " << decoded_data.size() << " bytes from "
                      << fetched_chunks.size() << " chunks";
        }
        return decoded_data;
    }

    LOG(ERROR) << "[Shard-Recovery] reconstruct_block height=" << height
               << " decode failed with " << fetched_chunks.size() << " chunks";
    return "";
}

int64_t ECManager::discover_max_height(const std::string& self_shard,
    const std::vector<std::pair<PeerId, std::string>>& peers) {
    if (peers.empty()) {
        LOG(WARNING) << "[Shard-Recovery] discover_max_height: no peers";
        return 0;
    }

    // Use a short-connect-timeout channel for probing
    brpc::ChannelOptions opt;
    opt.connect_timeout_ms = 500;
    opt.timeout_ms = 1000;

    int64_t lo = 0;
    int64_t hi = 1LL << 30;  // ~1 billion — far beyond any realistic experiment

    LOG(INFO) << "[Shard-Recovery] discover_max_height: binary search [0, " << hi << "] via "
              << peers.size() << " peers";

    // [EC-DBG] log the ACTUAL first 6 probe targets — compare against the
    // distribution targets ([EC-DBG] distribute ... targets=) to see whether
    // recovery probes the same nodes that stored the chunks.
    {
        std::string _fp;
        for (size_t _i = 0; _i < peers.size() && _i < 6; ++_i) {
            if (!_fp.empty()) _fp += ",";
            _fp += peers[_i].first.to_string();
        }
        LOG(INFO) << "[Shard-Recovery] discover peers=" << peers.size()
                  << " first6=" << _fp;
    }

    int probes = 0;
    const int max_probes = 60;  // safety limit

    // Number of peers and chunk indices to try per probe height.
    // We try up to K peers each with a different chunk_index so we cover
    // the case where chunk_index=0 was stored on a peer we aren't probing.
    const int try_peers = std::min((int)peers.size(), _k + _m);

    while (lo < hi && probes < max_probes) {
        int64_t mid = (lo + hi + 1) / 2;
        probes++;

        bool found = false;
        // Try try_peers different peers, each with a different chunk_index
        for (int t = 0; t < try_peers && !found; ++t) {
            size_t pi = t % peers.size();
            int chunk_index = t % (_k + _m);

            std::shared_ptr<brpc::Channel> ch = recovery_channel(peers[pi].first);
            if (!ch) {
                continue;  // try next peer
            }

            RaftService_Stub stub(ch.get());
            brpc::Controller cntl;
            cntl.set_timeout_ms(opt.timeout_ms);
            cntl.set_max_retry(0);
            GetChunkRequest request;
            request.set_block_height(mid);
            request.set_chunk_index(chunk_index);
            request.set_source_shard(self_shard);
            request.set_group_id(peers[pi].second);
            request.set_peer_id(peers[pi].first.to_string());
            if (!rpc_auth::sign(&request)) {
                continue;
            }

            GetChunkResponse response;
            stub.get_chunk(&cntl, &request, &response, NULL);

            // [EC-DBG] per-probe result — distinguish RPC failure from "no chunk".
            bool sig_ok = false;
            if (cntl.Failed()) {
                LOG(INFO) << "[Shard-Recovery] probe h=" << mid << " t=" << t
                          << " peer=" << peers[pi].first << " chunk=" << chunk_index
                          << " RPC_FAIL(" << cntl.ErrorCode() << ") " << cntl.ErrorText();
            } else if (!(sig_ok = rpc_auth::verify(response))) {
                LOG(WARNING) << "[Shard-Recovery] probe h=" << mid << " t=" << t
                             << " peer=" << peers[pi].first << " chunk=" << chunk_index
                             << " SIG_FAIL";
            } else {
                LOG(INFO) << "[Shard-Recovery] probe h=" << mid << " t=" << t
                          << " peer=" << peers[pi].first << " chunk=" << chunk_index
                          << " success=" << response.success();
            }

            if (!cntl.Failed() && sig_ok && response.success()) {
                found = true;
            }
        }

        if (found) {
            lo = mid;  // chunk exists → heights up to mid are recoverable
            LOG(INFO) << "[Shard-Recovery] discover_max_height probe h=" << mid << " OK → lo=" << lo;
        } else {
            hi = mid - 1;  // chunk missing → max height is lower
            LOG(INFO) << "[Shard-Recovery] discover_max_height probe h=" << mid << " MISS → hi=" << hi;
        }
    }

    LOG(INFO) << "[Shard-Recovery] discover_max_height = " << lo
              << " (probes=" << probes << ")";
    return lo;
}

} // namespace braft
