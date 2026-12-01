// Copyright (c) 2015 Baidu.com, Inc. All Rights Reserved
// 
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// 
//     http://www.apache.org/licenses/LICENSE-2.0
// 
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Authors: Zhangyi Chen(chenzhangyi01@baidu.com)

#include <butil/scoped_lock.h>
#include <bvar/latency_recorder.h>
#include <bthread/unstable.h>
#include <gflags/gflags.h>
#include "braft/ballot_box.h"
#include "braft/util.h"
#include "braft/fsm_caller.h"
#include "braft/closure_queue.h"

// [gearbox] Log-commit quorum as a ratio of the shard size.
//
// Gearbox raises the commit threshold above Raft's majority (m/2+1) so a shard
// stays safe when its replicas are NOT assumed trustworthy (no TEE). Two
// quorums of size q intersect in at least 2q-m nodes, so raising q is what buys
// Byzantine tolerance: at the majority that intersection is only ~2 nodes and a
// single lying replica can fork the shard.
//
// Threshold: q = floor(m * ratio) + 1. At ratio = 0.5 this is exactly m/2+1, so
// no non-zero ratio can silently drop below the majority.
//
// Scope: log-commit only. Ballot is shared with the election path
// (NodeImpl::VoteBallotCtx), which deliberately keeps the plain majority.
//
// NOTE: defined at global scope, NOT inside namespace braft -- the example
// servers declare this flag at global scope (DECLARE_double(gearbox_quorum_ratio)),
// and a definition inside namespace braft would land in braft::fLD:: and fail
// to resolve.
DEFINE_double(gearbox_quorum_ratio, 0.0,
              "Gearbox log-commit quorum ratio: q = floor(m*ratio)+1. "
              "0 (default) = standard Raft majority. Elections unaffected.");

namespace braft {

BallotBox::BallotBox()
    : _waiter(NULL)
    , _closure_queue(NULL)
    , _last_committed_index(0)
    , _pending_index(0)
{
}

BallotBox::~BallotBox() {
    clear_pending_tasks();
}

int BallotBox::init(const BallotBoxOptions &options) {
    if (options.waiter == NULL || options.closure_queue == NULL) {
        LOG(ERROR) << "waiter is NULL";
        return EINVAL;
    }
    _waiter = options.waiter;
    _closure_queue = options.closure_queue;
    return 0;
}

int BallotBox::commit_at(
        int64_t first_log_index, int64_t last_log_index, const PeerId& peer) {
    // FIXME(chenzhangyi01): The cricital section is unacceptable because it 
    // blocks all the other Replicators and LogManagers
    std::unique_lock<raft_mutex_t> lck(_mutex);
    if (_pending_index == 0) {
        return EINVAL;
    }
    if (last_log_index < _pending_index) {
        return 0;
    }
    if (last_log_index >= _pending_index + (int64_t)_pending_meta_queue.size()) {
        return ERANGE;
    }

    int64_t last_committed_index = 0;
    const int64_t start_at = std::max(_pending_index, first_log_index);
    Ballot::PosHint pos_hint;
    for (int64_t log_index = start_at; log_index <= last_log_index; ++log_index) {
        Ballot& bl = _pending_meta_queue[log_index - _pending_index];
        pos_hint = bl.grant(peer, pos_hint);
        if (bl.granted()) {
            last_committed_index = log_index;
        }
    }

    if (last_committed_index == 0) {
        return 0;
    }

    if (last_committed_index < _pending_index) {
        return 0;
    }

    // When removing a peer off the raft group which contains even number of
    // peers, the quorum would decrease by 1, e.g. 3 of 4 changes to 2 of 3. In
    // this case, the log after removal may be committed before some previous
    // logs, since we use the new configuration to deal the quorum of the
    // removal request, we think it's safe to commit all the uncommitted
    // previous logs, which is not well proved right now
    // TODO: add vlog when committing previous logs
    {
        // Lock-free Raft quorum latency dump (bypasses glog mutex).
        // Measured from Ballot creation (append_pending_task) to first actual
        // commit. EC is no longer part of this path: chunks must be ACKed
        // before the entry is ever appended (see BlockProducer's EC barrier).
        int64_t commit_start_us = _pending_meta_queue[last_committed_index - _pending_index].start_time_us;
        int64_t commit_elapsed_us = butil::gettimeofday_us() - commit_start_us;
        static std::atomic<int64_t> raft_count{0};
        static std::atomic<int64_t> raft_total_us{0};
        static std::atomic<int64_t> raft_max_us{0};
        int64_t c = raft_count.fetch_add(1, std::memory_order_relaxed) + 1;
        raft_total_us.fetch_add(commit_elapsed_us, std::memory_order_relaxed);
        int64_t prev = raft_max_us.load(std::memory_order_relaxed);
        while (commit_elapsed_us > prev &&
               !raft_max_us.compare_exchange_weak(prev, commit_elapsed_us,
                   std::memory_order_relaxed, std::memory_order_relaxed)) {}
        if (c % 100 == 0) {
            int64_t cnt = 100;
            int64_t total = raft_total_us.exchange(0, std::memory_order_relaxed);
            int64_t max_val = raft_max_us.exchange(0, std::memory_order_relaxed);
            int64_t avg = total / cnt;
            fprintf(stderr,
                    "[Raft-Stats] raft_quorum_samples=%" PRId64
                    " raft_quorum_avg_us=%" PRId64
                    " raft_quorum_max_us=%" PRId64 "\n",
                    cnt, avg, max_val);
            fflush(stderr);
        }
    }
    for (int64_t index = _pending_index; index <= last_committed_index; ++index) {
        _pending_meta_queue.pop_front();
    }
   
    _pending_index = last_committed_index + 1;
    _last_committed_index.store(last_committed_index, butil::memory_order_relaxed);
    lck.unlock();
    // The order doesn't matter
    _waiter->on_committed(last_committed_index);
    return 0;
}

int BallotBox::clear_pending_tasks() {
    std::deque<Ballot> saved_meta;
    {
        BAIDU_SCOPED_LOCK(_mutex);
        saved_meta.swap(_pending_meta_queue);
        _pending_index = 0;
    }
    _closure_queue->clear();
    return 0;
}

int BallotBox::reset_pending_index(int64_t new_pending_index) {
    BAIDU_SCOPED_LOCK(_mutex);
    CHECK(_pending_index == 0 && _pending_meta_queue.empty())
        << "pending_index " << _pending_index << " pending_meta_queue " 
        << _pending_meta_queue.size();
    CHECK_GT(new_pending_index, _last_committed_index.load(
                                    butil::memory_order_relaxed));
    _pending_index = new_pending_index;
    _closure_queue->reset_first_index(new_pending_index);
    return 0;
}

int BallotBox::append_pending_task(const Configuration& conf, const Configuration* old_conf, Closure* closure) {
    Ballot bl;
    if (bl.init(conf, old_conf) != 0) {
        CHECK(false) << "Fail to init ballot";
        return -1;
    }
    // [gearbox] Raise the commit threshold above the majority when configured.
    // Done here, before the Ballot is queued: _quorum is still the full
    // threshold (grant() only runs later, inside commit_at/check_and_commit).
    bl.apply_quorum_ratio(FLAGS_gearbox_quorum_ratio);
    bl.start_time_us = butil::gettimeofday_us();

    BAIDU_SCOPED_LOCK(_mutex);
    CHECK(_pending_index > 0);
    _pending_meta_queue.push_back(Ballot());
    _pending_meta_queue.back().swap(bl);
    _closure_queue->append_pending_closure(closure);
    return 0;
}

int BallotBox::set_last_committed_index(int64_t last_committed_index) {
    // FIXME: it seems that lock is not necessary here
    std::unique_lock<raft_mutex_t> lck(_mutex);
    if (_pending_index != 0 || !_pending_meta_queue.empty()) {
        CHECK(last_committed_index < _pending_index)
            << "node changes to leader, pending_index=" << _pending_index
            << ", parameter last_committed_index=" << last_committed_index;
        return -1;
    }
    if (last_committed_index < 
            _last_committed_index.load(butil::memory_order_relaxed)) {
        return EINVAL;
    }
    if (last_committed_index > _last_committed_index.load(butil::memory_order_relaxed)) {
        _last_committed_index.store(last_committed_index, butil::memory_order_relaxed);
        lck.unlock();
        _waiter->on_committed(last_committed_index);
    }
    return 0;
}

void BallotBox::describe(std::ostream& os, bool use_html) {
    std::unique_lock<raft_mutex_t> lck(_mutex);
    int64_t committed_index = _last_committed_index;
    int64_t pending_index = 0;
    size_t pending_queue_size = 0;
    if (_pending_index != 0) {
        pending_index = _pending_index;
        pending_queue_size = _pending_meta_queue.size();
    }
    lck.unlock();
    const char *newline = use_html ? "<br>" : "\r\n";
    os << "last_committed_index: " << committed_index << newline;
    if (pending_queue_size != 0) {
        os << "pending_index: " << pending_index << newline;
        os << "pending_queue_size: " << pending_queue_size << newline;
    }
}

void BallotBox::get_status(BallotBoxStatus* status) {
    if (!status) {
        return;
    }
    std::unique_lock<raft_mutex_t> lck(_mutex);
    status->committed_index = _last_committed_index;
    if (_pending_meta_queue.size() != 0) {
        status->pending_index = _pending_index;
        status->pending_queue_size = _pending_meta_queue.size();
    }
}

}  //  namespace braft
