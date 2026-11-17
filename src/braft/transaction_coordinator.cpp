#include "braft/transaction_coordinator.h"
#include "braft/node.h"
#include "braft/raft.pb.h"
#include "braft/route_table.h"
#include <brpc/channel.h>
#include <butil/logging.h>
#include <bthread/bthread.h>
#include <gflags/gflags.h>

DEFINE_int32(two_pc_rpc_timeout_ms, 2000, "Timeout for 2PC prepare/commit/abort RPCs.");
DEFINE_int32(two_pc_retry_backoff_us, 2000, "Backoff after transient 2PC RPC failure.");

namespace braft {

// Reuse the Raft-level connect timeout so 2PC TCP connections get the same
// 200 ms window as replicator / EC / snapshot channels.
DECLARE_int32(raft_rpc_channel_connect_timeout_ms);

TransactionCoordinator::TransactionCoordinator() : _node(NULL) {}
TransactionCoordinator::~TransactionCoordinator() {}

void TransactionCoordinator::init(NodeImpl* node) {
    _node = node;
}

std::shared_ptr<brpc::Channel> TransactionCoordinator::get_channel(const PeerId& leader) {
    const std::string key = leader.to_string();

    {
        std::lock_guard<std::mutex> lock(_channel_mutex);
        auto it = _channel_cache.find(key);
        if (it != _channel_cache.end()) {
            return it->second;
        }
    }

    std::shared_ptr<brpc::Channel> channel(new brpc::Channel());
    brpc::ChannelOptions co_opt;
    co_opt.connect_timeout_ms = FLAGS_raft_rpc_channel_connect_timeout_ms;
    if (channel->Init(leader.addr, &co_opt) != 0) {
        LOG(WARNING) << "Fail to init 2PC channel to " << leader;
        return std::shared_ptr<brpc::Channel>();
    }

    std::lock_guard<std::mutex> lock(_channel_mutex);
    auto inserted = _channel_cache.emplace(key, channel);
    return inserted.first->second;
}

struct CoordinatorArgs {
    TransactionCoordinator* coordinator;
    std::string tx_id;
    std::string tx_data;
    std::string target_shard;
    std::string peer_conf;
};

// Thread function for the transaction coordinator
// adapt to the bthread signature
// can only accept void* as argument and return void*
static void* coordinator_thread(void* arg) {
    CoordinatorArgs* args = (CoordinatorArgs*)arg;
    args->coordinator->run_coordinator(
        args->tx_id,
        args->tx_data,
        args->target_shard,
        args->peer_conf
    );
    delete args;
    return NULL;
}

// Start the transaction coordinator thread
void TransactionCoordinator::start(const std::string& tx_id,
                                   const std::string& tx_data,
                                   const std::string& target_shard,
                                   const std::string& peer_conf) {
    CoordinatorArgs* args = new CoordinatorArgs{this, tx_id, tx_data, target_shard, peer_conf};
    bthread_t tid;
    if (bthread_start_background(&tid, NULL, coordinator_thread, args) != 0) {
        LOG(ERROR) << "Fail to start coordinator thread";
        delete args;
    }
}

// The main logic of the transaction coordinator
void TransactionCoordinator::run_coordinator(std::string tx_id, std::string tx_data, std::string target_shard, std::string peer_conf) {
    // 1. Send Prepare
    PrepareRequest prepare_req;
    prepare_req.set_tx_id(tx_id);
    prepare_req.set_group_id(target_shard);
    prepare_req.set_tx_data(tx_data);
    prepare_req.set_coordinator_shard(_node->node_id().group_id);

    int64_t start_ts = butil::gettimeofday_us();
    bool prepare_ok = false;
    bool success = false;
    int prep_retries = 0;
    while (true) {
        if (prep_retries++ > 5) {
            LOG(WARNING) << "2PC Prepare failed 5 times to " << target_shard << ", aborting tx=" << tx_id;
            break;
        }
        PeerId leader;
        // Select leader for the target shard
        if (rtb::select_leader(target_shard, &leader) != 0) {
            // Failed to select leader, update configuration and retry
            rtb::update_configuration(target_shard, peer_conf);
            rtb::refresh_leader(target_shard, 1000);
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
            continue;
        }

        // Reuse brpc channels to avoid per-transaction connection churn.
        std::shared_ptr<brpc::Channel> channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
            continue;
        }

        // Let the leader be the coordinator peer
        prepare_req.set_peer_id(leader.to_string());
        RaftService_Stub stub(channel.get());
        brpc::Controller cntl;
        cntl.set_timeout_ms(FLAGS_two_pc_rpc_timeout_ms);
        PrepareResponse response;
        stub.prepare(&cntl, &prepare_req, &response, NULL);

        if (!cntl.Failed()) {
            if (response.vote()) {
                prepare_ok = true;
                break;
            } else {
                LOG(WARNING) << "2PC Prepare rejected by " << target_shard;
                break; // Abort
            }
        } else {
            LOG(WARNING) << "2PC Prepare failed to " << target_shard << ": " << cntl.ErrorText();
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
        }
    }

    if (prepare_ok) {
        // 2. Send Commit
        CommitRequest commit_req;
        commit_req.set_tx_id(tx_id);
        commit_req.set_group_id(target_shard);

        int com_retries = 0;
        while (true) {
            if (com_retries++ > 15) { // 15s max for commit
                 LOG(ERROR) << "FATAL: 2PC Commit failed to deliver to " << target_shard << " after 15 retries, giving up to avoid zombie bthread";
                 break;
            }
            PeerId leader;
            if (rtb::select_leader(target_shard, &leader) != 0) {
                rtb::update_configuration(target_shard, peer_conf);
                rtb::refresh_leader(target_shard, 1000);
                bthread_usleep(FLAGS_two_pc_retry_backoff_us);
                continue;
            }
            std::shared_ptr<brpc::Channel> channel = get_channel(leader);
            if (!channel) { bthread_usleep(FLAGS_two_pc_retry_backoff_us); continue; }
            commit_req.set_peer_id(leader.to_string());
            RaftService_Stub stub(channel.get());
            brpc::Controller cntl;
            cntl.set_timeout_ms(FLAGS_two_pc_rpc_timeout_ms);
            CommitResponse response;
            stub.commit(&cntl, &commit_req, &response, NULL);
            if (!cntl.Failed() && response.success()) break;
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
        }
        // Notify coordinator shard to clean up coordinator-side pending entry (prevents memory leak).
        {
            CommitRequest self_commit;
            self_commit.set_tx_id(tx_id);
            self_commit.set_group_id(_node->node_id().group_id);
            self_commit.set_peer_id(_node->node_id().peer_id.to_string());
            std::string self_data;
            self_commit.SerializeToString(&self_data);
            _node->block_producer()->add_commit(self_data);
        }
        success = true;
        LOG(INFO) << "2PC Transaction " << tx_id << " Committed. Self-commit to group=" << _node->node_id().group_id << " is_leader=" << _node->is_leader();
    } else {
        // Notify coordinator shard to refund sender (self-abort triggers coordinator-side rollback).
        {
            AbortRequest self_abort;
            self_abort.set_tx_id(tx_id);
            self_abort.set_group_id(_node->node_id().group_id);
            self_abort.set_peer_id(_node->node_id().peer_id.to_string());
            std::string self_data;
            self_abort.SerializeToString(&self_data);
            _node->block_producer()->add_abort(self_data);
        }
        // 3. Send Abort to participant
        AbortRequest abort_req;
        abort_req.set_tx_id(tx_id);
        abort_req.set_group_id(target_shard);

        int abt_retries = 0;
        while (true) {
            if (abt_retries++ > 5) {
                 LOG(ERROR) << "2PC Abort failed to deliver to " << target_shard << " after 5 retries, giving up";
                 break;
            }
            PeerId leader;
            if (rtb::select_leader(target_shard, &leader) != 0) {
                rtb::update_configuration(target_shard, peer_conf);
                rtb::refresh_leader(target_shard, 1000);
                bthread_usleep(FLAGS_two_pc_retry_backoff_us);
                continue;
            }
            std::shared_ptr<brpc::Channel> channel = get_channel(leader);
            if (!channel) { bthread_usleep(FLAGS_two_pc_retry_backoff_us); continue; }
            abort_req.set_peer_id(leader.to_string());
            RaftService_Stub stub(channel.get());
            brpc::Controller cntl;
            cntl.set_timeout_ms(FLAGS_two_pc_rpc_timeout_ms);
            AbortResponse response;
            stub.abort(&cntl, &abort_req, &response, NULL);
            if (!cntl.Failed() && response.success()) break;
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
        }
        success = false;
        LOG(ERROR) << "2PC Transaction " << tx_id << " Aborted.";
    }
}

} // namespace braft
