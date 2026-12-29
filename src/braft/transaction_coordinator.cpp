#include "braft/transaction_coordinator.h"
#include "braft/crypto_auth.h"
#include "braft/node.h"
#include "braft/raft.pb.h"
#include "braft/route_table.h"
#include <brpc/channel.h>
#include <butil/logging.h>
#include <butil/time.h>
#include <bthread/bthread.h>
#include <gflags/gflags.h>

DEFINE_int32(two_pc_rpc_timeout_ms, 2000, "Timeout for 2PC prepare/commit/abort RPCs.");
DEFINE_int32(two_pc_retry_backoff_us, 2000, "Backoff after transient 2PC RPC failure.");
DEFINE_int32(two_pc_finish_timeout_ms, 60000,
             "How long the decision-delivery thread keeps retrying Commit/Abort "
             "before leaving the transaction pending for the next leader.");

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

// First half of the cross-shard protocol: PREPARE the participant.
//
// The prepare outcome is the decision. It is written to the source shard's own
// Raft log as a CommitRequest/AbortRequest record with finalize=false. Only
// when that record APPLIES does the FSM call finish(), which talks to the
// participant. This ordering is what makes "no decision => no commit was ever
// sent" true, so a replacement leader may safely abort an undecided tx.
void TransactionCoordinator::run_coordinator(std::string tx_id, std::string tx_data, std::string target_shard, std::string peer_conf) {
    PrepareRequest prepare_req;
    prepare_req.set_tx_id(tx_id);
    prepare_req.set_group_id(target_shard);
    prepare_req.set_tx_data(tx_data);
    prepare_req.set_coordinator_shard(_node->node_id().group_id);

    bool prepare_ok = false;
    int prep_retries = 0;
    while (true) {
        if (prep_retries++ > 5) {
            LOG(WARNING) << "2PC Prepare failed 5 times to " << target_shard
                         << ", logging ABORT decision tx=" << tx_id;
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
        if (!channel) {
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
            continue;
        }

        prepare_req.set_peer_id(leader.to_string());
        if (!rpc_auth::sign(&prepare_req)) {
            LOG(ERROR) << "2PC Prepare failed to ECDSA-sign request tx=" << tx_id;
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
            continue;
        }
        RaftService_Stub stub(channel.get());
        brpc::Controller cntl;
        cntl.set_timeout_ms(FLAGS_two_pc_rpc_timeout_ms);
        PrepareResponse response;
        stub.prepare(&cntl, &prepare_req, &response, NULL);

        if (!cntl.Failed()) {
            if (!rpc_auth::verify(response)) {
                LOG(WARNING) << "2PC Prepare response ECDSA signature verification failed from "
                             << target_shard << " tx=" << tx_id;
                bthread_usleep(FLAGS_two_pc_retry_backoff_us);
                continue;
            }
            if (response.vote()) {
                if (FLAGS_require_twopc_proof) {
                    if (!response.has_prepare_proof() ||
                        !rpc_auth::verify_twopc_proof(response.prepare_proof(),
                                                      tx_id,
                                                      rpc_auth::TWOPC_PROOF_PREPARE,
                                                      target_shard)) {
                        LOG(WARNING) << "2PC Prepare response missing/invalid TwoPCProof from "
                                     << target_shard << " tx=" << tx_id;
                        bthread_usleep(FLAGS_two_pc_retry_backoff_us);
                        continue;
                    }
                }
                prepare_ok = true;
                break;
            } else {
                LOG(WARNING) << "2PC Prepare rejected by " << target_shard;
                break;
            }
        } else {
            LOG(WARNING) << "2PC Prepare failed to " << target_shard << ": " << cntl.ErrorText();
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
        }
    }

    if (prepare_ok) {
        CommitRequest self_commit;
        self_commit.set_tx_id(tx_id);
        self_commit.set_group_id(_node->node_id().group_id);
        self_commit.set_peer_id(_node->node_id().peer_id.to_string());
        self_commit.set_finalize(false);
        std::string self_data;
        self_commit.SerializeToString(&self_data);
        _node->block_producer()->add_commit(self_data);
        LOG(INFO) << "2PC decision=COMMIT logged tx=" << tx_id;
    } else {
        AbortRequest self_abort;
        self_abort.set_tx_id(tx_id);
        self_abort.set_group_id(_node->node_id().group_id);
        self_abort.set_peer_id(_node->node_id().peer_id.to_string());
        self_abort.set_finalize(false);
        std::string self_data;
        self_abort.SerializeToString(&self_data);
        _node->block_producer()->add_abort(self_data);
        LOG(INFO) << "2PC decision=ABORT logged tx=" << tx_id;
    }
}

struct FinishArgs {
    TransactionCoordinator* coordinator;
    std::string tx_id;
    std::string target_shard;
    std::string peer_conf;
    bool committed;
    std::string proof_data;
};

void TransactionCoordinator::finish(const std::string& tx_id,
                                    const std::string& target_shard,
                                    const std::string& peer_conf,
                                    bool committed,
                                    const std::string& proof_data) {
    FinishArgs* args = new FinishArgs{this, tx_id, target_shard, peer_conf, committed, proof_data};
    bthread_t tid;
    if (bthread_start_background(&tid, NULL, finish_thread, args) != 0) {
        LOG(ERROR) << "Fail to start 2PC finish thread for tx=" << tx_id;
        delete args;
    }
}

// Second half: deliver the already-decided outcome to the participant until it
// is durably applied, then enqueue the FINALIZE record.
void* TransactionCoordinator::finish_thread(void* arg) {
    FinishArgs* args = (FinishArgs*)arg;
    TransactionCoordinator* self = args->coordinator;
    const int32_t expected_kind = args->committed
        ? rpc_auth::TWOPC_PROOF_DECISION_COMMIT
        : rpc_auth::TWOPC_PROOF_DECISION_ABORT;
    TwoPCProof decision_proof;
    bool has_proof = false;
    if (!args->proof_data.empty()) {
        if (decision_proof.ParseFromString(args->proof_data) &&
            rpc_auth::verify_twopc_proof(decision_proof,
                                         args->tx_id,
                                         expected_kind,
                                         self->_node->node_id().group_id)) {
            has_proof = true;
        } else {
            LOG(ERROR) << "2PC finish rejected invalid decision proof tx=" << args->tx_id;
        }
    }
    if (FLAGS_require_twopc_proof && !has_proof) {
        LOG(ERROR) << "2PC finish refused to release decision without valid TwoPCProof tx="
                   << args->tx_id << " committed=" << args->committed;
        delete args;
        return NULL;
    }
    const int64_t deadline_us =
        butil::gettimeofday_us() + (int64_t)FLAGS_two_pc_finish_timeout_ms * 1000;
    bool acked = false;
    int attempts = 0;

    while (butil::gettimeofday_us() < deadline_us) {
        ++attempts;
        PeerId leader;
        if (rtb::select_leader(args->target_shard, &leader) != 0) {
            rtb::update_configuration(args->target_shard, args->peer_conf);
            rtb::refresh_leader(args->target_shard, 1000);
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
            continue;
        }
        std::shared_ptr<brpc::Channel> channel = self->get_channel(leader);
        if (!channel) {
            bthread_usleep(FLAGS_two_pc_retry_backoff_us);
            continue;
        }
        brpc::Controller cntl;
        cntl.set_timeout_ms(FLAGS_two_pc_rpc_timeout_ms);
        if (args->committed) {
            CommitRequest req;
            req.set_tx_id(args->tx_id);
            req.set_group_id(args->target_shard);
            req.set_peer_id(leader.to_string());
            if (has_proof) {
                *req.mutable_decision_proof() = decision_proof;
            }
            if (!rpc_auth::sign(&req)) {
                LOG(ERROR) << "2PC Commit failed to ECDSA-sign request tx=" << args->tx_id;
                bthread_usleep(FLAGS_two_pc_retry_backoff_us);
                continue;
            }
            CommitResponse resp;
            RaftService_Stub stub(channel.get());
            stub.commit(&cntl, &req, &resp, NULL);
            if (!cntl.Failed()) {
                if (!rpc_auth::verify(resp)) {
                    LOG(WARNING) << "2PC Commit response ECDSA verification failed tx=" << args->tx_id;
                } else if (resp.success()) {
                    acked = true;
                    break;
                }
            }
        } else {
            AbortRequest req;
            req.set_tx_id(args->tx_id);
            req.set_group_id(args->target_shard);
            req.set_peer_id(leader.to_string());
            if (has_proof) {
                *req.mutable_decision_proof() = decision_proof;
            }
            if (!rpc_auth::sign(&req)) {
                LOG(ERROR) << "2PC Abort failed to ECDSA-sign request tx=" << args->tx_id;
                bthread_usleep(FLAGS_two_pc_retry_backoff_us);
                continue;
            }
            AbortResponse resp;
            RaftService_Stub stub(channel.get());
            stub.abort(&cntl, &req, &resp, NULL);
            if (!cntl.Failed()) {
                if (!rpc_auth::verify(resp)) {
                    LOG(WARNING) << "2PC Abort response ECDSA verification failed tx=" << args->tx_id;
                } else if (resp.success()) {
                    acked = true;
                    break;
                }
            }
        }
        LOG(WARNING) << "2PC " << (args->committed ? "commit" : "abort")
                     << " not acked yet tx=" << args->tx_id
                     << " attempt=" << attempts;
        bthread_usleep(FLAGS_two_pc_retry_backoff_us);
    }

    if (!acked) {
        // Do NOT report success and do NOT drop the transaction: the DECISION
        // record stays in the source log and the next leader re-drives it.
        LOG(ERROR) << "2PC finish gave up after " << attempts
                   << " attempt(s) tx=" << args->tx_id
                   << "; decision stays pending for the next leader";
        delete args;
        return NULL;
    }

    // The participant durably applied the outcome: enqueue the FINALIZE record.
    // It replies the client and clears the pending/decided state.
    if (args->committed) {
        CommitRequest fin;
        fin.set_tx_id(args->tx_id);
        fin.set_group_id(self->_node->node_id().group_id);
        fin.set_peer_id(self->_node->node_id().peer_id.to_string());
        fin.set_finalize(true);
        std::string data;
        fin.SerializeToString(&data);
        self->_node->block_producer()->add_commit(data);
    } else {
        AbortRequest fin;
        fin.set_tx_id(args->tx_id);
        fin.set_group_id(self->_node->node_id().group_id);
        fin.set_peer_id(self->_node->node_id().peer_id.to_string());
        fin.set_finalize(true);
        std::string data;
        fin.SerializeToString(&data);
        self->_node->block_producer()->add_abort(data);
    }
    LOG(INFO) << "2PC finalize enqueued tx=" << args->tx_id
              << " committed=" << args->committed;
    delete args;
    return NULL;
}

} // namespace braft
