#include "ref_committee.h"

#include <brpc/channel.h>
#include <butil/logging.h>
#include <butil/time.h>
#include <bthread/bthread.h>
#include <gflags/gflags.h>

#include <braft/route_table.h>
#include <braft/raft.pb.h>
#include <braft/tx_crypto.h>

#include "transaction.pb.h"

namespace braft {
// Same connect window the 2PC coordinator uses for its raft-level channels.
DECLARE_int32(raft_rpc_channel_connect_timeout_ms);
}

DEFINE_int32(ref_rpc_timeout_ms, 2000, "Timeout for reference-committee RPCs.");
DEFINE_int32(ref_rpc_retries, 5, "Delivery attempts for reference-committee RPCs.");

namespace transaction {

namespace {

using ::braft::rpc_auth::verify;
using ::transaction::auth::verify;

// One delivery attempt against |leader|; returns true on a clean, verified RPC.
template <typename StubT, typename ReqT, typename RespT, typename MethodT>
bool try_rpc(std::shared_ptr<brpc::Channel> channel,
             const braft::PeerId& leader,
             const ReqT& req,
             RespT* resp,
             MethodT method) {
    StubT stub(channel.get());
    brpc::Controller cntl;
    cntl.set_timeout_ms(FLAGS_ref_rpc_timeout_ms);
    (stub.*method)(&cntl, &req, resp, NULL);
    if (!cntl.Failed() && !verify(*resp)) {
        cntl.SetFailed(EPERM, "ECDSA signature verification failed");
    }
    if (cntl.Failed()) {
        LOG(WARNING) << "RefCommittee RPC to " << leader
                     << " failed: " << cntl.ErrorText();
        return false;
    }
    return true;
}

}  // namespace

RefCommittee::RefCommittee() : _enabled(false), _is_ref(false) {}
RefCommittee::~RefCommittee() {}

void RefCommittee::init(const std::string& ref_conf,
                        const std::string& ref_group,
                        bool is_ref_committee) {
    _ref_conf = ref_conf;
    _ref_group = ref_group.empty() ? "RefC" : ref_group;
    _is_ref = is_ref_committee;
    // Empty conf means this deployment has no reference committee at all, so
    // every call below short-circuits and the node behaves like plain TEEShard.
    _enabled = !ref_conf.empty();
    if (_enabled) {
        LOG(INFO) << "[RefCommittee] enabled group=" << _ref_group
                  << " is_ref=" << _is_ref
                  << " members=" << ref_conf;
    }
}

bool RefCommittee::resolve_leader(const std::string& group,
                                  const std::string& conf_str,
                                  braft::PeerId* leader) {
    if (braft::rtb::select_leader(group, leader) == 0) {
        return true;
    }
    // Cold or stale route table: seed it from the config we were given, then
    // ask the group who its leader is.
    if (!conf_str.empty()) {
        braft::rtb::update_configuration(group, conf_str);
    }
    braft::rtb::refresh_leader(group, 1000);
    return braft::rtb::select_leader(group, leader) == 0;
}

std::shared_ptr<brpc::Channel> RefCommittee::get_channel(const braft::PeerId& peer) {
    const std::string key = peer.to_string();
    std::lock_guard<std::mutex> lock(_channel_mutex);
    auto it = _channel_cache.find(key);
    if (it != _channel_cache.end()) {
        return it->second;
    }
    brpc::ChannelOptions co_opt;
    co_opt.connect_timeout_ms = braft::FLAGS_raft_rpc_channel_connect_timeout_ms;
    auto channel = std::make_shared<brpc::Channel>();
    if (channel->Init(peer.addr, &co_opt) != 0) {
        LOG(WARNING) << "RefCommittee: fail to init channel to " << peer;
        return nullptr;
    }
    _channel_cache.emplace(key, channel);
    return channel;
}

bool RefCommittee::submit_begin(const std::string& tx_id,
                                const std::string& tx_data,
                                const std::string& source_shard,
                                const std::string& target_shard,
                                const std::string& target_conf) {
    if (!_enabled) {
        return false;
    }
    RefBegin req;
    req.set_tx_id(tx_id);
    req.set_source_shard(source_shard);
    req.set_target_shard(target_shard);
    req.set_target_conf(target_conf);
    req.set_begin_submit_us(butil::gettimeofday_us());
    if (!req.mutable_tx()->ParseFromString(tx_data)) {
        LOG(ERROR) << "[RefCommittee] begin: unparsable tx_data tx=" << tx_id;
        return false;
    }
    if (!transaction::auth::sign(&req)) {
        LOG(ERROR) << "[RefCommittee] begin: fail to ECDSA-sign tx=" << tx_id;
        return false;
    }

    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(_ref_group, _ref_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        RefAck ack;
        if (try_rpc<BlockchainService_Stub>(channel, leader, req, &ack,
                                            &BlockchainService_Stub::SubmitRefBegin)) {
            return ack.accepted();
        }
        bthread_usleep(2000);
    }
    LOG(ERROR) << "[RefCommittee] begin gave up tx=" << tx_id;
    return false;
}

bool RefCommittee::submit_vote(const std::string& tx_id, bool ok, const std::string& message) {
    if (!_enabled) {
        return false;
    }
    RefVote req;
    req.set_tx_id(tx_id);
    req.set_ok(ok);
    req.set_message(message);
    if (!transaction::auth::sign(&req)) {
        LOG(ERROR) << "[RefCommittee] vote: fail to ECDSA-sign tx=" << tx_id;
        return false;
    }

    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(_ref_group, _ref_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        RefAck ack;
        if (try_rpc<BlockchainService_Stub>(channel, leader, req, &ack,
                                            &BlockchainService_Stub::SubmitRefVote)) {
            return ack.accepted();
        }
        bthread_usleep(2000);
    }
    LOG(ERROR) << "[RefCommittee] vote gave up tx=" << tx_id << " ok=" << ok;
    return false;
}

bool RefCommittee::submit_committed(const std::string& tx_id, bool ok) {
    if (!_enabled) {
        return false;
    }
    RefCommitted req;
    req.set_tx_id(tx_id);
    req.set_ok(ok);
    if (!transaction::auth::sign(&req)) {
        LOG(ERROR) << "[RefCommittee] committed: fail to ECDSA-sign tx=" << tx_id;
        return false;
    }

    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(_ref_group, _ref_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        RefAck ack;
        if (try_rpc<BlockchainService_Stub>(channel, leader, req, &ack,
                                            &BlockchainService_Stub::SubmitRefCommitted)) {
            return ack.accepted();
        }
        bthread_usleep(2000);
    }
    // R gives up waiting on its own after -ref_ack_timeout_ms and lands the
    // decision anyway, so a lost ack here degrades the timing bound but does not
    // hang the client.
    LOG(ERROR) << "[RefCommittee] committed-ack gave up tx=" << tx_id << " ok=" << ok;
    return false;
}

bool RefCommittee::submit_decision(const std::string& tx_id,
                                   bool committed,
                                   const std::string& source_shard,
                                   const std::string& source_conf,
                                   int64_t ack_wait_us,
                                   int64_t ref_total_us) {
    if (!_enabled) {
        return false;
    }
    RefDecision req;
    req.set_tx_id(tx_id);
    req.set_committed(committed);
    req.set_ack_wait_us(ack_wait_us);
    req.set_ref_total_us(ref_total_us);
    if (!transaction::auth::sign(&req)) {
        LOG(ERROR) << "[RefCommittee] decision: fail to ECDSA-sign tx=" << tx_id;
        return false;
    }

    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(source_shard, source_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        RefAck ack;
        if (try_rpc<BlockchainService_Stub>(channel, leader, req, &ack,
                                            &BlockchainService_Stub::SubmitRefDecision)) {
            return ack.accepted();
        }
        bthread_usleep(2000);
    }
    LOG(ERROR) << "[RefCommittee] decision gave up tx=" << tx_id;
    return false;
}

// --- R -> tx-committee: the pre-existing braft 2PC RPCs ---------------------

bool RefCommittee::send_prepare(const std::string& target_shard,
                                const std::string& target_conf,
                                const std::string& tx_id,
                                const std::string& tx_data) {
    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(target_shard, target_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        braft::PrepareRequest req;
        req.set_tx_id(tx_id);
        req.set_group_id(target_shard);
        req.set_peer_id(leader.to_string());
        req.set_tx_data(tx_data);
        req.set_coordinator_shard(_ref_group);
        if (!braft::rpc_auth::sign(&req)) {
            bthread_usleep(2000);
            continue;
        }
        braft::PrepareResponse resp;
        if (try_rpc<braft::RaftService_Stub>(channel, leader, req, &resp,
                                             &braft::RaftService_Stub::prepare)) {
            // A rejection is a delivered answer, not a transport failure: R
            // learns the outcome through the RefVote the participant sends.
            return true;
        }
        bthread_usleep(2000);
    }
    LOG(ERROR) << "[RefCommittee] prepare gave up tx=" << tx_id
               << " target=" << target_shard;
    return false;
}

bool RefCommittee::send_commit(const std::string& target_shard,
                               const std::string& target_conf,
                               const std::string& tx_id) {
    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(target_shard, target_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        braft::CommitRequest req;
        req.set_tx_id(tx_id);
        req.set_group_id(target_shard);
        req.set_peer_id(leader.to_string());
        if (!braft::rpc_auth::sign(&req)) {
            bthread_usleep(2000);
            continue;
        }
        braft::CommitResponse resp;
        if (try_rpc<braft::RaftService_Stub>(channel, leader, req, &resp,
                                             &braft::RaftService_Stub::commit)) {
            return true;
        }
        bthread_usleep(2000);
    }
    LOG(ERROR) << "[RefCommittee] commit gave up tx=" << tx_id
               << " target=" << target_shard;
    return false;
}

bool RefCommittee::send_abort(const std::string& target_shard,
                              const std::string& target_conf,
                              const std::string& tx_id) {
    for (int attempt = 0; attempt <= FLAGS_ref_rpc_retries; ++attempt) {
        braft::PeerId leader;
        if (!resolve_leader(target_shard, target_conf, &leader)) {
            bthread_usleep(2000);
            continue;
        }
        auto channel = get_channel(leader);
        if (!channel) {
            bthread_usleep(2000);
            continue;
        }
        braft::AbortRequest req;
        req.set_tx_id(tx_id);
        req.set_group_id(target_shard);
        req.set_peer_id(leader.to_string());
        if (!braft::rpc_auth::sign(&req)) {
            bthread_usleep(2000);
            continue;
        }
        braft::AbortResponse resp;
        if (try_rpc<braft::RaftService_Stub>(channel, leader, req, &resp,
                                             &braft::RaftService_Stub::abort)) {
            return true;
        }
        bthread_usleep(2000);
    }
    LOG(ERROR) << "[RefCommittee] abort gave up tx=" << tx_id
               << " target=" << target_shard;
    return false;
}

}  // namespace transaction
