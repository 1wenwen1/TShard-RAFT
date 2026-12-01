#ifndef BRAFT_REF_COMMITTEE_H
#define BRAFT_REF_COMMITTEE_H

#include <cstdint>
#include <string>
#include <memory>
#include <mutex>
#include <unordered_map>

#include <brpc/channel.h>
#include <braft/configuration.h>

namespace transaction {

// Transport for the AHL reference committee (R).
//
// R is an ordinary braft group (group id "RefC") whose raft log orders the 2PC
// *coordination logic itself*, mirroring the reference committee of the AHL
// paper (SIGMOD'19, Sec. 6.2). All protocol state lives in the FSM, because it
// must be a deterministic function of R's log; this class owns only the wire:
// peer resolution, channel caching, and the hops below.
//
//   source shard --SubmitRefBegin-->   R
//   tx-committee --SubmitRefVote-->    R
//   R            --SubmitRefDecision-> source shard
//   R            --RaftService.{prepare,commit,abort}-> tx-committee
//
// The last one deliberately reuses the pre-existing braft RPCs: they already
// carry group_id/peer_id and are dispatched per group by RaftServiceImpl, so the
// participant side needs no new transport.
class RefCommittee {
public:
    RefCommittee();
    ~RefCommittee();

    // |ref_conf| is RefC's raft configuration string; empty disables the whole
    // feature, in which case every call below is a no-op and the node behaves
    // exactly like plain TEEShard.
    void init(const std::string& ref_conf,
              const std::string& ref_group,
              bool is_ref_committee);

    bool enabled() const { return _enabled; }
    bool is_ref_committee() const { return _is_ref; }
    const std::string& ref_group() const { return _ref_group; }

    // source shard -> R
    bool submit_begin(const std::string& tx_id,
                      const std::string& tx_data,
                      const std::string& source_shard,
                      const std::string& target_shard,
                      const std::string& target_conf);

    // tx-committee -> R
    bool submit_vote(const std::string& tx_id, bool ok, const std::string& message);

    // tx-committee -> R. Reports that the commit has been APPLIED locally (the
    // receiver is actually credited). This is the hop that releases R's decision
    // to the source shard, so without it the client could be answered before the
    // tx-committee committed.
    bool submit_committed(const std::string& tx_id, bool ok);

    // R -> source shard. |source_shard|/|source_conf| identify the shard that
    // submitted the Begin, so its leader can be resolved and told the outcome.
    // |ack_wait_us| and |ref_total_us| carry R's own timing so the source shard
    // can report where the reference-committee tail went.
    bool submit_decision(const std::string& tx_id,
                         bool committed,
                         const std::string& source_shard,
                         const std::string& source_conf,
                         int64_t ack_wait_us,
                         int64_t ref_total_us);

    // R -> tx-committee (existing RaftService 2PC RPCs)
    bool send_prepare(const std::string& target_shard, const std::string& target_conf,
                      const std::string& tx_id, const std::string& tx_data);
    bool send_commit(const std::string& target_shard, const std::string& target_conf,
                     const std::string& tx_id);
    bool send_abort(const std::string& target_shard, const std::string& target_conf,
                    const std::string& tx_id);

private:
    // Resolve the leader of |group|, seeding the route table from |conf_str|
    // when the cache is cold. Returns false if no leader could be determined.
    bool resolve_leader(const std::string& group, const std::string& conf_str,
                        braft::PeerId* leader);

    std::shared_ptr<brpc::Channel> get_channel(const braft::PeerId& peer);

    bool _enabled;
    bool _is_ref;
    std::string _ref_group;
    std::string _ref_conf;

    // Channel cache: reuse brpc channels across transactions. Keyed by
    // PeerId::to_string(). Never invalidated; a leader change adds an entry.
    std::mutex _channel_mutex;
    std::unordered_map<std::string, std::shared_ptr<brpc::Channel>> _channel_cache;
};

}  // namespace transaction

#endif  // BRAFT_REF_COMMITTEE_H
