// Copyright (c) 2018 Baidu.com, Inc. All Rights Reserved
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

#ifndef  BRAFT_BALLOT_H
#define  BRAFT_BALLOT_H

#include "braft/configuration.h"

namespace braft {

class Ballot {
public:
    struct PosHint {
        PosHint() : pos0(-1), pos1(-1) {}
        int pos0;
        int pos1;
    };

    Ballot();
    ~Ballot();
    void swap(Ballot& rhs) {
        _peers.swap(rhs._peers);
        std::swap(_quorum, rhs._quorum);
        _old_peers.swap(rhs._old_peers);
        std::swap(_old_quorum, rhs._old_quorum);
        std::swap(start_time_us, rhs.start_time_us);
    }

    int init(const Configuration& conf, const Configuration* old_conf);

    // [gearbox] Override the majority quorum that init() just computed, using a
    // ratio threshold:  q = floor(m * ratio) + 1.
    //
    // Called ONLY by the log-commit path (BallotBox::append_pending_task), and
    // only when ratio > 0. The election path (NodeImpl::VoteBallotCtx) never
    // calls it, so elections keep the plain majority -- with ratio 0.8 a
    // 200-node WAN shard would need 160 votes per election and never converge.
    //
    // The +1 (rather than a plain ceil) makes ratio = 0.5 degenerate to exactly
    // m/2+1, so no non-zero ratio can silently drop BELOW the majority and
    // break Raft's quorum-intersection guarantee.
    //
    // MUST be called before the first grant(): _quorum is a countdown, and this
    // assigns the full threshold rather than adjusting a partly consumed one.
    void apply_quorum_ratio(double ratio);
    PosHint grant(const PeerId& peer, PosHint hint);
    void grant(const PeerId& peer);
    bool granted() const { return _quorum <= 0 && _old_quorum <= 0; }
    int64_t start_time_us;  // set by BallotBox::append_pending_task
private:
    struct UnfoundPeerId {
        UnfoundPeerId(const PeerId& peer_id) : peer_id(peer_id), found(false) {}
        PeerId peer_id;
        bool found;
        bool operator==(const PeerId& id) const {
            return peer_id == id;
        }
    };
    std::vector<UnfoundPeerId>::iterator find_peer(
            const PeerId& peer, std::vector<UnfoundPeerId>& peers, int pos_hint) {
        if (pos_hint < 0 || pos_hint >= (int)peers.size()
                || peers[pos_hint].peer_id != peer) {
            for (std::vector<UnfoundPeerId>::iterator
                    iter = peers.begin(); iter != peers.end(); ++iter) {
                if (*iter == peer) {
                    return iter;
                }
            }
            return peers.end();
        }
        return peers.begin() + pos_hint;
    }
    std::vector<UnfoundPeerId> _peers;
    int _quorum;
    std::vector<UnfoundPeerId> _old_peers;
    int _old_quorum;
};

};

#endif  //BRAFT_BALLOT_H
