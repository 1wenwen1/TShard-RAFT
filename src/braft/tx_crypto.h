// Copyright (c) 2026 TEEShard. All Rights Reserved.
//
// ECDSA canonicalization, signing, and verification helpers for transaction
// benchmark RPCs and block structures. Header-only so both standard CMake
// and TDX builds consume it without modifying build targets.

#ifndef BRAFT_TX_CRYPTO_H
#define BRAFT_TX_CRYPTO_H

#include <string>

#include "braft/crypto_auth.h"
#include "transaction.pb.h"

namespace transaction {
namespace auth {

using ::braft::crypto::CanonicalWriter;

inline void write_tx_core(CanonicalWriter& w, const Transaction& tx) {
    w.str(tx.tx_id());
    w.str(tx.sender());
    w.str(tx.receiver());
    w.i64(tx.amount());
    w.u64(tx.nonce());
    w.opt_str(tx.has_payload(), tx.payload());
    w.str(tx.sender_shard());
    w.str(tx.receiver_shard());
    w.opt_i64(tx.has_start_timestamp_us(), tx.start_timestamp_us());
}

inline std::string canonical(const Transaction& tx) {
    CanonicalWriter w("transaction.Transaction");
    write_tx_core(w, tx);
    return w.data();
}

inline std::string canonical(const BlockHeader& hdr) {
    CanonicalWriter w("transaction.BlockHeader");
    w.i64(hdr.height());
    w.str(hdr.parent_hash());
    w.i64(hdr.timestamp());
    w.str(hdr.tx_root());
    w.str(hdr.state_root());
    w.str(hdr.receipt_root());
    return w.data();
}

inline std::string canonical(const SubmitTxRequest& req) {
    CanonicalWriter w("transaction.SubmitTxRequest");
    write_tx_core(w, req.tx());
    w.opt_str(req.tx().has_signature(), req.tx().signature());
    return w.data();
}

inline std::string canonical(const SubmitTxResponse& resp) {
    CanonicalWriter w("transaction.SubmitTxResponse");
    w.b(resp.success());
    w.opt_str(resp.has_message(), resp.message());
    w.opt_i64(resp.has_server_latency_us(), resp.server_latency_us());
    return w.data();
}

inline std::string canonical(const AccountQueryRequest& req) {
    CanonicalWriter w("transaction.AccountQueryRequest");
    w.str(req.account());
    return w.data();
}

inline std::string canonical(const AccountQueryResponse& resp) {
    CanonicalWriter w("transaction.AccountQueryResponse");
    w.i64(resp.balance());
    w.u64(resp.nonce());
    return w.data();
}

inline std::string canonical(const StoreChunkRequest& req) {
    CanonicalWriter w("transaction.StoreChunkRequest");
    w.i64(req.block_height());
    w.i32(req.chunk_index());
    w.str(::braft::crypto::sha256_string(req.chunk_data()));
    w.str(req.source_shard());
    return w.data();
}

inline std::string canonical(const StoreChunkResponse& resp) {
    CanonicalWriter w("transaction.StoreChunkResponse");
    w.b(resp.success());
    w.opt_str(resp.has_message(), resp.message());
    w.opt_i64(resp.has_server_latency_us(), resp.server_latency_us());
    return w.data();
}

inline std::string canonical(const GetChunkRequest& req) {
    CanonicalWriter w("transaction.GetChunkRequest");
    w.i64(req.block_height());
    w.i32(req.chunk_index());
    w.opt_str(req.has_source_shard(), req.source_shard());
    return w.data();
}

inline std::string canonical(const GetChunkResponse& resp) {
    CanonicalWriter w("transaction.GetChunkResponse");
    w.b(resp.success());
    w.b(resp.has_chunk_data());
    if (resp.has_chunk_data()) {
        w.str(::braft::crypto::sha256_string(resp.chunk_data()));
    }
    w.opt_str(resp.has_message(), resp.message());
    return w.data();
}

inline std::string canonical(const PrepareRequest& req) {
    CanonicalWriter w("transaction.PrepareRequest");
    w.str(req.tx_id());
    write_tx_core(w, req.tx());
    w.opt_str(req.tx().has_signature(), req.tx().signature());
    w.str(req.coordinator_shard());
    return w.data();
}

inline std::string canonical(const PrepareResponse& resp) {
    CanonicalWriter w("transaction.PrepareResponse");
    w.b(resp.vote());
    w.opt_str(resp.has_message(), resp.message());
    w.opt_i64(resp.has_server_latency_us(), resp.server_latency_us());
    return w.data();
}

inline std::string canonical(const CommitRequest& req) {
    CanonicalWriter w("transaction.CommitRequest");
    w.str(req.tx_id());
    w.opt_bool(req.has_finalize(), req.finalize());
    return w.data();
}

inline std::string canonical(const CommitResponse& resp) {
    CanonicalWriter w("transaction.CommitResponse");
    w.b(resp.success());
    return w.data();
}

inline std::string canonical(const AbortRequest& req) {
    CanonicalWriter w("transaction.AbortRequest");
    w.str(req.tx_id());
    w.opt_bool(req.has_finalize(), req.finalize());
    w.opt_bool(req.has_participant_tombstone(), req.participant_tombstone());
    return w.data();
}

inline std::string canonical(const AbortResponse& resp) {
    CanonicalWriter w("transaction.AbortResponse");
    w.b(resp.success());
    return w.data();
}

inline std::string canonical(const RefBegin& req) {
    CanonicalWriter w("transaction.RefBegin");
    w.str(req.tx_id());
    write_tx_core(w, req.tx());
    w.opt_str(req.tx().has_signature(), req.tx().signature());
    w.str(req.source_shard());
    w.str(req.target_shard());
    w.str(req.target_conf());
    w.opt_i64(req.has_begin_submit_us(), req.begin_submit_us());
    return w.data();
}

inline std::string canonical(const RefVote& req) {
    CanonicalWriter w("transaction.RefVote");
    w.str(req.tx_id());
    w.b(req.ok());
    w.opt_str(req.has_message(), req.message());
    return w.data();
}

inline std::string canonical(const RefCommitted& req) {
    CanonicalWriter w("transaction.RefCommitted");
    w.str(req.tx_id());
    w.opt_bool(req.has_ok(), req.ok());
    return w.data();
}

inline std::string canonical(const RefDecision& req) {
    CanonicalWriter w("transaction.RefDecision");
    w.str(req.tx_id());
    w.b(req.committed());
    w.opt_i64(req.has_ack_wait_us(), req.ack_wait_us());
    w.opt_i64(req.has_ref_total_us(), req.ref_total_us());
    return w.data();
}

inline std::string canonical(const RefAck& resp) {
    CanonicalWriter w("transaction.RefAck");
    w.b(resp.accepted());
    w.opt_str(resp.has_message(), resp.message());
    return w.data();
}

template <typename Msg>
inline bool sign(Msg* msg) {
    if (!::braft::FLAGS_enable_crypto_auth) {
        return true;
    }
    if (msg == nullptr) {
        return false;
    }
    return ::braft::crypto::sign_bytes(canonical(*msg), msg->mutable_signature());
}

template <typename Msg>
inline bool verify(const Msg& msg) {
    if (!::braft::FLAGS_enable_crypto_auth) {
        return true;
    }
    if (!msg.has_signature() || msg.signature().empty()) {
        return false;
    }
    return ::braft::crypto::verify_bytes(canonical(msg), msg.signature());
}

inline std::string compute_tx_root(const Block& block) {
    CanonicalWriter w("transaction.BlockTxRoot");
    w.u32(static_cast<uint32_t>(block.txs_size()));
    for (int i = 0; i < block.txs_size(); ++i) {
        const Transaction& tx = block.txs(i);
        write_tx_core(w, tx);
        w.opt_str(tx.has_signature(), tx.signature());
    }
    return ::braft::crypto::sha256_string(w.data());
}

inline std::string compute_state_root(const Block& block) {
    CanonicalWriter w("transaction.BlockStateRoot");
    w.u32(static_cast<uint32_t>(block.prepares_size()));
    for (int i = 0; i < block.prepares_size(); ++i) {
        const PrepareRequest& p = block.prepares(i);
        w.str(p.tx_id());
        write_tx_core(w, p.tx());
        w.opt_str(p.tx().has_signature(), p.tx().signature());
        w.str(p.coordinator_shard());
    }
    w.u32(static_cast<uint32_t>(block.commits_size()));
    for (int i = 0; i < block.commits_size(); ++i) {
        const CommitRequest& c = block.commits(i);
        w.str(c.tx_id());
        w.opt_bool(c.has_finalize(), c.finalize());
    }
    w.u32(static_cast<uint32_t>(block.aborts_size()));
    for (int i = 0; i < block.aborts_size(); ++i) {
        const AbortRequest& a = block.aborts(i);
        w.str(a.tx_id());
        w.opt_bool(a.has_finalize(), a.finalize());
        w.opt_bool(a.has_participant_tombstone(), a.participant_tombstone());
    }
    w.u32(static_cast<uint32_t>(block.ref_msgs_size()));
    for (int i = 0; i < block.ref_msgs_size(); ++i) {
        const RefMsg& r = block.ref_msgs(i);
        w.i32(static_cast<int32_t>(r.kind()));
        w.b(r.has_begin());
        if (r.has_begin()) {
            w.str(canonical(r.begin()));
        }
        w.b(r.has_vote());
        if (r.has_vote()) {
            w.str(canonical(r.vote()));
        }
    }
    return ::braft::crypto::sha256_string(w.data());
}

inline std::string compute_receipt_root(const Block& block) {
    CanonicalWriter w("transaction.BlockReceiptRoot");
    w.i64(block.header().height());
    w.u32(static_cast<uint32_t>(block.txs_size()));
    w.u32(static_cast<uint32_t>(block.commits_size()));
    w.u32(static_cast<uint32_t>(block.aborts_size()));
    return ::braft::crypto::sha256_string(w.data());
}

inline bool fill_and_sign_block_header(Block* block,
                                       int64_t height,
                                       int64_t timestamp_us,
                                       const std::string& parent_hash) {
    if (block == nullptr) {
        return false;
    }
    BlockHeader* hdr = block->mutable_header();
    hdr->set_height(height);
    hdr->set_timestamp(timestamp_us);
    hdr->set_parent_hash(parent_hash);
    hdr->set_tx_root(compute_tx_root(*block));
    hdr->set_state_root(compute_state_root(*block));
    hdr->set_receipt_root(compute_receipt_root(*block));
    return sign(hdr);
}

inline bool verify_block(const Block& block) {
    if (!::braft::FLAGS_enable_crypto_auth) {
        return true;
    }
    if (!verify(block.header())) {
        return false;
    }
    const BlockHeader& hdr = block.header();
    return hdr.tx_root() == compute_tx_root(block) &&
           hdr.state_root() == compute_state_root(block) &&
           hdr.receipt_root() == compute_receipt_root(block);
}

}  // namespace auth
}  // namespace transaction

#endif  // BRAFT_TX_CRYPTO_H
