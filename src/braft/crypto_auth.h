// Copyright (c) 2026 TEEShard. All Rights Reserved.
//
// ECDSA (prime256v1 / P-256) signing and verification helpers for simulated
// node-to-node and client-to-node cryptographic authentication.

#ifndef BRAFT_CRYPTO_AUTH_H
#define BRAFT_CRYPTO_AUTH_H

#include <cstdint>
#include <functional>
#include <string>

#include <brpc/controller.h>
#include <butil/iobuf.h>
#include <gflags/gflags.h>

#include "braft/cli.pb.h"
#include "braft/file_service.pb.h"
#include "braft/raft.pb.h"

namespace braft {

DECLARE_bool(enable_crypto_auth);
DECLARE_bool(require_twopc_proof);
DECLARE_string(crypto_privkey_pem);
DECLARE_string(crypto_pubkey_pem);

namespace crypto {

inline bool enabled() {
    return FLAGS_enable_crypto_auth;
}

// Sign raw bytes with the configured ECDSA P-256 private key (SHA-256 digest).
// Returns true (without signing) when -enable_crypto_auth=false.
bool sign_bytes(const std::string& data, std::string* signature);

// Verify raw bytes against a DER-encoded ECDSA signature.
// Returns true when -enable_crypto_auth=false.
bool verify_bytes(const std::string& data, const std::string& signature);

// Compute raw 32-byte SHA-256 digests.
std::string sha256_bytes(const void* data, size_t len);
std::string sha256_string(const std::string& data);
std::string sha256_iobuf(const butil::IOBuf& buf);

// Deterministic, length-prefixed binary encoder so every canonical payload has
// an unambiguous domain-separated representation.
class CanonicalWriter {
public:
    explicit CanonicalWriter(const char* domain_tag) {
        std::string tag(domain_tag ? domain_tag : "");
        str(tag);
    }

    void u8(uint8_t v) {
        _buf.push_back(static_cast<char>(v));
    }

    void b(bool v) {
        u8(v ? 1 : 0);
    }

    void u32(uint32_t v) {
        for (int i = 0; i < 4; ++i) {
            _buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
        }
    }

    void i32(int32_t v) {
        u32(static_cast<uint32_t>(v));
    }

    void u64(uint64_t v) {
        for (int i = 0; i < 8; ++i) {
            _buf.push_back(static_cast<char>((v >> (i * 8)) & 0xff));
        }
    }

    void i64(int64_t v) {
        u64(static_cast<uint64_t>(v));
    }

    void str(const std::string& s) {
        u32(static_cast<uint32_t>(s.size()));
        _buf.append(s.data(), s.size());
    }

    void opt_str(bool has, const std::string& s) {
        b(has);
        if (has) {
            str(s);
        }
    }

    void opt_bool(bool has, bool v) {
        b(has);
        if (has) {
            b(v);
        }
    }

    void opt_i64(bool has, int64_t v) {
        b(has);
        if (has) {
            i64(v);
        }
    }

    void opt_i32(bool has, int32_t v) {
        b(has);
        if (has) {
            i32(v);
        }
    }

    void opt_u64(bool has, uint64_t v) {
        b(has);
        if (has) {
            u64(v);
        }
    }

    const std::string& data() const { return _buf; }

private:
    std::string _buf;
};

// Wrap an RPC `done` closure so `sign_fn()` runs right before `done->Run()`
// (outside internal Raft/state-machine locks) whenever `!cntl->Failed()`.
::google::protobuf::Closure* wrap_signing_closure(
        brpc::Controller* cntl,
        ::google::protobuf::Closure* done,
        std::function<bool()> sign_fn);

}  // namespace crypto

namespace rpc_auth {

bool sign(RequestVoteRequest* req);
bool verify(const RequestVoteRequest& req);
bool sign(RequestVoteResponse* resp);
bool verify(const RequestVoteResponse& resp);

bool sign(AppendEntriesRequest* req, const butil::IOBuf& attachment);
bool verify(const AppendEntriesRequest& req, const butil::IOBuf& attachment);
bool sign(AppendEntriesResponse* resp);
bool verify(const AppendEntriesResponse& resp);

bool sign(InstallSnapshotRequest* req);
bool verify(const InstallSnapshotRequest& req);
bool sign(InstallSnapshotResponse* resp);
bool verify(const InstallSnapshotResponse& resp);

bool sign(TimeoutNowRequest* req);
bool verify(const TimeoutNowRequest& req);
bool sign(TimeoutNowResponse* resp);
bool verify(const TimeoutNowResponse& resp);

bool sign(StoreChunkRequest* req);
bool verify(const StoreChunkRequest& req);
bool sign(StoreChunkResponse* resp);
bool verify(const StoreChunkResponse& resp);

bool sign(GetChunkRequest* req);
bool verify(const GetChunkRequest& req);
bool sign(GetChunkResponse* resp);
bool verify(const GetChunkResponse& resp);

enum TwoPCProofKind : int32_t {
    TWOPC_PROOF_PREPARE = 1,
    TWOPC_PROOF_DECISION_COMMIT = 2,
    TWOPC_PROOF_DECISION_ABORT = 3,
};

bool sign(TwoPCProof* proof);
bool verify(const TwoPCProof& proof);
bool verify_twopc_proof(const TwoPCProof& proof,
                        const std::string& expected_tx_id,
                        int32_t expected_kind,
                        const std::string& expected_shard = "");

bool sign(PrepareRequest* req);
bool verify(const PrepareRequest& req);
bool sign(PrepareResponse* resp);
bool verify(const PrepareResponse& resp);

bool sign(CommitRequest* req);
bool verify(const CommitRequest& req);
bool sign(CommitResponse* resp);
bool verify(const CommitResponse& resp);

bool sign(AbortRequest* req);
bool verify(const AbortRequest& req);
bool sign(AbortResponse* resp);
bool verify(const AbortResponse& resp);

bool sign(AddPeerRequest* req);
bool verify(const AddPeerRequest& req);
bool sign(AddPeerResponse* resp);
bool verify(const AddPeerResponse& resp);

bool sign(RemovePeerRequest* req);
bool verify(const RemovePeerRequest& req);
bool sign(RemovePeerResponse* resp);
bool verify(const RemovePeerResponse& resp);

bool sign(ChangePeersRequest* req);
bool verify(const ChangePeersRequest& req);
bool sign(ChangePeersResponse* resp);
bool verify(const ChangePeersResponse& resp);

bool sign(SnapshotRequest* req);
bool verify(const SnapshotRequest& req);
bool sign(SnapshotResponse* resp);
bool verify(const SnapshotResponse& resp);

bool sign(ResetPeerRequest* req);
bool verify(const ResetPeerRequest& req);
bool sign(ResetPeerResponse* resp);
bool verify(const ResetPeerResponse& resp);

bool sign(TransferLeaderRequest* req);
bool verify(const TransferLeaderRequest& req);
bool sign(TransferLeaderResponse* resp);
bool verify(const TransferLeaderResponse& resp);

bool sign(GetLeaderRequest* req);
bool verify(const GetLeaderRequest& req);
bool sign(GetLeaderResponse* resp);
bool verify(const GetLeaderResponse& resp);

bool sign(GetFileRequest* req);
bool verify(const GetFileRequest& req);
bool sign(GetFileResponse* resp, const butil::IOBuf& attachment);
bool verify(const GetFileResponse& resp, const butil::IOBuf& attachment);

}  // namespace rpc_auth

}  // namespace braft

#endif  // BRAFT_CRYPTO_AUTH_H
