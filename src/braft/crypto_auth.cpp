// Copyright (c) 2026 TEEShard. All Rights Reserved.

#include "braft/crypto_auth.h"

#include <cerrno>
#include <fstream>
#include <memory>
#include <mutex>
#include <sstream>
#include <utility>

#include <butil/logging.h>
#include <brpc/errno.pb.h>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

namespace braft {

DEFINE_bool(enable_crypto_auth, true,
            "Enable ECDSA P-256 signature generation and verification for all messages and RPCs");
DEFINE_bool(require_twopc_proof, true,
            "Require signed TwoPCProof certificates on PrepareResponse and Commit/Abort RPCs");
DEFINE_string(crypto_privkey_pem, "",
              "Optional ECDSA P-256 private key PEM content or file path (built-in key if empty)");
DEFINE_string(crypto_pubkey_pem, "",
              "Optional ECDSA P-256 public key PEM content or file path (built-in key if empty)");

namespace crypto {

namespace {

const char kDefaultPrivateKeyPem[] =
    "-----BEGIN EC PRIVATE KEY-----\n"
    "MHcCAQEEIN7bvoY+u/ioigGzmw5Q4HJrjSKCXWs7TFoIr/m749OloAoGCCqGSM49\n"
    "AwEHoUQDQgAEjOBFMKcHAjRb8HbFv5nxafB+4uGMCafFIO9UjqZ2k0c115+ZNVzM\n"
    "2QxHB+nwlYjxpbAdgxLqPsAx862Xavcrtw==\n"
    "-----END EC PRIVATE KEY-----\n";

const char kDefaultPublicKeyPem[] =
    "-----BEGIN PUBLIC KEY-----\n"
    "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEjOBFMKcHAjRb8HbFv5nxafB+4uGM\n"
    "CafFIO9UjqZ2k0c115+ZNVzM2QxHB+nwlYjxpbAdgxLqPsAx862Xavcrtw==\n"
    "-----END PUBLIC KEY-----\n";

std::string load_pem_or_file(const std::string& spec, const char* fallback) {
    if (spec.empty()) {
        return std::string(fallback);
    }
    if (spec.find("-----BEGIN ") != std::string::npos) {
        return spec;
    }
    std::ifstream ifs(spec, std::ios::in | std::ios::binary);
    if (!ifs.is_open()) {
        LOG(ERROR) << "Failed to open ECDSA PEM file: " << spec;
        return std::string();
    }
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return oss.str();
}

struct KeyHolder {
    std::once_flag once;
    EVP_PKEY* priv = nullptr;
    EVP_PKEY* pub = nullptr;

    ~KeyHolder() {
        if (priv != nullptr) {
            EVP_PKEY_free(priv);
        }
        if (pub != nullptr) {
            EVP_PKEY_free(pub);
        }
    }

    void ensure_loaded() {
        std::call_once(once, [this]() {
            const std::string priv_pem =
                load_pem_or_file(FLAGS_crypto_privkey_pem, kDefaultPrivateKeyPem);
            if (!priv_pem.empty()) {
                std::unique_ptr<BIO, decltype(&BIO_free)> bio(
                    BIO_new_mem_buf(priv_pem.data(), static_cast<int>(priv_pem.size())),
                    &BIO_free);
                if (bio) {
                    priv = PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr);
                }
            }
            if (priv == nullptr) {
                LOG(ERROR) << "Failed to parse ECDSA private key PEM";
            }

            const std::string pub_pem =
                load_pem_or_file(FLAGS_crypto_pubkey_pem, kDefaultPublicKeyPem);
            if (!pub_pem.empty()) {
                std::unique_ptr<BIO, decltype(&BIO_free)> bio(
                    BIO_new_mem_buf(pub_pem.data(), static_cast<int>(pub_pem.size())),
                    &BIO_free);
                if (bio) {
                    pub = PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr);
                }
            }
            if (pub == nullptr) {
                LOG(ERROR) << "Failed to parse ECDSA public key PEM";
            }
        });
    }
};

KeyHolder& global_keys() {
    static KeyHolder holder;
    holder.ensure_loaded();
    return holder;
}

class SigningClosure : public ::google::protobuf::Closure {
public:
    SigningClosure(brpc::Controller* cntl,
                   ::google::protobuf::Closure* done,
                   std::function<bool()> sign_fn)
        : _cntl(cntl), _done(done), _sign_fn(std::move(sign_fn)) {}

    void Run() override {
        std::unique_ptr<SigningClosure> self_guard(this);
        if (_cntl != nullptr && !_cntl->Failed() && FLAGS_enable_crypto_auth) {
            if (!_sign_fn || !_sign_fn()) {
                _cntl->SetFailed(brpc::EINTERNAL, "Failed to ECDSA-sign RPC response");
            }
        }
        if (_done != nullptr) {
            _done->Run();
        }
    }

private:
    brpc::Controller* _cntl;
    ::google::protobuf::Closure* _done;
    std::function<bool()> _sign_fn;
};

}  // namespace

bool sign_bytes(const std::string& data, std::string* signature) {
    if (!FLAGS_enable_crypto_auth) {
        return true;
    }
    if (signature == nullptr) {
        return false;
    }
    KeyHolder& keys = global_keys();
    if (keys.priv == nullptr) {
        return false;
    }
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(
        EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!ctx) {
        return false;
    }
    if (EVP_DigestSignInit(ctx.get(), nullptr, EVP_sha256(), nullptr, keys.priv) != 1) {
        return false;
    }
    if (!data.empty() &&
        EVP_DigestSignUpdate(ctx.get(), data.data(), data.size()) != 1) {
        return false;
    }
    size_t sig_len = 0;
    if (EVP_DigestSignFinal(ctx.get(), nullptr, &sig_len) != 1 || sig_len == 0) {
        return false;
    }
    std::string out(sig_len, '\0');
    if (EVP_DigestSignFinal(ctx.get(),
                            reinterpret_cast<unsigned char*>(&out[0]),
                            &sig_len) != 1) {
        return false;
    }
    out.resize(sig_len);
    *signature = std::move(out);
    return true;
}

bool verify_bytes(const std::string& data, const std::string& signature) {
    if (!FLAGS_enable_crypto_auth) {
        return true;
    }
    if (signature.empty()) {
        return false;
    }
    KeyHolder& keys = global_keys();
    if (keys.pub == nullptr) {
        return false;
    }
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(
        EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!ctx) {
        return false;
    }
    if (EVP_DigestVerifyInit(ctx.get(), nullptr, EVP_sha256(), nullptr, keys.pub) != 1) {
        return false;
    }
    if (!data.empty() &&
        EVP_DigestVerifyUpdate(ctx.get(), data.data(), data.size()) != 1) {
        return false;
    }
    const int rc = EVP_DigestVerifyFinal(
        ctx.get(),
        reinterpret_cast<const unsigned char*>(signature.data()),
        signature.size());
    return rc == 1;
}

std::string sha256_bytes(const void* data, size_t len) {
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(
        EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!ctx || EVP_DigestInit_ex(ctx.get(), EVP_sha256(), nullptr) != 1) {
        return std::string();
    }
    if (len > 0 && data != nullptr) {
        if (EVP_DigestUpdate(ctx.get(), data, len) != 1) {
            return std::string();
        }
    }
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int out_len = 0;
    if (EVP_DigestFinal_ex(ctx.get(), digest, &out_len) != 1) {
        return std::string();
    }
    return std::string(reinterpret_cast<const char*>(digest), out_len);
}

std::string sha256_string(const std::string& data) {
    return sha256_bytes(data.data(), data.size());
}

std::string sha256_iobuf(const butil::IOBuf& buf) {
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(
        EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!ctx || EVP_DigestInit_ex(ctx.get(), EVP_sha256(), nullptr) != 1) {
        return std::string();
    }
    const size_t nblocks = buf.backing_block_num();
    for (size_t i = 0; i < nblocks; ++i) {
        butil::StringPiece sp = buf.backing_block(i);
        if (!sp.empty()) {
            if (EVP_DigestUpdate(ctx.get(), sp.data(), sp.size()) != 1) {
                return std::string();
            }
        }
    }
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int out_len = 0;
    if (EVP_DigestFinal_ex(ctx.get(), digest, &out_len) != 1) {
        return std::string();
    }
    return std::string(reinterpret_cast<const char*>(digest), out_len);
}

::google::protobuf::Closure* wrap_signing_closure(
        brpc::Controller* cntl,
        ::google::protobuf::Closure* done,
        std::function<bool()> sign_fn) {
    if (done == nullptr) {
        return nullptr;
    }
    if (!FLAGS_enable_crypto_auth) {
        return done;
    }
    return new SigningClosure(cntl, done, std::move(sign_fn));
}

}  // namespace crypto

namespace rpc_auth {

namespace {

using crypto::CanonicalWriter;

template <typename RepeatedStr>
void write_repeated_str(CanonicalWriter& w, const RepeatedStr& vals) {
    w.u32(static_cast<uint32_t>(vals.size()));
    for (int i = 0; i < vals.size(); ++i) {
        w.str(vals.Get(i));
    }
}

void write_entry_meta(CanonicalWriter& w, const EntryMeta& e) {
    w.i64(e.term());
    w.i32(static_cast<int32_t>(e.type()));
    write_repeated_str(w, e.peers());
    w.opt_i64(e.has_data_len(), e.data_len());
    write_repeated_str(w, e.old_peers());
}

void write_snapshot_meta(CanonicalWriter& w, const SnapshotMeta& m) {
    w.i64(m.last_included_index());
    w.i64(m.last_included_term());
    write_repeated_str(w, m.peers());
    write_repeated_str(w, m.old_peers());
}

std::string canonical(const RequestVoteRequest& req) {
    CanonicalWriter w("braft.RequestVoteRequest");
    w.str(req.group_id());
    w.str(req.server_id());
    w.str(req.peer_id());
    w.i64(req.term());
    w.i64(req.last_log_term());
    w.i64(req.last_log_index());
    w.b(req.has_disrupted_leader());
    if (req.has_disrupted_leader()) {
        w.str(req.disrupted_leader().peer_id());
        w.i64(req.disrupted_leader().term());
    }
    return w.data();
}

std::string canonical(const RequestVoteResponse& resp) {
    CanonicalWriter w("braft.RequestVoteResponse");
    w.i64(resp.term());
    w.b(resp.granted());
    w.opt_bool(resp.has_disrupted(), resp.disrupted());
    w.opt_i64(resp.has_previous_term(), resp.previous_term());
    w.opt_bool(resp.has_rejected_by_lease(), resp.rejected_by_lease());
    return w.data();
}

std::string canonical(const AppendEntriesRequest& req, const butil::IOBuf& attachment) {
    CanonicalWriter w("braft.AppendEntriesRequest");
    w.str(req.group_id());
    w.str(req.server_id());
    w.str(req.peer_id());
    w.i64(req.term());
    w.i64(req.prev_log_term());
    w.i64(req.prev_log_index());
    w.u32(static_cast<uint32_t>(req.entries_size()));
    for (int i = 0; i < req.entries_size(); ++i) {
        write_entry_meta(w, req.entries(i));
    }
    w.i64(req.committed_index());
    w.str(crypto::sha256_iobuf(attachment));
    return w.data();
}

std::string canonical(const AppendEntriesResponse& resp) {
    CanonicalWriter w("braft.AppendEntriesResponse");
    w.i64(resp.term());
    w.b(resp.success());
    w.opt_i64(resp.has_last_log_index(), resp.last_log_index());
    w.opt_bool(resp.has_readonly(), resp.readonly());
    return w.data();
}

std::string canonical(const InstallSnapshotRequest& req) {
    CanonicalWriter w("braft.InstallSnapshotRequest");
    w.str(req.group_id());
    w.str(req.server_id());
    w.str(req.peer_id());
    w.i64(req.term());
    write_snapshot_meta(w, req.meta());
    w.str(req.uri());
    return w.data();
}

std::string canonical(const InstallSnapshotResponse& resp) {
    CanonicalWriter w("braft.InstallSnapshotResponse");
    w.i64(resp.term());
    w.b(resp.success());
    return w.data();
}

std::string canonical(const TimeoutNowRequest& req) {
    CanonicalWriter w("braft.TimeoutNowRequest");
    w.str(req.group_id());
    w.str(req.server_id());
    w.str(req.peer_id());
    w.i64(req.term());
    w.opt_bool(req.has_old_leader_stepped_down(), req.old_leader_stepped_down());
    return w.data();
}

std::string canonical(const TimeoutNowResponse& resp) {
    CanonicalWriter w("braft.TimeoutNowResponse");
    w.i64(resp.term());
    w.b(resp.success());
    return w.data();
}

std::string canonical(const StoreChunkRequest& req) {
    CanonicalWriter w("braft.StoreChunkRequest");
    w.str(req.group_id());
    w.str(req.peer_id());
    w.i64(req.block_height());
    w.i32(req.chunk_index());
    w.str(crypto::sha256_string(req.chunk_data()));
    w.opt_str(req.has_source_shard(), req.source_shard());
    w.i64(req.term());
    w.i64(req.ec_seq());
    return w.data();
}

std::string canonical(const StoreChunkResponse& resp) {
    CanonicalWriter w("braft.StoreChunkResponse");
    w.b(resp.success());
    w.opt_str(resp.has_message(), resp.message());
    return w.data();
}

std::string canonical(const GetChunkRequest& req) {
    CanonicalWriter w("braft.GetChunkRequest");
    w.str(req.group_id());
    w.str(req.peer_id());
    w.i64(req.block_height());
    w.i32(req.chunk_index());
    w.opt_str(req.has_source_shard(), req.source_shard());
    return w.data();
}

std::string canonical(const GetChunkResponse& resp) {
    CanonicalWriter w("braft.GetChunkResponse");
    w.b(resp.success());
    w.b(resp.has_chunk_data());
    if (resp.has_chunk_data()) {
        w.str(crypto::sha256_string(resp.chunk_data()));
    }
    w.opt_str(resp.has_message(), resp.message());
    w.opt_i64(resp.has_term(), resp.term());
    w.opt_i64(resp.has_ec_seq(), resp.ec_seq());
    return w.data();
}

std::string canonical(const PrepareRequest& req) {
    CanonicalWriter w("braft.PrepareRequest");
    w.str(req.group_id());
    w.str(req.peer_id());
    w.str(req.tx_id());
    w.str(req.tx_data());
    w.str(req.coordinator_shard());
    return w.data();
}

std::string canonical(const TwoPCProof& proof) {
    CanonicalWriter w("braft.TwoPCProof");
    w.str(proof.shard_id());
    w.i64(proof.block_height());
    w.str(proof.block_hash());
    w.i32(proof.record_kind());
    w.str(proof.tx_id());
    w.opt_i64(proof.has_ec_term(), proof.ec_term());
    w.opt_i64(proof.has_ec_seq(), proof.ec_seq());
    w.opt_i32(proof.has_ec_acked(), proof.ec_acked());
    return w.data();
}

std::string canonical(const PrepareResponse& resp) {
    CanonicalWriter w("braft.PrepareResponse");
    w.b(resp.vote());
    w.opt_str(resp.has_message(), resp.message());
    w.b(resp.has_prepare_proof());
    if (resp.has_prepare_proof()) {
        w.str(canonical(resp.prepare_proof()));
        w.opt_str(resp.prepare_proof().has_signature(), resp.prepare_proof().signature());
    }
    return w.data();
}

std::string canonical(const CommitRequest& req) {
    CanonicalWriter w("braft.CommitRequest");
    w.str(req.group_id());
    w.str(req.peer_id());
    w.str(req.tx_id());
    w.opt_bool(req.has_finalize(), req.finalize());
    w.b(req.has_decision_proof());
    if (req.has_decision_proof()) {
        w.str(canonical(req.decision_proof()));
        w.opt_str(req.decision_proof().has_signature(), req.decision_proof().signature());
    }
    return w.data();
}

std::string canonical(const CommitResponse& resp) {
    CanonicalWriter w("braft.CommitResponse");
    w.b(resp.success());
    w.opt_str(resp.has_message(), resp.message());
    return w.data();
}

std::string canonical(const AbortRequest& req) {
    CanonicalWriter w("braft.AbortRequest");
    w.str(req.group_id());
    w.str(req.peer_id());
    w.str(req.tx_id());
    w.opt_bool(req.has_finalize(), req.finalize());
    w.b(req.has_decision_proof());
    if (req.has_decision_proof()) {
        w.str(canonical(req.decision_proof()));
        w.opt_str(req.decision_proof().has_signature(), req.decision_proof().signature());
    }
    return w.data();
}

std::string canonical(const AbortResponse& resp) {
    CanonicalWriter w("braft.AbortResponse");
    w.b(resp.success());
    w.opt_str(resp.has_message(), resp.message());
    return w.data();
}

std::string canonical(const AddPeerRequest& req) {
    CanonicalWriter w("braft.AddPeerRequest");
    w.str(req.group_id());
    w.str(req.leader_id());
    w.str(req.peer_id());
    return w.data();
}

std::string canonical(const AddPeerResponse& resp) {
    CanonicalWriter w("braft.AddPeerResponse");
    write_repeated_str(w, resp.old_peers());
    write_repeated_str(w, resp.new_peers());
    return w.data();
}

std::string canonical(const RemovePeerRequest& req) {
    CanonicalWriter w("braft.RemovePeerRequest");
    w.str(req.group_id());
    w.str(req.leader_id());
    w.str(req.peer_id());
    return w.data();
}

std::string canonical(const RemovePeerResponse& resp) {
    CanonicalWriter w("braft.RemovePeerResponse");
    write_repeated_str(w, resp.old_peers());
    write_repeated_str(w, resp.new_peers());
    return w.data();
}

std::string canonical(const ChangePeersRequest& req) {
    CanonicalWriter w("braft.ChangePeersRequest");
    w.str(req.group_id());
    w.str(req.leader_id());
    write_repeated_str(w, req.new_peers());
    return w.data();
}

std::string canonical(const ChangePeersResponse& resp) {
    CanonicalWriter w("braft.ChangePeersResponse");
    write_repeated_str(w, resp.old_peers());
    write_repeated_str(w, resp.new_peers());
    return w.data();
}

std::string canonical(const SnapshotRequest& req) {
    CanonicalWriter w("braft.SnapshotRequest");
    w.str(req.group_id());
    w.opt_str(req.has_peer_id(), req.peer_id());
    return w.data();
}

std::string canonical(const SnapshotResponse& /*resp*/) {
    CanonicalWriter w("braft.SnapshotResponse");
    return w.data();
}

std::string canonical(const ResetPeerRequest& req) {
    CanonicalWriter w("braft.ResetPeerRequest");
    w.str(req.group_id());
    w.str(req.peer_id());
    write_repeated_str(w, req.old_peers());
    write_repeated_str(w, req.new_peers());
    return w.data();
}

std::string canonical(const ResetPeerResponse& /*resp*/) {
    CanonicalWriter w("braft.ResetPeerResponse");
    return w.data();
}

std::string canonical(const TransferLeaderRequest& req) {
    CanonicalWriter w("braft.TransferLeaderRequest");
    w.str(req.group_id());
    w.str(req.leader_id());
    w.opt_str(req.has_peer_id(), req.peer_id());
    return w.data();
}

std::string canonical(const TransferLeaderResponse& /*resp*/) {
    CanonicalWriter w("braft.TransferLeaderResponse");
    return w.data();
}

std::string canonical(const GetLeaderRequest& req) {
    CanonicalWriter w("braft.GetLeaderRequest");
    w.str(req.group_id());
    w.opt_str(req.has_peer_id(), req.peer_id());
    return w.data();
}

std::string canonical(const GetLeaderResponse& resp) {
    CanonicalWriter w("braft.GetLeaderResponse");
    w.str(resp.leader_id());
    return w.data();
}

std::string canonical(const GetFileRequest& req) {
    CanonicalWriter w("braft.GetFileRequest");
    w.i64(req.reader_id());
    w.str(req.filename());
    w.i64(req.count());
    w.i64(req.offset());
    w.opt_bool(req.has_read_partly(), req.read_partly());
    return w.data();
}

std::string canonical(const GetFileResponse& resp, const butil::IOBuf& attachment) {
    CanonicalWriter w("braft.GetFileResponse");
    w.b(resp.eof());
    w.opt_i64(resp.has_read_size(), resp.read_size());
    w.str(crypto::sha256_iobuf(attachment));
    return w.data();
}

template <typename Msg>
bool sign_msg(Msg* msg) {
    if (!FLAGS_enable_crypto_auth) {
        return true;
    }
    if (msg == nullptr) {
        return false;
    }
    return crypto::sign_bytes(canonical(*msg), msg->mutable_signature());
}

template <typename Msg>
bool verify_msg(const Msg& msg) {
    if (!FLAGS_enable_crypto_auth) {
        return true;
    }
    if (!msg.has_signature() || msg.signature().empty()) {
        return false;
    }
    return crypto::verify_bytes(canonical(msg), msg.signature());
}

template <typename Msg>
bool sign_msg_with_attachment(Msg* msg, const butil::IOBuf& attachment) {
    if (!FLAGS_enable_crypto_auth) {
        return true;
    }
    if (msg == nullptr) {
        return false;
    }
    return crypto::sign_bytes(canonical(*msg, attachment), msg->mutable_signature());
}

template <typename Msg>
bool verify_msg_with_attachment(const Msg& msg, const butil::IOBuf& attachment) {
    if (!FLAGS_enable_crypto_auth) {
        return true;
    }
    if (!msg.has_signature() || msg.signature().empty()) {
        return false;
    }
    return crypto::verify_bytes(canonical(msg, attachment), msg.signature());
}

}  // namespace

bool sign(RequestVoteRequest* req) { return sign_msg(req); }
bool verify(const RequestVoteRequest& req) { return verify_msg(req); }
bool sign(RequestVoteResponse* resp) { return sign_msg(resp); }
bool verify(const RequestVoteResponse& resp) { return verify_msg(resp); }

bool sign(AppendEntriesRequest* req, const butil::IOBuf& attachment) {
    return sign_msg_with_attachment(req, attachment);
}
bool verify(const AppendEntriesRequest& req, const butil::IOBuf& attachment) {
    return verify_msg_with_attachment(req, attachment);
}
bool sign(AppendEntriesResponse* resp) { return sign_msg(resp); }
bool verify(const AppendEntriesResponse& resp) { return verify_msg(resp); }

bool sign(InstallSnapshotRequest* req) { return sign_msg(req); }
bool verify(const InstallSnapshotRequest& req) { return verify_msg(req); }
bool sign(InstallSnapshotResponse* resp) { return sign_msg(resp); }
bool verify(const InstallSnapshotResponse& resp) { return verify_msg(resp); }

bool sign(TimeoutNowRequest* req) { return sign_msg(req); }
bool verify(const TimeoutNowRequest& req) { return verify_msg(req); }
bool sign(TimeoutNowResponse* resp) { return sign_msg(resp); }
bool verify(const TimeoutNowResponse& resp) { return verify_msg(resp); }

bool sign(StoreChunkRequest* req) { return sign_msg(req); }
bool verify(const StoreChunkRequest& req) { return verify_msg(req); }
bool sign(StoreChunkResponse* resp) { return sign_msg(resp); }
bool verify(const StoreChunkResponse& resp) { return verify_msg(resp); }

bool sign(GetChunkRequest* req) { return sign_msg(req); }
bool verify(const GetChunkRequest& req) { return verify_msg(req); }
bool sign(GetChunkResponse* resp) { return sign_msg(resp); }
bool verify(const GetChunkResponse& resp) { return verify_msg(resp); }

bool sign(TwoPCProof* proof) { return sign_msg(proof); }
bool verify(const TwoPCProof& proof) { return verify_msg(proof); }
bool verify_twopc_proof(const TwoPCProof& proof,
                        const std::string& expected_tx_id,
                        int32_t expected_kind,
                        const std::string& expected_shard) {
    if (proof.tx_id() != expected_tx_id ||
        proof.record_kind() != expected_kind ||
        proof.block_height() <= 0 ||
        proof.block_hash().empty() ||
        proof.shard_id().empty()) {
        return false;
    }
    if (!expected_shard.empty() && proof.shard_id() != expected_shard) {
        return false;
    }
    return verify(proof);
}

bool sign(PrepareRequest* req) { return sign_msg(req); }
bool verify(const PrepareRequest& req) { return verify_msg(req); }
bool sign(PrepareResponse* resp) { return sign_msg(resp); }
bool verify(const PrepareResponse& resp) { return verify_msg(resp); }

bool sign(CommitRequest* req) { return sign_msg(req); }
bool verify(const CommitRequest& req) { return verify_msg(req); }
bool sign(CommitResponse* resp) { return sign_msg(resp); }
bool verify(const CommitResponse& resp) { return verify_msg(resp); }

bool sign(AbortRequest* req) { return sign_msg(req); }
bool verify(const AbortRequest& req) { return verify_msg(req); }
bool sign(AbortResponse* resp) { return sign_msg(resp); }
bool verify(const AbortResponse& resp) { return verify_msg(resp); }

bool sign(AddPeerRequest* req) { return sign_msg(req); }
bool verify(const AddPeerRequest& req) { return verify_msg(req); }
bool sign(AddPeerResponse* resp) { return sign_msg(resp); }
bool verify(const AddPeerResponse& resp) { return verify_msg(resp); }

bool sign(RemovePeerRequest* req) { return sign_msg(req); }
bool verify(const RemovePeerRequest& req) { return verify_msg(req); }
bool sign(RemovePeerResponse* resp) { return sign_msg(resp); }
bool verify(const RemovePeerResponse& resp) { return verify_msg(resp); }

bool sign(ChangePeersRequest* req) { return sign_msg(req); }
bool verify(const ChangePeersRequest& req) { return verify_msg(req); }
bool sign(ChangePeersResponse* resp) { return sign_msg(resp); }
bool verify(const ChangePeersResponse& resp) { return verify_msg(resp); }

bool sign(SnapshotRequest* req) { return sign_msg(req); }
bool verify(const SnapshotRequest& req) { return verify_msg(req); }
bool sign(SnapshotResponse* resp) { return sign_msg(resp); }
bool verify(const SnapshotResponse& resp) { return verify_msg(resp); }

bool sign(ResetPeerRequest* req) { return sign_msg(req); }
bool verify(const ResetPeerRequest& req) { return verify_msg(req); }
bool sign(ResetPeerResponse* resp) { return sign_msg(resp); }
bool verify(const ResetPeerResponse& resp) { return verify_msg(resp); }

bool sign(TransferLeaderRequest* req) { return sign_msg(req); }
bool verify(const TransferLeaderRequest& req) { return verify_msg(req); }
bool sign(TransferLeaderResponse* resp) { return sign_msg(resp); }
bool verify(const TransferLeaderResponse& resp) { return verify_msg(resp); }

bool sign(GetLeaderRequest* req) { return sign_msg(req); }
bool verify(const GetLeaderRequest& req) { return verify_msg(req); }
bool sign(GetLeaderResponse* resp) { return sign_msg(resp); }
bool verify(const GetLeaderResponse& resp) { return verify_msg(resp); }

bool sign(GetFileRequest* req) { return sign_msg(req); }
bool verify(const GetFileRequest& req) { return verify_msg(req); }
bool sign(GetFileResponse* resp, const butil::IOBuf& attachment) {
    return sign_msg_with_attachment(resp, attachment);
}
bool verify(const GetFileResponse& resp, const butil::IOBuf& attachment) {
    return verify_msg_with_attachment(resp, attachment);
}

}  // namespace rpc_auth

}  // namespace braft
