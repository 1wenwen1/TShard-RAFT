#include "braft/erasure_coder.h"
#include <butil/logging.h>
#include <erasurecode/erasurecode.h>

namespace braft {

ErasureCoder::ErasureCoder(int k, int m) : _k(k), _m(m) {
    struct ec_args args = {
        .k = k,
        .m = m,
        .w = 8,
        .hd = m,
        .ct = CHKSUM_NONE
    };
    _desc = liberasurecode_instance_create(EC_BACKEND_LIBERASURECODE_RS_VAND, &args);
    if (_desc < 0) {
        LOG(ERROR) << "Failed to create liberasurecode instance";
    }
}

ErasureCoder::~ErasureCoder() {
    if (_desc >= 0) {
        liberasurecode_instance_destroy(_desc);
    }
}

bool ErasureCoder::encode(const std::string& data, std::vector<std::string>& chunks) {
    if (data.empty() || _desc < 0) return false;
    char **fragments = NULL;
    int num_fragments = 0;
    uint64_t fragment_len = 0;
    
    // liberasurecode_encode takes (desc, orig_data, data_len, encoded_data, encoded_parity, fragment_len)
    char **encoded_data = NULL;
    char **encoded_parity = NULL;

    int rc = liberasurecode_encode(_desc, (const char*)data.data(), data.size(), &encoded_data, &encoded_parity, &fragment_len);
    if (rc != 0) {
        LOG(ERROR) << "liberasurecode encode failed, rc=" << rc;
        return false;
    }
    num_fragments = _k + _m;
    chunks.resize(num_fragments);
    for (int i = 0; i < _k; ++i) {
        chunks[i].assign(encoded_data[i], fragment_len);
    }
    for (int i = 0; i < _m; ++i) {
        chunks[_k + i].assign(encoded_parity[i], fragment_len);
    }
    
    liberasurecode_encode_cleanup(_desc, encoded_data, encoded_parity);
    return true;
}

bool ErasureCoder::decode(const std::vector<std::string>& chunks, const std::vector<int>& chunk_indices, int chunk_size, std::string& output_data) {
    if (_desc < 0 || chunks.size() < (size_t)_k) return false;
    // liberasurecode_decode wants a POSITIONAL fragment array of length K+M with
    // NULL in every slot whose fragment is missing. The previous version passed a
    // COMPACTED array and ignored chunk_indices completely, so any chunk set that
    // was not exactly {0,1,..,n-1} got silently mis-assigned -- e.g. chunks with
    // indices {1,2,3,4} were read as fragments {0,1,2,3} and decoded to garbage.
    const int total = _k + _m;
    std::vector<char*> inputs(total, NULL);
    for (size_t i = 0; i < chunks.size() && i < chunk_indices.size(); ++i) {
        const int idx = chunk_indices[i];
        if (idx < 0 || idx >= total) continue;
        inputs[idx] = (char*)chunks[i].data();
    }
    char *out_data = NULL;
    uint64_t out_data_len = 0;

    // decode signature: liberasurecode_decode(desc, fragments, num_fragments, fragment_len, force_metadata_check, out_data, out_data_len)
    int rc = liberasurecode_decode(_desc, inputs.data(), total, chunk_size, 1, &out_data, &out_data_len);
    if (rc != 0) {
        LOG(ERROR) << "liberasurecode decode failed, rc=" << rc;
        return false;
    }
    output_data.assign(out_data, out_data_len);
    liberasurecode_decode_cleanup(_desc, out_data);
    return true;
}

} // namespace braft
