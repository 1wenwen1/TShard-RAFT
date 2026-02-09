#include "braft/erasure_coder.h"

namespace braft {

ErasureCoder::ErasureCoder(int k, int m) : _k(k), _m(m) {
    _encode_matrix = (unsigned char*)malloc((_k + _m) * _k);
    _g_tbls = (unsigned char*)malloc(_k * _m * 32);
    gf_gen_cauchy1_matrix(_encode_matrix, _k + _m, _k);
    ec_init_tables(_k, _m, &_encode_matrix[_k * _k], _g_tbls);
}

ErasureCoder::~ErasureCoder() {
    free(_encode_matrix);
    free(_g_tbls);
}

void ErasureCoder::encode_internal(unsigned char** inputs, unsigned char** outputs, int len) {
    ec_encode_data(len, _k, _m, _g_tbls, inputs, outputs);
}

// The actual logic of encoding data into chunks
// Not yet carefully reviewed, hopefully no bugs here
bool ErasureCoder::encode(const std::string& data, std::vector<std::string>& chunks) {
    if (data.empty()) return false;
    
    size_t total_size = data.size();
    size_t chunk_size = (total_size + _k - 1) / _k;
    if (chunk_size == 0) chunk_size = 1;

    chunks.resize(_k + _m);
    std::vector<unsigned char*> inputs(_k);
    std::vector<unsigned char*> outputs(_m);
    
    for (int i = 0; i < _k; ++i) {
        chunks[i].resize(chunk_size, 0); 
        size_t start = i * chunk_size;
        if (start < total_size) {
            size_t len = std::min(chunk_size, total_size - start);
            memcpy(&chunks[i][0], data.data() + start, len);
        }
        inputs[i] = (unsigned char*)chunks[i].data();
    }
    
    for (int i = 0; i < _m; ++i) {
        chunks[_k + i].resize(chunk_size);
        outputs[i] = (unsigned char*)chunks[_k + i].data();
    }
    
    encode_internal(inputs.data(), outputs.data(), chunk_size);
    return true;
}

bool ErasureCoder::decode(const std::vector<std::string>& chunks, const std::vector<int>& chunk_indices, int chunk_size, std::string& output_data) {
    if (chunks.size() < (size_t)_k || chunks.size() != chunk_indices.size()) return false;

    unsigned char* decode_matrix = (unsigned char*)malloc(_k * _k);
    unsigned char* invert_matrix = (unsigned char*)malloc(_k * _k);
    unsigned char* decode_tbls = (unsigned char*)malloc(_k * _k * 32);
    
    for (int i = 0; i < _k; i++) {
        int idx = chunk_indices[i];
        memcpy(decode_matrix + i * _k, _encode_matrix + idx * _k, _k);
    }

    if (gf_invert_matrix(decode_matrix, invert_matrix, _k) < 0) {
        free(decode_matrix);
        free(invert_matrix);
        free(decode_tbls);
        return false;
    }

    ec_init_tables(_k, _k, invert_matrix, decode_tbls);

    std::vector<unsigned char*> inputs(_k);
    std::vector<unsigned char*> outputs(_k);
    std::vector<std::string> recovered_chunks(_k);

    for (int i = 0; i < _k; i++) {
        inputs[i] = (unsigned char*)chunks[i].data();
    }
    
    for (int i = 0; i < _k; i++) {
        recovered_chunks[i].resize(chunk_size);
        outputs[i] = (unsigned char*)recovered_chunks[i].data();
    }

    ec_encode_data(chunk_size, _k, _k, decode_tbls, inputs.data(), outputs.data());

    output_data.clear();
    for (int i = 0; i < _k; i++) {
        output_data += recovered_chunks[i];
    }

    free(decode_matrix);
    free(invert_matrix);
    free(decode_tbls);
    return true;
}

} // namespace braft
