#ifndef BRAFT_UTIL_ERASURE_CODER_H
#define BRAFT_UTIL_ERASURE_CODER_H

#include <vector>
#include <string>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <algorithm>
#include <isa-l.h>

namespace braft {

class ErasureCoder {
public:
    ErasureCoder(int k, int m);
    ~ErasureCoder();

    bool encode(const std::string& data, std::vector<std::string>& chunks);
    bool decode(const std::vector<std::string>& chunks, const std::vector<int>& chunk_indices, int chunk_size, std::string& output_data);

private:
    void encode_internal(unsigned char** inputs, unsigned char** outputs, int len);

    int _k;
    int _m;
    unsigned char* _encode_matrix;
    unsigned char* _g_tbls;
};

} // namespace braft

#endif // BRAFT_UTIL_ERASURE_CODER_H
