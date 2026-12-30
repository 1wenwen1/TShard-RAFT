#ifndef BRAFT_UTIL_ERASURE_CODER_H
#define BRAFT_UTIL_ERASURE_CODER_H

#include <string>
#include <vector>

namespace braft {

// Systematic Cauchy Reed-Solomon coder over GF(2^16) (primitive poly 0x1100B).
// Supports any (k, m) with k >= 1, m >= 0, and k + m <= 65535 (no 255-shard
// GF(2^8) limit). Encodes a 4-byte little-endian length prefix inside the
// payload so decode() recovers the exact original byte sequence.
class ErasureCoder {
public:
    ErasureCoder(int k, int m);
    ~ErasureCoder();

    bool encode(const std::string& data, std::vector<std::string>& chunks);
    bool decode(const std::vector<std::string>& chunks,
                const std::vector<int>& chunk_indices,
                int chunk_size,
                std::string& output_data);

private:
    int _k;
    int _m;
    bool _valid;
};

} // namespace braft
#endif // BRAFT_UTIL_ERASURE_CODER_H
