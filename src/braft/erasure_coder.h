#ifndef BRAFT_UTIL_ERASURE_CODER_H
#define BRAFT_UTIL_ERASURE_CODER_H

#include <vector>
#include <string>

namespace braft {

class ErasureCoder {
public:
    ErasureCoder(int k, int m);
    ~ErasureCoder();

    bool encode(const std::string& data, std::vector<std::string>& chunks);
    bool decode(const std::vector<std::string>& chunks, const std::vector<int>& chunk_indices, int chunk_size, std::string& output_data);

private:
    int _k;
    int _m;
    int _desc;
};

} // namespace braft
#endif // BRAFT_UTIL_ERASURE_CODER_H
