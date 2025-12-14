#ifndef BRAFT_EXAMPLE_EC_HELPER_H
#define BRAFT_EXAMPLE_EC_HELPER_H

#include <vector>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <isa-l.h> // 必须确保已安装 ISA-L

class ErasureCoder {
public:
    // k: 数据块数量 (Data Chunks)
    // m: 校验块数量 (Parity Chunks)
    // block_size: 每个块的大小 (字节)，必须对齐
    ErasureCoder(int k, int m) : _k(k), _m(m) {
        // 1. 分配矩阵空间
        // 编码矩阵大小为 (k + m) * k
        // 但 ISA-L 的 ec_init_tables 只需要最后 m 行 (校验部分) 的生成矩阵
        // 这里我们生成完整的柯西矩阵 (Cauchy Matrix)，然后提取需要的部分
        _encode_matrix = (unsigned char*)malloc((_k + _m) * _k);
        _g_tbls = (unsigned char*)malloc(_k * _m * 32); // 32 bytes per element for tables

        // 2. 生成柯西矩阵 (Cauchy Matrix) - 这种矩阵总是可逆的
        gf_gen_cauchy1_matrix(_encode_matrix, _k + _m, _k);

        // 3. 初始化编码表 (只使用矩阵的最后 m 行，即校验部分)
        // 指针偏移: _encode_matrix + (_k * _k) 指向校验部分的起始位置
        ec_init_tables(_k, _m, &_encode_matrix[_k * _k], _g_tbls);
    }

    ~ErasureCoder() {
        free(_encode_matrix);
        free(_g_tbls);
    }

    // 核心编码函数
    // inputs:  大小为 k 的数组，每个元素指向一个数据块的内存
    // outputs: 大小为 m 的数组，每个元素指向一个预分配的校验块内存
    // len:     每个块的数据长度 (bytes)
    void encode(unsigned char** inputs, unsigned char** outputs, int len) {
        // 调用 ISA-L 的 ec_encode_data
        // _k: 数据源个数
        // _m: 校验目标个数
        // _g_tbls: 预计算的编码表
        // inputs: 输入数据指针数组
        // outputs: 输出校验指针数组
        // len: 数据长度
        ec_encode_data(len, _k, _m, _g_tbls, inputs, outputs);
    }

    bool encode(const std::string& data, std::vector<std::string>& chunks) {
        if (data.empty()) return false;
        
        size_t total_size = data.size();
        size_t chunk_size = (total_size + _k - 1) / _k;
        // Align to 32 bytes if needed, but for now just ensure it's not 0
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
        
        encode(inputs.data(), outputs.data(), chunk_size);
        return true;
    }

    // 简单的重建/解码函数 (用于恢复丢失的数据)
    bool decode(const std::vector<std::string>& chunks, const std::vector<int>& chunk_indices, int chunk_size, std::string& output_data) {
        if (chunks.size() < _k || chunks.size() != chunk_indices.size()) return false;

        unsigned char* decode_matrix = (unsigned char*)malloc(_k * _k);
        unsigned char* invert_matrix = (unsigned char*)malloc(_k * _k);
        unsigned char* decode_tbls = (unsigned char*)malloc(_k * _k * 32);
        
        // 1. Construct matrix from available rows
        for (int i = 0; i < _k; i++) {
            int idx = chunk_indices[i];
            // Copy the row from _encode_matrix corresponding to the chunk index
            memcpy(decode_matrix + i * _k, _encode_matrix + idx * _k, _k);
        }

        // 2. Invert the matrix
        if (gf_invert_matrix(decode_matrix, invert_matrix, _k) < 0) {
            free(decode_matrix);
            free(invert_matrix);
            free(decode_tbls);
            return false;
        }

        // 3. Initialize tables for the inverted matrix
        ec_init_tables(_k, _k, invert_matrix, decode_tbls);

        // 4. Prepare inputs and outputs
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

        // 5. Perform matrix multiplication to recover original data
        ec_encode_data(chunk_size, _k, _k, decode_tbls, inputs.data(), outputs.data());

        // 6. Assemble the data
        output_data.clear();
        for (int i = 0; i < _k; i++) {
            output_data += recovered_chunks[i];
        }

        free(decode_matrix);
        free(invert_matrix);
        free(decode_tbls);
        return true;
    }
    
private:
    int _k;
    int _m;
    unsigned char* _encode_matrix;
    unsigned char* _g_tbls;
};

#endif // BRAFT_EXAMPLE_EC_HELPER_H
