#include "braft/erasure_coder.h"
#include <algorithm>
#include <butil/logging.h>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <vector>

namespace braft {
namespace {

constexpr uint32_t kGFPoly = 0x1100Bu;    // x^16 + x^12 + x^3 + x + 1 (order 65535)
constexpr uint32_t kGFOrder = 65535u;
constexpr uint16_t kLogZero = 0xFFFFu;

uint16_t g_exp[2 * kGFOrder];
uint16_t g_log[kGFOrder + 1];
std::once_flag g_tables_once;

void init_gf_tables() {
    std::call_once(g_tables_once, []() {
        g_log[0] = kLogZero;
        uint32_t x = 1;
        for (uint32_t i = 0; i < kGFOrder; ++i) {
            g_exp[i] = static_cast<uint16_t>(x);
            g_exp[i + kGFOrder] = static_cast<uint16_t>(x);
            g_log[x] = static_cast<uint16_t>(i);
            x <<= 1;
            if (x & 0x10000u) {
                x ^= kGFPoly;
            }
        }
    });
}

inline uint16_t gf_inv(uint16_t a) {
    return g_exp[kGFOrder - g_log[a]];
}

inline uint16_t read_u16_le(const uint8_t* p) {
    return static_cast<uint16_t>(p[0]) | (static_cast<uint16_t>(p[1]) << 8);
}

inline void write_u16_le(uint8_t* p, uint16_t v) {
    p[0] = static_cast<uint8_t>(v & 0xFFu);
    p[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
}

inline uint32_t read_u32_le(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) |
           (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) |
           (static_cast<uint32_t>(p[3]) << 24);
}

inline void write_u32_le(uint8_t* p, uint32_t v) {
    p[0] = static_cast<uint8_t>(v & 0xFFu);
    p[1] = static_cast<uint8_t>((v >> 8) & 0xFFu);
    p[2] = static_cast<uint8_t>((v >> 16) & 0xFFu);
    p[3] = static_cast<uint8_t>((v >> 24) & 0xFFu);
}

} // namespace

ErasureCoder::ErasureCoder(int k, int m) : _k(k), _m(m), _valid(false) {
    init_gf_tables();
    if (_k <= 0 || _m < 0 || _k + _m > static_cast<int>(kGFOrder)) {
        LOG(ERROR) << "Invalid GF(2^16) RS parameters: k=" << _k << " m=" << _m
                   << " (require k>=1, m>=0, k+m<=" << kGFOrder << ")";
        return;
    }
    _valid = true;
}

ErasureCoder::~ErasureCoder() = default;

bool ErasureCoder::encode(const std::string& data, std::vector<std::string>& chunks) {
    if (!_valid || data.empty() || data.size() > UINT32_MAX - 4) {
        return false;
    }

    const size_t payload_len = data.size() + 4;
    const size_t sym_per_chunk =
        (payload_len + static_cast<size_t>(2 * _k) - 1) / static_cast<size_t>(2 * _k);
    const size_t chunk_bytes = sym_per_chunk * 2;
    const size_t total_padded = chunk_bytes * static_cast<size_t>(_k);

    std::vector<uint8_t> padded(total_padded, 0);
    write_u32_le(padded.data(), static_cast<uint32_t>(data.size()));
    std::memcpy(padded.data() + 4, data.data(), data.size());

    chunks.assign(static_cast<size_t>(_k + _m), std::string(chunk_bytes, '\0'));

    // Copy systematic data chunks verbatim and cache symbol logs once so
    // parity generation avoids repeating g_log[] m times per symbol.
    std::vector<uint16_t> data_logs(static_cast<size_t>(_k) * sym_per_chunk, kLogZero);
    for (int j = 0; j < _k; ++j) {
        const uint8_t* src = padded.data() + static_cast<size_t>(j) * chunk_bytes;
        std::memcpy(&chunks[j][0], src, chunk_bytes);
        uint16_t* log_row = &data_logs[static_cast<size_t>(j) * sym_per_chunk];
        for (size_t s = 0; s < sym_per_chunk; ++s) {
            const uint16_t v = read_u16_le(src + s * 2);
            log_row[s] = g_log[v];
        }
    }

    // Generate parity chunks using Cauchy matrix C[i, j] = 1 / ((k + i) ^ j).
    // All (k + i) and j are distinct in [0, k + m - 1] <= 65535, so every
    // denominator is non-zero and every k x k submatrix of [I_k; C] is invertible.
    std::vector<uint16_t> out_syms(sym_per_chunk);
    for (int i = 0; i < _m; ++i) {
        std::fill(out_syms.begin(), out_syms.end(), 0);
        const uint16_t xi = static_cast<uint16_t>(_k + i);
        for (int j = 0; j < _k; ++j) {
            const uint16_t coeff = gf_inv(static_cast<uint16_t>(xi ^ static_cast<uint16_t>(j)));
            const uint16_t lc = g_log[coeff];
            const uint16_t* log_row = &data_logs[static_cast<size_t>(j) * sym_per_chunk];
            for (size_t s = 0; s < sym_per_chunk; ++s) {
                const uint16_t ld = log_row[s];
                if (ld != kLogZero) {
                    out_syms[s] ^= g_exp[static_cast<size_t>(lc) + static_cast<size_t>(ld)];
                }
            }
        }
        uint8_t* dst = reinterpret_cast<uint8_t*>(&chunks[_k + i][0]);
        for (size_t s = 0; s < sym_per_chunk; ++s) {
            write_u16_le(dst + s * 2, out_syms[s]);
        }
    }
    return true;
}

bool ErasureCoder::decode(const std::vector<std::string>& chunks,
                          const std::vector<int>& chunk_indices,
                          int /*chunk_size*/,
                          std::string& output_data) {
    if (!_valid || chunks.size() < static_cast<size_t>(_k) ||
        chunk_indices.size() < static_cast<size_t>(_k)) {
        return false;
    }

    const int n_total = _k + _m;
    std::vector<int> sel_idx;
    std::vector<const std::string*> sel_ptr;
    sel_idx.reserve(static_cast<size_t>(_k));
    sel_ptr.reserve(static_cast<size_t>(_k));
    std::vector<uint8_t> seen(static_cast<size_t>(n_total), 0);

    size_t chunk_bytes = 0;
    for (size_t i = 0; i < chunks.size() && sel_idx.size() < static_cast<size_t>(_k); ++i) {
        const int idx = chunk_indices[i];
        if (idx < 0 || idx >= n_total || seen[idx]) {
            continue;
        }
        if (chunks[i].empty() || (chunks[i].size() & 1u) != 0) {
            continue;
        }
        if (chunk_bytes == 0) {
            chunk_bytes = chunks[i].size();
        } else if (chunks[i].size() != chunk_bytes) {
            continue;
        }
        seen[idx] = 1;
        sel_idx.push_back(idx);
        sel_ptr.push_back(&chunks[i]);
    }

    if (sel_idx.size() < static_cast<size_t>(_k) || chunk_bytes == 0) {
        LOG(ERROR) << "GF(2^16) RS decode failed: need " << _k
                   << " valid distinct chunks, got " << sel_idx.size();
        return false;
    }

    const size_t sym_per_chunk = chunk_bytes / 2;
    const size_t total_bytes = chunk_bytes * static_cast<size_t>(_k);

    // Fast path: all systematic data chunks 0..k-1 are available.
    std::vector<const std::string*> direct(static_cast<size_t>(_k), nullptr);
    bool all_data = true;
    for (int i = 0; i < _k; ++i) {
        if (sel_idx[i] < _k) {
            direct[sel_idx[i]] = sel_ptr[i];
        } else {
            all_data = false;
        }
    }

    std::vector<uint8_t> raw(total_bytes, 0);
    if (all_data) {
        for (int j = 0; j < _k; ++j) {
            std::memcpy(raw.data() + static_cast<size_t>(j) * chunk_bytes,
                        direct[j]->data(), chunk_bytes);
        }
    } else {
        // Build k x k decoding matrix A and RHS symbol rows B.
        std::vector<uint16_t> mat(static_cast<size_t>(_k) * static_cast<size_t>(_k), 0);
        std::vector<uint16_t> rhs(static_cast<size_t>(_k) * sym_per_chunk, 0);

        for (int r = 0; r < _k; ++r) {
            const int idx = sel_idx[r];
            uint16_t* arow = &mat[static_cast<size_t>(r) * static_cast<size_t>(_k)];
            if (idx < _k) {
                arow[idx] = 1;
            } else {
                const uint16_t xi = static_cast<uint16_t>(idx);
                for (int c = 0; c < _k; ++c) {
                    arow[c] = gf_inv(static_cast<uint16_t>(xi ^ static_cast<uint16_t>(c)));
                }
            }
            const uint8_t* src = reinterpret_cast<const uint8_t*>(sel_ptr[r]->data());
            uint16_t* brow = &rhs[static_cast<size_t>(r) * sym_per_chunk];
            for (size_t s = 0; s < sym_per_chunk; ++s) {
                brow[s] = read_u16_le(src + s * 2);
            }
        }

        // Gauss-Jordan elimination over GF(2^16).
        for (int col = 0; col < _k; ++col) {
            int piv = col;
            while (piv < _k && mat[static_cast<size_t>(piv) * _k + col] == 0) {
                ++piv;
            }
            if (piv == _k) {
                LOG(ERROR) << "GF(2^16) RS decode failed: singular matrix at col=" << col;
                return false;
            }
            if (piv != col) {
                uint16_t* a1 = &mat[static_cast<size_t>(col) * _k];
                uint16_t* a2 = &mat[static_cast<size_t>(piv) * _k];
                for (int c = col; c < _k; ++c) {
                    std::swap(a1[c], a2[c]);
                }
                uint16_t* b1 = &rhs[static_cast<size_t>(col) * sym_per_chunk];
                uint16_t* b2 = &rhs[static_cast<size_t>(piv) * sym_per_chunk];
                for (size_t s = 0; s < sym_per_chunk; ++s) {
                    std::swap(b1[s], b2[s]);
                }
            }

            uint16_t* a_piv = &mat[static_cast<size_t>(col) * _k];
            uint16_t* b_piv = &rhs[static_cast<size_t>(col) * sym_per_chunk];
            const uint16_t inv_p = gf_inv(a_piv[col]);
            if (inv_p != 1) {
                const uint16_t lp = g_log[inv_p];
                for (int c = col; c < _k; ++c) {
                    const uint16_t v = a_piv[c];
                    if (v != 0) {
                        a_piv[c] = g_exp[static_cast<size_t>(lp) + static_cast<size_t>(g_log[v])];
                    }
                }
                for (size_t s = 0; s < sym_per_chunk; ++s) {
                    const uint16_t v = b_piv[s];
                    if (v != 0) {
                        b_piv[s] = g_exp[static_cast<size_t>(lp) + static_cast<size_t>(g_log[v])];
                    }
                }
            }

            for (int r = 0; r < _k; ++r) {
                if (r == col) {
                    continue;
                }
                uint16_t* a_row = &mat[static_cast<size_t>(r) * _k];
                const uint16_t fac = a_row[col];
                if (fac == 0) {
                    continue;
                }
                const uint16_t lf = g_log[fac];
                for (int c = col; c < _k; ++c) {
                    const uint16_t v = a_piv[c];
                    if (v != 0) {
                        a_row[c] ^= g_exp[static_cast<size_t>(lf) + static_cast<size_t>(g_log[v])];
                    }
                }
                uint16_t* b_row = &rhs[static_cast<size_t>(r) * sym_per_chunk];
                for (size_t s = 0; s < sym_per_chunk; ++s) {
                    const uint16_t v = b_piv[s];
                    if (v != 0) {
                        b_row[s] ^= g_exp[static_cast<size_t>(lf) + static_cast<size_t>(g_log[v])];
                    }
                }
            }
        }

        for (int j = 0; j < _k; ++j) {
            uint8_t* dst = raw.data() + static_cast<size_t>(j) * chunk_bytes;
            const uint16_t* b_row = &rhs[static_cast<size_t>(j) * sym_per_chunk];
            for (size_t s = 0; s < sym_per_chunk; ++s) {
                write_u16_le(dst + s * 2, b_row[s]);
            }
        }
    }

    if (raw.size() < 4) {
        return false;
    }
    const uint32_t orig_len = read_u32_le(raw.data());
    if (orig_len > raw.size() - 4) {
        LOG(ERROR) << "GF(2^16) RS decode failed: corrupt length prefix orig_len="
                   << orig_len << " max=" << (raw.size() - 4);
        return false;
    }
    output_data.assign(reinterpret_cast<const char*>(raw.data() + 4), orig_len);
    return true;
}

} // namespace braft
