#ifndef LSM_STORAGE_BLOOM_FILTER_HPP
#define LSM_STORAGE_BLOOM_FILTER_HPP

#include <vector>
#include <string>
#include <cstdint>
#include <cmath>
#include <algorithm>

namespace lsm {

class BloomFilter {
public:
    explicit BloomFilter(size_t expected_elements = 1000, double false_positive_rate = 0.01) {
        if (expected_elements == 0) expected_elements = 1;
        if (false_positive_rate <= 0.0 || false_positive_rate >= 1.0) false_positive_rate = 0.01;

        // Optimal bit count: m = - (n * ln(p)) / (ln(2)^2)
        double num_bits_d = -static_cast<double>(expected_elements) * std::log(false_positive_rate) / (std::log(2.0) * std::log(2.0));
        num_bits_ = std::max(static_cast<size_t>(num_bits_d), static_cast<size_t>(64));
        
        // Round to multiple of 8
        num_bits_ = ((num_bits_ + 7) / 8) * 8;
        bit_array_.resize(num_bits_ / 8, 0);

        // Optimal hash count: k = (m / n) * ln(2)
        double k_d = (static_cast<double>(num_bits_) / static_cast<double>(expected_elements)) * std::log(2.0);
        num_hashes_ = std::clamp(static_cast<size_t>(std::round(k_d)), static_cast<size_t>(1), static_cast<size_t>(30));
    }

    // Constructor from serialized bytes
    BloomFilter(std::vector<uint8_t> bit_array, size_t num_hashes)
        : bit_array_(std::move(bit_array)),
          num_hashes_(num_hashes),
          num_bits_(bit_array_.size() * 8) {}

    void add(const std::string& key) {
        if (num_bits_ == 0) return;
        uint64_t h1 = hash1(key);
        uint64_t h2 = hash2(key);

        for (size_t i = 0; i < num_hashes_; ++i) {
            uint64_t combined = (h1 + i * h2) % num_bits_;
            set_bit(combined);
        }
    }

    bool may_contain(const std::string& key) const {
        if (num_bits_ == 0 || bit_array_.empty()) return true;
        uint64_t h1 = hash1(key);
        uint64_t h2 = hash2(key);

        for (size_t i = 0; i < num_hashes_; ++i) {
            uint64_t combined = (h1 + i * h2) % num_bits_;
            if (!get_bit(combined)) {
                return false; // Definitely not present
            }
        }
        return true; // May be present
    }

    const std::vector<uint8_t>& get_bytes() const { return bit_array_; }
    size_t get_num_hashes() const { return num_hashes_; }
    size_t get_num_bits() const { return num_bits_; }

private:
    void set_bit(size_t bit_idx) {
        bit_array_[bit_idx / 8] |= (1 << (bit_idx % 8));
    }

    bool get_bit(size_t bit_idx) const {
        return (bit_array_[bit_idx / 8] & (1 << (bit_idx % 8))) != 0;
    }

    // FNV-1a 64-bit hash
    static uint64_t hash1(const std::string& str) {
        uint64_t hash = 14695981039346656037ULL;
        for (char c : str) {
            hash ^= static_cast<uint8_t>(c);
            hash *= 1099511628211ULL;
        }
        return hash;
    }

    // Murmur-style mixer hash
    static uint64_t hash2(const std::string& str) {
        uint64_t hash = 0x517cc1b727220a95ULL;
        for (char c : str) {
            hash = (hash ^ static_cast<uint8_t>(c)) * 0xbf58476d1ce4e5b9ULL;
            hash = (hash << 31) | (hash >> 33);
        }
        return hash;
    }

    std::vector<uint8_t> bit_array_;
    size_t num_hashes_;
    size_t num_bits_;
};

} // namespace lsm

#endif // LSM_STORAGE_BLOOM_FILTER_HPP
