#ifndef LSM_STORAGE_TYPES_HPP
#define LSM_STORAGE_TYPES_HPP

#include <string>
#include <cstdint>
#include <vector>
#include <optional>

namespace lsm {

enum class ValueType : uint8_t {
    Put = 1,
    Tombstone = 2
};

struct Entry {
    std::string key;
    std::string value;
    uint64_t seq_num{0};
    ValueType type{ValueType::Put};

    bool is_tombstone() const {
        return type == ValueType::Tombstone;
    }

    size_t approximate_size() const {
        return key.size() + value.size() + sizeof(seq_num) + sizeof(type);
    }

    bool operator<(const Entry& other) const {
        if (key != other.key) return key < other.key;
        return seq_num > other.seq_num; // Newer sequence numbers sort first
    }
};

struct LookupResult {
    bool found{false};
    std::string value;
    uint64_t seq_num{0};
    bool is_tombstone{false};
};

struct LevelStats {
    int level;
    size_t file_count;
    uint64_t total_bytes;
};

} // namespace lsm

#endif // LSM_STORAGE_TYPES_HPP
