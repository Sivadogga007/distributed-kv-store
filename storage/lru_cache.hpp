#ifndef LSM_STORAGE_LRU_CACHE_HPP
#define LSM_STORAGE_LRU_CACHE_HPP

#include <list>
#include <unordered_map>
#include <string>
#include <mutex>
#include <optional>
#include <cstdint>

namespace lsm {

template <typename Key, typename Value>
class LRUCache {
public:
    explicit LRUCache(size_t capacity_bytes)
        : max_bytes_(capacity_bytes), current_bytes_(0), hits_(0), misses_(0) {}

    std::optional<Value> get(const Key& key) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = map_.find(key);
        if (it == map_.end()) {
            misses_++;
            return std::nullopt;
        }

        hits_++;
        // Move to front of LRU list
        items_.splice(items_.begin(), items_, it->second);
        return it->second->second;
    }

    void put(const Key& key, Value val, size_t entry_bytes) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = map_.find(key);
        if (it != map_.end()) {
            current_bytes_ -= it->second->third;
            items_.erase(it->second);
            map_.erase(it);
        }

        while (current_bytes_ + entry_bytes > max_bytes_ && !items_.empty()) {
            auto last = items_.end();
            --last;
            current_bytes_ -= last->third;
            map_.erase(last->first);
            items_.pop_back();
        }

        items_.emplace_front(Item{key, std::move(val), entry_bytes});
        map_[key] = items_.begin();
        current_bytes_ += entry_bytes;
    }

    void clear() {
        std::lock_guard<std::mutex> lock(mutex_);
        items_.clear();
        map_.clear();
        current_bytes_ = 0;
    }

    size_t get_current_bytes() const { return current_bytes_; }
    uint64_t get_hits() const { return hits_; }
    uint64_t get_misses() const { return misses_; }
    double hit_rate() const {
        uint64_t total = hits_ + misses_;
        return total == 0 ? 0.0 : static_cast<double>(hits_) / total;
    }

private:
    struct Item {
        Key first;
        Value second;
        size_t third; // Size in bytes
    };

    size_t max_bytes_;
    size_t current_bytes_;
    uint64_t hits_;
    uint64_t misses_;
    std::list<Item> items_;
    std::unordered_map<Key, typename std::list<Item>::iterator> map_;
    std::mutex mutex_;
};

} // namespace lsm

#endif // LSM_STORAGE_LRU_CACHE_HPP
