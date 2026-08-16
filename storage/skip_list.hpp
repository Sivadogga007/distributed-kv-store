#ifndef LSM_STORAGE_SKIP_LIST_HPP
#define LSM_STORAGE_SKIP_LIST_HPP

#include <vector>
#include <string>
#include <memory>
#include <random>
#include <shared_mutex>
#include <atomic>
#include <optional>
#include <mutex>
#include "types.hpp"

namespace lsm {

class SkipList {
public:
    static constexpr int MAX_HEIGHT = 16;
    static constexpr double P_FACTOR = 0.5;

    struct Node {
        Entry entry;
        std::vector<std::shared_ptr<Node>> forward;

        Node(Entry e, int height)
            : entry(std::move(e)), forward(height, nullptr) {}
    };

    explicit SkipList()
        : head_(std::make_shared<Node>(Entry{"", "", 0, ValueType::Put}, MAX_HEIGHT)),
          current_height_(1),
          num_entries_(0),
          total_bytes_(0),
          rng_(1337) {}

    void insert(const std::string& key, const std::string& value, uint64_t seq_num, ValueType type = ValueType::Put) {
        std::unique_lock<std::shared_mutex> lock(rw_lock_);

        std::vector<std::shared_ptr<Node>> update(MAX_HEIGHT, nullptr);
        auto current = head_;

        for (int i = current_height_ - 1; i >= 0; --i) {
            while (current->forward[i] && current->forward[i]->entry.key < key) {
                current = current->forward[i];
            }
            update[i] = current;
        }

        int node_height = random_height();
        if (node_height > current_height_) {
            for (int i = current_height_; i < node_height; ++i) {
                update[i] = head_;
            }
            current_height_ = node_height;
        }

        Entry new_entry{key, value, seq_num, type};
        auto new_node = std::make_shared<Node>(new_entry, node_height);

        for (int i = 0; i < node_height; ++i) {
            new_node->forward[i] = update[i]->forward[i];
            update[i]->forward[i] = new_node;
        }

        num_entries_++;
        total_bytes_ += new_entry.approximate_size();
    }

    LookupResult get(const std::string& key, uint64_t max_seq_num = UINT64_MAX) const {
        std::shared_lock<std::shared_mutex> lock(rw_lock_);

        auto current = head_;
        for (int i = current_height_ - 1; i >= 0; --i) {
            while (current->forward[i] && current->forward[i]->entry.key < key) {
                current = current->forward[i];
            }
        }

        current = current->forward[0];

        LookupResult best_result;
        best_result.found = false;

        // Traverse all versions for this key
        while (current && current->entry.key == key) {
            if (current->entry.seq_num <= max_seq_num) {
                if (!best_result.found || current->entry.seq_num > best_result.seq_num) {
                    best_result.found = true;
                    best_result.value = current->entry.value;
                    best_result.seq_num = current->entry.seq_num;
                    best_result.is_tombstone = current->entry.is_tombstone();
                }
            }
            current = current->forward[0];
        }

        return best_result;
    }

    std::vector<Entry> get_all_entries() const {
        std::shared_lock<std::shared_mutex> lock(rw_lock_);
        std::vector<Entry> entries;
        auto current = head_->forward[0];
        while (current) {
            entries.push_back(current->entry);
            current = current->forward[0];
        }
        return entries;
    }

    size_t size() const { return num_entries_; }
    size_t byte_size() const { return total_bytes_; }
    bool empty() const { return num_entries_ == 0; }

private:
    int random_height() {
        int height = 1;
        while (height < MAX_HEIGHT && dist_(rng_) < P_FACTOR) {
            height++;
        }
        return height;
    }

    std::shared_ptr<Node> head_;
    int current_height_;
    size_t num_entries_;
    size_t total_bytes_;
    mutable std::shared_mutex rw_lock_;
    std::mt19937 rng_;
    std::uniform_real_distribution<double> dist_{0.0, 1.0};
};

} // namespace lsm

#endif // LSM_STORAGE_SKIP_LIST_HPP
