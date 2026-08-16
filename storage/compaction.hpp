#ifndef LSM_STORAGE_COMPACTION_HPP
#define LSM_STORAGE_COMPACTION_HPP

#include <vector>
#include <string>
#include <memory>
#include <map>
#include <queue>
#include <filesystem>
#include <iostream>

#include "types.hpp"
#include "sstable.hpp"

namespace lsm {

class LevelController {
public:
    static constexpr size_t MAX_LEVELS = 4;
    static constexpr size_t L0_COMPACTION_TRIGGER = 4; // 4 files in L0 triggers compaction to L1

    explicit LevelController(std::string db_path, std::shared_ptr<LRUCache<std::string, std::vector<Entry>>> cache = nullptr)
        : db_path_(std::move(db_path)), block_cache_(std::move(cache)), next_file_id_(1), total_compaction_written_bytes_(0) {
        levels_.resize(MAX_LEVELS);
    }

    void add_l0_sstable(std::shared_ptr<SSTableReader> reader) {
        std::lock_guard<std::mutex> lock(mutex_);
        levels_[0].insert(levels_[0].begin(), reader); // Newest L0 file at front
    }

    LookupResult get(const std::string& key, uint64_t max_seq_num) {
        std::lock_guard<std::mutex> lock(mutex_);

        // 1. Search Level 0 from newest to oldest
        for (const auto& sst : levels_[0]) {
            LookupResult res = sst->get(key, max_seq_num);
            if (res.found) return res;
        }

        // 2. Search Level 1..N
        for (size_t lvl = 1; lvl < levels_.size(); ++lvl) {
            for (const auto& sst : levels_[lvl]) {
                LookupResult res = sst->get(key, max_seq_num);
                if (res.found) return res;
            }
        }

        return LookupResult{false, "", 0, false};
    }

    bool needs_compaction(size_t level = 0) const {
        std::lock_guard<std::mutex> lock(mutex_);
        if (level == 0) {
            return levels_[0].size() >= L0_COMPACTION_TRIGGER;
        }
        return false;
    }

    bool perform_l0_compaction() {
        std::vector<std::shared_ptr<SSTableReader>> l0_files;
        std::vector<std::shared_ptr<SSTableReader>> l1_files;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (levels_[0].size() < L0_COMPACTION_TRIGGER) return false;
            l0_files = levels_[0];
            l1_files = levels_[1];
        }

        // Multi-way sorted merge of all L0 + overlapping L1 files
        std::map<std::string, Entry> merged_map;

        // Oldest to newest replay
        for (auto it = l1_files.rbegin(); it != l1_files.rend(); ++it) {
            for (const auto& e : (*it)->scan_all()) {
                merged_map[e.key] = e;
            }
        }
        for (auto it = l0_files.rbegin(); it != l0_files.rend(); ++it) {
            for (const auto& e : (*it)->scan_all()) {
                merged_map[e.key] = e;
            }
        }

        // Create new compacted L1 SSTable
        uint64_t file_id = next_file_id_++;
        std::string new_l1_path = db_path_ + "/L1_" + std::to_string(file_id) + ".sst";
        SSTableBuilder builder(new_l1_path, merged_map.size());

        for (const auto& kv : merged_map) {
            // If bottom-level compaction and tombstone, can optionally drop if all levels covered
            builder.add(kv.second);
        }
        builder.finish();
        total_compaction_written_bytes_ += builder.total_written_bytes();

        auto new_l1_reader = SSTableReader::open(new_l1_path, block_cache_);

        // Atomically replace L0 and L1 file lists
        {
            std::lock_guard<std::mutex> lock(mutex_);
            levels_[0].clear();
            levels_[1].clear();
            if (new_l1_reader) {
                levels_[1].push_back(new_l1_reader);
            }

            // Remove old on-disk files
            for (const auto& f : l0_files) {
                std::error_code ec;
                std::filesystem::remove(f->path(), ec);
            }
            for (const auto& f : l1_files) {
                std::error_code ec;
                std::filesystem::remove(f->path(), ec);
            }
        }

        return true;
    }

    std::vector<LevelStats> get_stats() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<LevelStats> stats;
        for (size_t lvl = 0; lvl < levels_.size(); ++lvl) {
            uint64_t total_b = 0;
            for (const auto& sst : levels_[lvl]) {
                total_b += sst->get_file_size();
            }
            stats.push_back(LevelStats{static_cast<int>(lvl), levels_[lvl].size(), total_b});
        }
        return stats;
    }

    uint64_t get_total_compaction_written_bytes() const { return total_compaction_written_bytes_; }

private:
    std::string db_path_;
    std::shared_ptr<LRUCache<std::string, std::vector<Entry>>> block_cache_;
    std::vector<std::vector<std::shared_ptr<SSTableReader>>> levels_;
    std::atomic<uint64_t> next_file_id_;
    std::atomic<uint64_t> total_compaction_written_bytes_;
    mutable std::mutex mutex_;
};

} // namespace lsm

#endif // LSM_STORAGE_COMPACTION_HPP
