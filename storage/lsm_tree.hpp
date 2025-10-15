#ifndef LSM_STORAGE_LSM_TREE_HPP
#define LSM_STORAGE_LSM_TREE_HPP

#include <string>
#include <memory>
#include <atomic>
#include <mutex>
#include <filesystem>
#include <iostream>

#include "types.hpp"
#include "skip_list.hpp"
#include "wal.hpp"
#include "sstable.hpp"
#include "compaction.hpp"
#include "lru_cache.hpp"

namespace lsm {

struct LSMOptions {
    std::string db_path{"./lsm_data"};
    size_t memtable_size_limit{64 * 1024}; // 64KB for agile testing/compaction, tunable to 4MB/64MB
    size_t block_cache_size{4 * 1024 * 1024}; // 4MB LRU cache
    bool auto_compaction{true};
    bool sync_wal{true};
};

class LSMTree {
public:
    explicit LSMTree(LSMOptions options = LSMOptions{})
        : options_(std::move(options)),
          seq_num_(0),
          next_sstable_id_(1),
          user_bytes_written_(0),
          total_disk_bytes_written_(0) {
        
        std::filesystem::create_directories(options_.db_path);

        block_cache_ = std::make_shared<LRUCache<std::string, std::vector<Entry>>>(options_.block_cache_size);
        levels_ = std::make_unique<LevelController>(options_.db_path, block_cache_);
        memtable_ = std::make_shared<SkipList>();

        init_and_recover();
    }

    ~LSMTree() {
        close();
    }

    bool put(const std::string& key, const std::string& value) {
        return write_entry(key, value, ValueType::Put);
    }

    bool remove(const std::string& key) {
        return write_entry(key, "", ValueType::Tombstone);
    }

    std::optional<std::string> get(const std::string& key) {
        return get_at_snapshot(key, seq_num_.load());
    }

    std::optional<std::string> get_at_snapshot(const std::string& key, uint64_t snapshot_seq) {
        // 1. Search Active Memtable
        LookupResult res = memtable_->get(key, snapshot_seq);
        if (res.found) {
            if (res.is_tombstone) return std::nullopt;
            return res.value;
        }

        // 2. Search Immutable Memtable (if present)
        std::shared_ptr<SkipList> imm;
        {
            std::lock_guard<std::mutex> lock(mem_mutex_);
            imm = imm_memtable_;
        }
        if (imm) {
            res = imm->get(key, snapshot_seq);
            if (res.found) {
                if (res.is_tombstone) return std::nullopt;
                return res.value;
            }
        }

        // 3. Search On-Disk SSTable Levels via Bloom Filters + Sparse Indices
        res = levels_->get(key, snapshot_seq);
        if (res.found) {
            if (res.is_tombstone) return std::nullopt;
            return res.value;
        }

        return std::nullopt;
    }

    void flush() {
        std::shared_ptr<SkipList> to_flush;
        {
            std::lock_guard<std::mutex> lock(mem_mutex_);
            if (memtable_->empty()) return;
            imm_memtable_ = memtable_;
            memtable_ = std::make_shared<SkipList>();

            // Rotate WAL
            if (wal_) wal_->close();
            std::string new_wal_path = options_.db_path + "/wal_" + std::to_string(++next_sstable_id_) + ".log";
            wal_ = std::make_unique<WriteAheadLog>(new_wal_path);
            to_flush = imm_memtable_;
        }

        if (to_flush && !to_flush->empty()) {
            flush_memtable_to_l0(to_flush);
            {
                std::lock_guard<std::mutex> lock(mem_mutex_);
                imm_memtable_.reset();
            }
        }

        if (options_.auto_compaction && levels_->needs_compaction(0)) {
            levels_->perform_l0_compaction();
        }
    }

    void compact() {
        levels_->perform_l0_compaction();
    }

    uint64_t get_current_seq_num() const {
        return seq_num_.load();
    }

    double get_write_amplification() const {
        uint64_t user_b = user_bytes_written_.load();
        if (user_b == 0) return 1.0;
        uint64_t wal_b = wal_ ? wal_->get_written_bytes() : 0;
        uint64_t comp_b = levels_->get_total_compaction_written_bytes();
        uint64_t total_disk = total_disk_bytes_written_.load() + wal_b + comp_b;
        return static_cast<double>(total_disk) / user_b;
    }

    void close() {
        std::lock_guard<std::mutex> lock(write_mutex_);
        if (wal_) {
            wal_->close();
        }
    }

private:
    void init_and_recover() {
        // 1. Discover and load existing on-disk SSTables
        for (const auto& entry : std::filesystem::directory_iterator(options_.db_path)) {
            if (entry.is_regular_file() && entry.path().extension() == ".sst") {
                std::string filename = entry.path().filename().string();
                auto reader = SSTableReader::open(entry.path().string(), block_cache_);
                if (reader) {
                    if (filename.rfind("L0_", 0) == 0) {
                        levels_->add_l0_sstable(reader);
                    }
                }
            }
        }

        // 2. Discover and replay all WAL logs in sequence
        std::vector<std::string> wal_files;
        for (const auto& entry : std::filesystem::directory_iterator(options_.db_path)) {
            if (entry.is_regular_file() && entry.path().extension() == ".log") {
                wal_files.push_back(entry.path().string());
            }
        }
        std::sort(wal_files.begin(), wal_files.end());

        for (const auto& wal_path : wal_files) {
            auto recovered_entries = WriteAheadLog::recover(wal_path);
            for (const auto& e : recovered_entries) {
                memtable_->insert(e.key, e.value, e.seq_num, e.type);
                if (e.seq_num > seq_num_.load()) {
                    seq_num_.store(e.seq_num);
                }
            }
        }

        std::string active_wal_path = options_.db_path + "/wal_" + std::to_string(++next_sstable_id_) + ".log";
        wal_ = std::make_unique<WriteAheadLog>(active_wal_path);
    }

    bool write_entry(const std::string& key, const std::string& value, ValueType type) {
        std::lock_guard<std::mutex> lock(write_mutex_);

        uint64_t seq = ++seq_num_;
        Entry entry{key, value, seq, type};

        // 1. Append to Write-Ahead Log (Durability)
        if (!wal_->append(entry)) {
            return false;
        }

        // 2. Insert into In-Memory Memtable
        memtable_->insert(key, value, seq, type);
        user_bytes_written_ += (key.size() + value.size());

        // 3. Size-triggered flush check
        if (memtable_->byte_size() >= options_.memtable_size_limit) {
            flush();
        }

        return true;
    }

    void flush_memtable_to_l0(std::shared_ptr<SkipList> mem) {
        auto entries = mem->get_all_entries();
        if (entries.empty()) return;

        uint64_t file_id = next_sstable_id_++;
        std::string sst_path = options_.db_path + "/L0_" + std::to_string(file_id) + ".sst";

        SSTableBuilder builder(sst_path, entries.size());
        for (const auto& e : entries) {
            builder.add(e);
        }
        builder.finish();

        total_disk_bytes_written_ += builder.total_written_bytes();

        auto reader = SSTableReader::open(sst_path, block_cache_);
        if (reader) {
            levels_->add_l0_sstable(reader);
        }
    }

    LSMOptions options_;
    std::atomic<uint64_t> seq_num_;
    std::atomic<uint64_t> next_sstable_id_;
    std::atomic<uint64_t> user_bytes_written_;
    std::atomic<uint64_t> total_disk_bytes_written_;

    std::shared_ptr<SkipList> memtable_;
    std::shared_ptr<SkipList> imm_memtable_;
    std::unique_ptr<WriteAheadLog> wal_;
    std::shared_ptr<LRUCache<std::string, std::vector<Entry>>> block_cache_;
    std::unique_ptr<LevelController> levels_;

    std::mutex write_mutex_;
    std::mutex mem_mutex_;
};

} // namespace lsm

#endif // LSM_STORAGE_LSM_TREE_HPP
