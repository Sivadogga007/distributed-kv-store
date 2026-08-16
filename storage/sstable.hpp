#ifndef LSM_STORAGE_SSTABLE_HPP
#define LSM_STORAGE_SSTABLE_HPP

#include <string>
#include <vector>
#include <fstream>
#include <memory>
#include <cstring>
#include <algorithm>
#include <iostream>

#include "types.hpp"
#include "bloom_filter.hpp"
#include "lru_cache.hpp"

namespace lsm {

struct BlockIndexEntry {
    std::string first_key;
    uint64_t offset;
    uint32_t size;
};

struct SSTableFooter {
    static constexpr uint64_t MAGIC = 0x4C534D535354ULL; // "LSM_SST"
    uint64_t index_offset{0};
    uint32_t index_size{0};
    uint64_t bloom_offset{0};
    uint32_t bloom_size{0};
    uint32_t num_hashes{0};
    uint64_t num_entries{0};
    uint64_t magic{MAGIC};
};

class SSTableBuilder {
public:
    static constexpr size_t TARGET_BLOCK_SIZE = 4096; // 4KB blocks

    SSTableBuilder(std::string file_path, size_t expected_entries = 1000)
        : path_(std::move(file_path)),
          bloom_(expected_entries, 0.01),
          current_offset_(0),
          num_entries_(0) {
        out_.open(path_, std::ios::out | std::ios::binary | std::ios::trunc);
    }

    void add(const Entry& entry) {
        if (current_block_entries_.empty()) {
            current_block_first_key_ = entry.key;
        }

        bloom_.add(entry.key);
        current_block_entries_.push_back(entry);
        num_entries_++;

        size_t estimated_block_size = 0;
        for (const auto& e : current_block_entries_) {
            estimated_block_size += e.approximate_size() + 16;
        }

        if (estimated_block_size >= TARGET_BLOCK_SIZE) {
            flush_block();
        }
    }

    bool finish() {
        if (!current_block_entries_.empty()) {
            flush_block();
        }

        // 1. Write Index Block
        uint64_t index_offset = current_offset_;
        std::vector<uint8_t> index_buf;
        uint32_t num_blocks = static_cast<uint32_t>(index_.size());
        
        index_buf.resize(4);
        std::memcpy(index_buf.data(), &num_blocks, 4);

        for (const auto& idx : index_) {
            uint32_t klen = static_cast<uint32_t>(idx.first_key.size());
            size_t cur = index_buf.size();
            index_buf.resize(cur + 4 + klen + 8 + 4);
            
            std::memcpy(index_buf.data() + cur, &klen, 4); cur += 4;
            std::memcpy(index_buf.data() + cur, idx.first_key.data(), klen); cur += klen;
            std::memcpy(index_buf.data() + cur, &idx.offset, 8); cur += 8;
            std::memcpy(index_buf.data() + cur, &idx.size, 4);
        }

        out_.write(reinterpret_cast<const char*>(index_buf.data()), index_buf.size());
        uint32_t index_size = static_cast<uint32_t>(index_buf.size());
        current_offset_ += index_size;

        // 2. Write Bloom Filter Block
        uint64_t bloom_offset = current_offset_;
        const auto& bloom_bytes = bloom_.get_bytes();
        out_.write(reinterpret_cast<const char*>(bloom_bytes.data()), bloom_bytes.size());
        uint32_t bloom_size = static_cast<uint32_t>(bloom_bytes.size());
        current_offset_ += bloom_size;

        // 3. Write Footer
        SSTableFooter footer;
        footer.index_offset = index_offset;
        footer.index_size = index_size;
        footer.bloom_offset = bloom_offset;
        footer.bloom_size = bloom_size;
        footer.num_hashes = static_cast<uint32_t>(bloom_.get_num_hashes());
        footer.num_entries = num_entries_;
        footer.magic = SSTableFooter::MAGIC;

        out_.write(reinterpret_cast<const char*>(&footer), sizeof(footer));
        current_offset_ += sizeof(footer);

        out_.flush();
        out_.close();
        return out_.good();
    }

    uint64_t total_written_bytes() const { return current_offset_; }
    const std::string& path() const { return path_; }

private:
    void flush_block() {
        if (current_block_entries_.empty()) return;

        std::vector<uint8_t> block_buf;
        uint32_t entry_count = static_cast<uint32_t>(current_block_entries_.size());
        block_buf.resize(4);
        std::memcpy(block_buf.data(), &entry_count, 4);

        for (const auto& e : current_block_entries_) {
            uint32_t klen = static_cast<uint32_t>(e.key.size());
            uint32_t vlen = static_cast<uint32_t>(e.value.size());
            uint64_t seq = e.seq_num;
            uint8_t type = static_cast<uint8_t>(e.type);

            size_t cur = block_buf.size();
            block_buf.resize(cur + 4 + 4 + 8 + 1 + klen + vlen);

            std::memcpy(block_buf.data() + cur, &klen, 4); cur += 4;
            std::memcpy(block_buf.data() + cur, &vlen, 4); cur += 4;
            std::memcpy(block_buf.data() + cur, &seq, 8); cur += 8;
            std::memcpy(block_buf.data() + cur, &type, 1); cur += 1;
            std::memcpy(block_buf.data() + cur, e.key.data(), klen); cur += klen;
            std::memcpy(block_buf.data() + cur, e.value.data(), vlen);
        }

        uint64_t offset = current_offset_;
        uint32_t size = static_cast<uint32_t>(block_buf.size());

        out_.write(reinterpret_cast<const char*>(block_buf.data()), size);
        current_offset_ += size;

        index_.push_back(BlockIndexEntry{current_block_first_key_, offset, size});
        current_block_entries_.clear();
        current_block_first_key_.clear();
    }

    std::string path_;
    std::ofstream out_;
    BloomFilter bloom_;
    uint64_t current_offset_;
    uint64_t num_entries_;
    std::vector<Entry> current_block_entries_;
    std::string current_block_first_key_;
    std::vector<BlockIndexEntry> index_;
};

class SSTableReader {
public:
    static std::shared_ptr<SSTableReader> open(std::string file_path, std::shared_ptr<LRUCache<std::string, std::vector<Entry>>> block_cache = nullptr) {
        auto reader = std::shared_ptr<SSTableReader>(new SSTableReader(std::move(file_path), std::move(block_cache)));
        if (!reader->init()) return nullptr;
        return reader;
    }

    LookupResult get(const std::string& key, uint64_t max_seq_num = UINT64_MAX) {
        LookupResult res;
        res.found = false;

        // 1. Fast Bloom Filter Check
        if (bloom_ && !bloom_->may_contain(key)) {
            bloom_filter_rejections_++;
            return res; // Definite negative
        }

        // 2. Binary search sparse index to locate target block
        if (index_.empty()) return res;

        int left = 0;
        int right = static_cast<int>(index_.size()) - 1;
        int target_block = -1;

        while (left <= right) {
            int mid = left + (right - left) / 2;
            if (index_[mid].first_key <= key) {
                target_block = mid;
                left = mid + 1;
            } else {
                right = mid - 1;
            }
        }

        if (target_block < 0) return res;

        // 3. Fetch block (via cache or disk)
        std::vector<Entry> entries = read_block(index_[target_block]);

        for (const auto& e : entries) {
            if (e.key == key && e.seq_num <= max_seq_num) {
                if (!res.found || e.seq_num > res.seq_num) {
                    res.found = true;
                    res.value = e.value;
                    res.seq_num = e.seq_num;
                    res.is_tombstone = e.is_tombstone();
                }
            }
        }

        return res;
    }

    std::vector<Entry> scan_all() {
        std::vector<Entry> all_entries;
        for (const auto& idx : index_) {
            auto entries = read_block(idx);
            all_entries.insert(all_entries.end(), entries.begin(), entries.end());
        }
        return all_entries;
    }

    uint64_t get_num_entries() const { return footer_.num_entries; }
    uint64_t get_file_size() const { return file_size_; }
    const std::string& path() const { return path_; }
    uint64_t get_bloom_rejections() const { return bloom_filter_rejections_; }

private:
    SSTableReader(std::string path, std::shared_ptr<LRUCache<std::string, std::vector<Entry>>> cache)
        : path_(std::move(path)), block_cache_(std::move(cache)), file_size_(0), bloom_filter_rejections_(0) {}

    bool init() {
        std::ifstream in(path_, std::ios::in | std::ios::binary | std::ios::ate);
        if (!in.is_open()) return false;

        file_size_ = static_cast<uint64_t>(in.tellg());
        if (file_size_ < sizeof(SSTableFooter)) return false;

        // Read footer
        in.seekg(file_size_ - sizeof(SSTableFooter), std::ios::beg);
        in.read(reinterpret_cast<char*>(&footer_), sizeof(SSTableFooter));
        if (footer_.magic != SSTableFooter::MAGIC) return false;

        // Read Index Block
        in.seekg(footer_.index_offset, std::ios::beg);
        uint32_t num_blocks = 0;
        in.read(reinterpret_cast<char*>(&num_blocks), 4);

        for (uint32_t i = 0; i < num_blocks; ++i) {
            uint32_t klen = 0;
            in.read(reinterpret_cast<char*>(&klen), 4);
            std::string first_k(klen, '\0');
            in.read(&first_k[0], klen);
            uint64_t offset = 0;
            uint32_t size = 0;
            in.read(reinterpret_cast<char*>(&offset), 8);
            in.read(reinterpret_cast<char*>(&size), 4);
            index_.push_back(BlockIndexEntry{first_k, offset, size});
        }

        // Read Bloom Filter
        in.seekg(footer_.bloom_offset, std::ios::beg);
        std::vector<uint8_t> bloom_bytes(footer_.bloom_size);
        in.read(reinterpret_cast<char*>(bloom_bytes.data()), footer_.bloom_size);
        bloom_ = std::make_unique<BloomFilter>(std::move(bloom_bytes), footer_.num_hashes);

        return true;
    }

    std::vector<Entry> read_block(const BlockIndexEntry& idx) {
        std::string cache_key = path_ + "@" + std::to_string(idx.offset);
        if (block_cache_) {
            auto cached = block_cache_->get(cache_key);
            if (cached) return *cached;
        }

        std::ifstream in(path_, std::ios::in | std::ios::binary);
        in.seekg(idx.offset, std::ios::beg);

        uint32_t entry_count = 0;
        in.read(reinterpret_cast<char*>(&entry_count), 4);

        std::vector<Entry> entries;
        entries.reserve(entry_count);

        for (uint32_t i = 0; i < entry_count; ++i) {
            uint32_t klen = 0;
            uint32_t vlen = 0;
            uint64_t seq = 0;
            uint8_t type = 0;

            in.read(reinterpret_cast<char*>(&klen), 4);
            in.read(reinterpret_cast<char*>(&vlen), 4);
            in.read(reinterpret_cast<char*>(&seq), 8);
            in.read(reinterpret_cast<char*>(&type), 1);

            std::string key(klen, '\0');
            std::string val(vlen, '\0');
            in.read(&key[0], klen);
            in.read(&val[0], vlen);

            entries.push_back(Entry{key, val, seq, static_cast<ValueType>(type)});
        }

        if (block_cache_) {
            size_t entry_bytes = idx.size;
            block_cache_->put(cache_key, entries, entry_bytes);
        }

        return entries;
    }

    std::string path_;
    std::shared_ptr<LRUCache<std::string, std::vector<Entry>>> block_cache_;
    uint64_t file_size_;
    SSTableFooter footer_;
    std::vector<BlockIndexEntry> index_;
    std::unique_ptr<BloomFilter> bloom_;
    uint64_t bloom_filter_rejections_;
};

} // namespace lsm

#endif // LSM_STORAGE_SSTABLE_HPP
