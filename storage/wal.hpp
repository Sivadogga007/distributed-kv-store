#ifndef LSM_STORAGE_WAL_HPP
#define LSM_STORAGE_WAL_HPP

#include <string>
#include <vector>
#include <fstream>
#include <mutex>
#include <cstdint>
#include <cstring>
#include "types.hpp"

namespace lsm {

class CRC32 {
public:
    static uint32_t calculate(const void* data, size_t length) {
        const uint8_t* p = static_cast<const uint8_t*>(data);
        uint32_t crc = 0xFFFFFFFF;
        for (size_t i = 0; i < length; ++i) {
            crc ^= p[i];
            for (int j = 0; j < 8; ++j) {
                crc = (crc >> 1) ^ (0xEDB88320 & (-(crc & 1)));
            }
        }
        return ~crc;
    }
};

class WriteAheadLog {
public:
    explicit WriteAheadLog(std::string path)
        : path_(std::move(path)), written_bytes_(0) {
        file_.open(path_, std::ios::out | std::ios::binary | std::ios::app);
        if (file_.is_open()) {
            file_.seekp(0, std::ios::end);
            written_bytes_ = static_cast<uint64_t>(file_.tellp());
        }
    }

    ~WriteAheadLog() {
        close();
    }

    bool append(const Entry& entry) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!file_.is_open()) return false;

        uint32_t key_len = static_cast<uint32_t>(entry.key.size());
        uint32_t val_len = static_cast<uint32_t>(entry.value.size());
        uint64_t seq = entry.seq_num;
        uint8_t type = static_cast<uint8_t>(entry.type);

        // Frame: [CRC32: 4B][KeyLen: 4B][ValLen: 4B][Seq: 8B][Type: 1B][Key Data][Val Data]
        size_t payload_size = 4 + 4 + 8 + 1 + key_len + val_len;
        std::vector<uint8_t> payload(payload_size);
        size_t offset = 0;

        std::memcpy(payload.data() + offset, &key_len, 4); offset += 4;
        std::memcpy(payload.data() + offset, &val_len, 4); offset += 4;
        std::memcpy(payload.data() + offset, &seq, 8); offset += 8;
        std::memcpy(payload.data() + offset, &type, 1); offset += 1;
        std::memcpy(payload.data() + offset, entry.key.data(), key_len); offset += key_len;
        std::memcpy(payload.data() + offset, entry.value.data(), val_len); offset += val_len;

        uint32_t crc = CRC32::calculate(payload.data(), payload.size());

        file_.write(reinterpret_cast<const char*>(&crc), 4);
        file_.write(reinterpret_cast<const char*>(payload.data()), payload.size());
        file_.flush();

        written_bytes_ += (4 + payload_size);
        return file_.good();
    }

    static std::vector<Entry> recover(const std::string& path) {
        std::vector<Entry> recovered;
        std::ifstream in(path, std::ios::in | std::ios::binary);
        if (!in.is_open()) return recovered;

        while (in.peek() != EOF) {
            uint32_t stored_crc = 0;
            if (!in.read(reinterpret_cast<char*>(&stored_crc), 4)) break;

            uint32_t key_len = 0;
            uint32_t val_len = 0;
            uint64_t seq = 0;
            uint8_t type_byte = 0;

            if (!in.read(reinterpret_cast<char*>(&key_len), 4)) break;
            if (!in.read(reinterpret_cast<char*>(&val_len), 4)) break;
            if (!in.read(reinterpret_cast<char*>(&seq), 8)) break;
            if (!in.read(reinterpret_cast<char*>(&type_byte), 1)) break;

            std::string key(key_len, '\0');
            std::string val(val_len, '\0');

            if (!in.read(&key[0], key_len)) break;
            if (!in.read(&val[0], val_len)) break;

            // Recompute CRC verification
            size_t payload_size = 4 + 4 + 8 + 1 + key_len + val_len;
            std::vector<uint8_t> payload(payload_size);
            size_t offset = 0;
            std::memcpy(payload.data() + offset, &key_len, 4); offset += 4;
            std::memcpy(payload.data() + offset, &val_len, 4); offset += 4;
            std::memcpy(payload.data() + offset, &seq, 8); offset += 8;
            std::memcpy(payload.data() + offset, &type_byte, 1); offset += 1;
            std::memcpy(payload.data() + offset, key.data(), key_len); offset += key_len;
            std::memcpy(payload.data() + offset, val.data(), val_len); offset += val_len;

            uint32_t computed_crc = CRC32::calculate(payload.data(), payload.size());
            if (computed_crc != stored_crc) {
                // CRC Mismatch: Corruption / mid-write crash boundary detected, stop replay
                break;
            }

            recovered.push_back(Entry{key, val, seq, static_cast<ValueType>(type_byte)});
        }

        return recovered;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (file_.is_open()) {
            file_.flush();
            file_.close();
        }
    }

    uint64_t get_written_bytes() const { return written_bytes_; }
    const std::string& get_path() const { return path_; }

private:
    std::string path_;
    std::ofstream file_;
    uint64_t written_bytes_;
    std::mutex mutex_;
};

} // namespace lsm

#endif // LSM_STORAGE_WAL_HPP
