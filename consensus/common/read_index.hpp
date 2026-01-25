#ifndef DISTRIBUTED_KV_READ_INDEX_HPP
#define DISTRIBUTED_KV_READ_INDEX_HPP

#include <cstdint>
#include <vector>
#include <string>
#include <functional>
#include <unordered_map>
#include <iostream>

namespace consensus {

struct ReadIndexRequest {
    uint64_t request_id;
    std::string key;
    std::function<void(const std::string& val)> callback;
};

class ReadIndexEngine {
public:
    ReadIndexEngine(int cluster_size = 3)
        : cluster_size_(cluster_size), quorum_size_((cluster_size / 2) + 1) {}

    // Leader initiates Read-Index: records current commit_index and broadcasts heartbeat
    uint64_t start_read(uint64_t current_commit_index, const std::string& key,
                        std::function<void(const std::string&)> cb) {
        uint64_t req_id = next_req_id_++;
        pending_reads_[req_id] = {req_id, key, cb};
        read_index_map_[req_id] = current_commit_index;
        acks_[req_id] = 1; // Leader votes for itself
        return req_id;
    }

    // Process heartbeat ACK from follower
    bool on_heartbeat_ack(uint64_t req_id, int /*follower_id*/, uint64_t applied_index, const std::string& current_val) {
        auto it = acks_.find(req_id);
        if (it == acks_.end()) return false;

        it->second++;
        if (it->second >= quorum_size_) {
            // Majority confirmed leader is valid!
            uint64_t target_commit = read_index_map_[req_id];
            if (applied_index >= target_commit) {
                // State machine has caught up -> fulfill linearizable read immediately without disk write!
                if (pending_reads_.count(req_id)) {
                    pending_reads_[req_id].callback(current_val);
                    pending_reads_.erase(req_id);
                    acks_.erase(it);
                    read_index_map_.erase(req_id);
                    return true;
                }
            }
        }
        return false;
    }

    size_t pending_count() const { return pending_reads_.size(); }

private:
    int cluster_size_;
    int quorum_size_;
    uint64_t next_req_id_{1};
    std::unordered_map<uint64_t, ReadIndexRequest> pending_reads_;
    std::unordered_map<uint64_t, uint64_t> read_index_map_;
    std::unordered_map<uint64_t, int> acks_;
};

} // namespace consensus

#endif // DISTRIBUTED_KV_READ_INDEX_HPP
