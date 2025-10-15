// Integration layer: a replicated key-value store.
//
// This is the seam that makes the three subsystems one system. Writes are not
// applied directly to storage; they are proposed to Raft, and only the entries
// Raft *commits* are applied to the LSM tree via the apply callback. Reads go
// straight to local storage.
//
// That ordering is the whole point: every replica applies the same commands in
// the same order, so the LSM tree on each node converges to the same state.
//
//   client ──▶ KvStore::put ──▶ RaftNode::submit_command   (replicate)
//                                       │
//                                  (majority ack)
//                                       ▼
//                              apply_callback ──▶ LSMTree::put
//
#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>

#include "../consensus/coordinator/raft_node.hpp"
#include "../storage/lsm_tree.hpp"

namespace kvstore {

// Command types replicated through the log.
inline constexpr const char* kCmdPut = "kv_put";
inline constexpr const char* kCmdDelete = "kv_del";

// Wire encoding for a command. Length-prefixed so keys and values may contain
// any byte, including the separator.
inline std::string encode(const std::string& key, const std::string& value) {
    std::ostringstream os;
    os << key.size() << ':' << key << value.size() << ':' << value;
    return os.str();
}

inline bool decode(const std::string& payload, std::string& key, std::string& value) {
    size_t pos = payload.find(':');
    if (pos == std::string::npos) return false;
    size_t klen = 0;
    try {
        klen = static_cast<size_t>(std::stoul(payload.substr(0, pos)));
    } catch (...) {
        return false;
    }
    if (pos + 1 + klen > payload.size()) return false;
    key = payload.substr(pos + 1, klen);

    size_t rest = pos + 1 + klen;
    size_t pos2 = payload.find(':', rest);
    if (pos2 == std::string::npos) return false;
    size_t vlen = 0;
    try {
        vlen = static_cast<size_t>(std::stoul(payload.substr(rest, pos2 - rest)));
    } catch (...) {
        return false;
    }
    if (pos2 + 1 + vlen > payload.size()) return false;
    value = payload.substr(pos2 + 1, vlen);
    return true;
}

struct KvStoreOptions {
    std::string node_id{"node-0"};
    std::vector<std::string> peer_ids{};
    std::string data_dir{"./kv_data"};
    std::string raft_wal_path{};  // empty = in-memory Raft log
};

class KvStore {
public:
    KvStore(KvStoreOptions options,
            std::shared_ptr<scheduler::IRaftTransport> transport)
        : options_(std::move(options)), applied_count_(0) {
        lsm::LSMOptions lopts;
        lopts.db_path = options_.data_dir;
        lsm_ = std::make_unique<lsm::LSMTree>(lopts);

        raft_ = std::make_unique<scheduler::RaftNode>(
            options_.node_id, options_.peer_ids, std::move(transport),
            options_.raft_wal_path);

        // The seam. Raft hands us committed commands; we apply them to storage.
        raft_->set_state_machine_apply_callback(
            [this](const std::string& cmd_type, const std::string& data) {
                this->apply(cmd_type, data);
            });
    }

    void start() { raft_->start(); }
    void stop() {
        raft_->stop();
        lsm_->flush();
    }

    // Writes go through consensus. Returns false if this node is not leader or
    // replication did not reach a majority.
    bool put(const std::string& key, const std::string& value) {
        return raft_->submit_command(kCmdPut, encode(key, value), nullptr);
    }

    bool erase(const std::string& key) {
        return raft_->submit_command(kCmdDelete, encode(key, ""), nullptr);
    }

    // Reads are served locally from the LSM tree. This is a read of *applied*
    // state, so it is not linearizable without a read-index round trip — a
    // deliberate and documented trade-off, not an oversight.
    std::optional<std::string> get(const std::string& key) { return lsm_->get(key); }

    uint64_t applied_count() const { return applied_count_.load(); }
    lsm::LSMTree& storage() { return *lsm_; }
    scheduler::RaftNode& raft() { return *raft_; }

private:
    void apply(const std::string& cmd_type, const std::string& data) {
        std::string key, value;
        if (!decode(data, key, value)) return;
        if (cmd_type == kCmdPut) {
            lsm_->put(key, value);
        } else if (cmd_type == kCmdDelete) {
            lsm_->remove(key);
        } else {
            return;  // unknown command types are ignored, not applied blindly
        }
        applied_count_.fetch_add(1);
    }

    KvStoreOptions options_;
    std::unique_ptr<lsm::LSMTree> lsm_;
    std::unique_ptr<scheduler::RaftNode> raft_;
    std::atomic<uint64_t> applied_count_;
};

}  // namespace kvstore
