#ifndef SCHEDULER_RAFT_NODE_HPP
#define SCHEDULER_RAFT_NODE_HPP

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <thread>
#include <atomic>
#include <unordered_map>
#include <functional>
#include <fstream>
#include <random>
#include <chrono>

#include "../common/logger.hpp"

namespace scheduler {

enum class RaftState {
    Follower = 0,
    Candidate = 1,
    Leader = 2
};

inline std::string raftStateToString(RaftState state) {
    switch (state) {
        case RaftState::Follower:  return "Follower";
        case RaftState::Candidate: return "Candidate";
        case RaftState::Leader:    return "Leader";
        default:                   return "Unknown";
    }
}

struct RaftLogEntry {
    int64_t term{0};
    int64_t index{0};
    std::string command_type;
    std::string data;

    std::string serialize() const {
        return std::to_string(term) + "|" + std::to_string(index) + "|" + command_type + "|" + data;
    }

    static RaftLogEntry deserialize(const std::string& line) {
        RaftLogEntry entry;
        std::vector<std::string> parts;
        std::string part;
        std::istringstream ss(line);
        while (std::getline(ss, part, '|')) {
            parts.push_back(part);
        }
        if (parts.size() >= 4) {
            entry.term = std::stoll(parts[0]);
            entry.index = std::stoll(parts[1]);
            entry.command_type = parts[2];
            entry.data = parts[3];
        }
        return entry;
    }
};

struct RequestVoteArgs {
    int64_t term{0};
    std::string candidate_id;
    int64_t last_log_index{0};
    int64_t last_log_term{0};
};

struct RequestVoteReply {
    int64_t term{0};
    bool vote_granted{false};
};

struct AppendEntriesArgs {
    int64_t term{0};
    std::string leader_id;
    int64_t prev_log_index{0};
    int64_t prev_log_term{0};
    std::vector<RaftLogEntry> entries;
    int64_t leader_commit{0};
};

struct AppendEntriesReply {
    int64_t term{0};
    bool success{false};
    int64_t match_index{0};
};

struct InstallSnapshotArgs {
    int64_t term{0};
    std::string leader_id;
    int64_t last_included_index{0};
    int64_t last_included_term{0};
    std::string data;
};

struct InstallSnapshotReply {
    int64_t term{0};
};

// Abstract Transport interface for network injection and testing
class IRaftTransport {
public:
    virtual ~IRaftTransport() = default;
    virtual RequestVoteReply send_request_vote(const std::string& target_id, const RequestVoteArgs& args) = 0;
    virtual AppendEntriesReply send_append_entries(const std::string& target_id, const AppendEntriesArgs& args) = 0;
    virtual InstallSnapshotReply send_install_snapshot(const std::string& target_id, const InstallSnapshotArgs& args) {
        (void)target_id; (void)args;
        return InstallSnapshotReply{0};
    }
};

class RaftNode {
public:
    RaftNode(const std::string& node_id,
             const std::vector<std::string>& peer_ids,
             std::shared_ptr<IRaftTransport> transport,
             const std::string& wal_path = "");
    ~RaftNode();

    void start();
    void stop();

    // Replicate command across Raft cluster
    bool submit_command(const std::string& command_type, const std::string& data, int64_t* out_index = nullptr);

    // Snapshot / Log Compaction
    bool snapshot(int64_t last_included_index, const std::string& snapshot_data);

    // Callbacks
    void set_state_machine_apply_callback(std::function<void(const std::string& cmd_type, const std::string& data)> cb) {
        state_machine_apply_cb_ = cb;
    }

    // RPC Handlers
    RequestVoteReply handle_request_vote(const RequestVoteArgs& args);
    AppendEntriesReply handle_append_entries(const AppendEntriesArgs& args);
    InstallSnapshotReply handle_install_snapshot(const InstallSnapshotArgs& args);

    // Getters
    std::string get_node_id() const { return node_id_; }
    RaftState get_state() const { std::lock_guard<std::mutex> lock(mutex_); return state_; }
    int64_t get_current_term() const { std::lock_guard<std::mutex> lock(mutex_); return current_term_; }
    std::string get_leader_id() const { std::lock_guard<std::mutex> lock(mutex_); return current_leader_id_; }
    bool is_leader() const { std::lock_guard<std::mutex> lock(mutex_); return state_ == RaftState::Leader; }
    int get_election_count() const { std::lock_guard<std::mutex> lock(mutex_); return election_count_; }
    int64_t get_commit_index() const { std::lock_guard<std::mutex> lock(mutex_); return commit_index_; }
    int64_t get_last_included_index() const { std::lock_guard<std::mutex> lock(mutex_); return last_included_index_; }
    size_t get_log_size() const { std::lock_guard<std::mutex> lock(mutex_); return log_.size(); }

private:
    void run_election_timer();
    void start_election();
    void send_heartbeats();

    bool is_up_to_date(int64_t last_log_term, int64_t last_log_index) const;
    void apply_entries();
    void reset_election_timeout();

    void persist_state();
    void restore_state();

    int64_t get_last_log_index() const;
    int64_t get_last_log_term() const;
    int64_t get_log_term_at(int64_t index) const;

    std::string node_id_;
    std::vector<std::string> peer_ids_;
    std::shared_ptr<IRaftTransport> transport_;
    std::string wal_path_;
    std::string snapshot_path_;

    mutable std::mutex mutex_;
    std::atomic<bool> running_{false};
    RaftState state_{RaftState::Follower};

    // Persistent state
    int64_t current_term_{0};
    std::string voted_for_;
    std::vector<RaftLogEntry> log_;

    // Snapshot state
    int64_t last_included_index_{0};
    int64_t last_included_term_{0};
    std::string snapshot_data_;

    // Volatile state
    int64_t commit_index_{0};
    int64_t last_applied_{0};
    std::string current_leader_id_;
    int election_count_{0};

    // Leader-only volatile state
    std::unordered_map<std::string, int64_t> next_index_;
    std::unordered_map<std::string, int64_t> match_index_;

    // Timers & Threads
    std::thread election_thread_;
    std::thread heartbeat_thread_;
    std::chrono::steady_clock::time_point last_heartbeat_rx_;
    int current_election_timeout_ms_{200};

    std::function<void(const std::string&, const std::string&)> state_machine_apply_cb_;
    std::mt19937 rng_;
};

} // namespace scheduler

#endif // SCHEDULER_RAFT_NODE_HPP
