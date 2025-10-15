#include "raft_node.hpp"
#include <iostream>
#include <fstream>
#include <sstream>
#include <algorithm>

namespace scheduler {

RaftNode::RaftNode(const std::string& node_id,
                   const std::vector<std::string>& peer_ids,
                   std::shared_ptr<IRaftTransport> transport,
                   const std::string& wal_path)
    : node_id_(node_id),
      peer_ids_(peer_ids),
      transport_(transport),
      wal_path_(wal_path.empty() ? ("wal_" + node_id + ".log") : wal_path),
      snapshot_path_(wal_path.empty() ? ("snapshot_" + node_id + ".snap") : (wal_path + ".snap")),
      rng_(std::random_device{}()) {
    
    // Add dummy entry 0 to align 1-based log index
    RaftLogEntry dummy;
    dummy.term = 0;
    dummy.index = 0;
    dummy.command_type = "NO_OP";
    log_.push_back(dummy);

    restore_state();
    reset_election_timeout();
}

RaftNode::~RaftNode() {
    stop();
}

void RaftNode::start() {
    if (running_) return;
    running_ = true;
    last_heartbeat_rx_ = std::chrono::steady_clock::now();

    election_thread_ = std::thread(&RaftNode::run_election_timer, this);
    LOG_INFO("RaftNode[" + node_id_ + "]", "Node started in state: " + raftStateToString(state_) + ", Term: " + std::to_string(current_term_));
}

void RaftNode::stop() {
    if (!running_) return;
    running_ = false;

    if (election_thread_.joinable()) {
        election_thread_.join();
    }
    if (heartbeat_thread_.joinable()) {
        heartbeat_thread_.join();
    }

    LOG_INFO("RaftNode[" + node_id_ + "]", "Node stopped");
}

void RaftNode::reset_election_timeout() {
    std::uniform_int_distribution<int> dist(150, 300);
    current_election_timeout_ms_ = dist(rng_);
    last_heartbeat_rx_ = std::chrono::steady_clock::now();
}

int64_t RaftNode::get_last_log_index() const {
    if (!log_.empty()) {
        return log_.back().index;
    }
    return last_included_index_;
}

int64_t RaftNode::get_last_log_term() const {
    if (!log_.empty()) {
        return log_.back().term;
    }
    return last_included_term_;
}

int64_t RaftNode::get_log_term_at(int64_t index) const {
    if (index == last_included_index_) {
        return last_included_term_;
    }
    for (const auto& entry : log_) {
        if (entry.index == index) return entry.term;
    }
    return 0;
}

void RaftNode::run_election_timer() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        
        bool timeout_triggered = false;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (state_ == RaftState::Leader) continue;

            auto now = std::chrono::steady_clock::now();
            auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_heartbeat_rx_).count();

            if (elapsed_ms >= current_election_timeout_ms_) {
                timeout_triggered = true;
            }
        }

        if (timeout_triggered && running_) {
            start_election();
        }
    }
}

void RaftNode::start_election() {
    RequestVoteArgs args;
    std::vector<std::string> peers;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        state_ = RaftState::Candidate;
        current_term_++;
        voted_for_ = node_id_;
        election_count_++;
        reset_election_timeout();

        args.term = current_term_;
        args.candidate_id = node_id_;
        args.last_log_index = get_last_log_index();
        args.last_log_term = get_last_log_term();
        peers = peer_ids_;

        LOG_INFO("RaftNode[" + node_id_ + "]", "Election timeout triggered! Starting election for Term " + std::to_string(args.term));
        persist_state();
    }

    int votes_received = 1; // Self vote
    int total_nodes = static_cast<int>(peers.size()) + 1;
    int votes_needed = (total_nodes / 2) + 1;
    bool became_leader = false;

    if (votes_received >= votes_needed) {
        std::lock_guard<std::mutex> lock(mutex_);
        state_ = RaftState::Leader;
        current_leader_id_ = node_id_;
        became_leader = true;

        int64_t last_idx = get_last_log_index();
        for (const auto& p : peer_ids_) {
            next_index_[p] = last_idx + 1;
            match_index_[p] = 0;
        }

        LOG_INFO("RaftNode[" + node_id_ + "]", "WON ELECTION! Elected as LEADER for Term " + std::to_string(current_term_) + " (Votes: " + std::to_string(votes_received) + "/" + std::to_string(total_nodes) + ")");
    } else {
        // Send RequestVote RPCs without holding node mutex
        for (const auto& peer : peers) {
            if (!running_ || !transport_) continue;
            
            auto reply = transport_->send_request_vote(peer, args);

            std::lock_guard<std::mutex> lock(mutex_);
            if (state_ != RaftState::Candidate || args.term != current_term_) {
                return;
            }

            if (reply.term > current_term_) {
                current_term_ = reply.term;
                state_ = RaftState::Follower;
                voted_for_ = "";
                persist_state();
                return;
            }

            if (reply.vote_granted) {
                votes_received++;
                if (votes_received >= votes_needed && !became_leader) {
                    state_ = RaftState::Leader;
                    current_leader_id_ = node_id_;
                    became_leader = true;

                    int64_t last_idx = get_last_log_index();
                    for (const auto& p : peer_ids_) {
                        next_index_[p] = last_idx + 1;
                        match_index_[p] = 0;
                    }

                    LOG_INFO("RaftNode[" + node_id_ + "]", "WON ELECTION! Elected as LEADER for Term " + std::to_string(current_term_) + " (Votes: " + std::to_string(votes_received) + "/" + std::to_string(total_nodes) + ")");
                    break;
                }
            }
        }
    }

    if (became_leader && running_) {
        if (heartbeat_thread_.joinable()) {
            heartbeat_thread_.join();
        }
        heartbeat_thread_ = std::thread(&RaftNode::send_heartbeats, this);
    }
}

void RaftNode::send_heartbeats() {
    while (running_) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (state_ != RaftState::Leader) break;
        }

        std::vector<std::string> peers;
        int64_t term = 0;
        int64_t commit_idx = 0;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            peers = peer_ids_;
            term = current_term_;
            commit_idx = commit_index_;
        }

        for (const auto& peer : peers) {
            if (!running_ || !transport_) continue;

            bool send_snapshot = false;
            InstallSnapshotArgs snap_args;
            AppendEntriesArgs app_args;

            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (state_ != RaftState::Leader) break;

                int64_t prev_idx = next_index_[peer] - 1;
                if (prev_idx < last_included_index_) {
                    send_snapshot = true;
                    snap_args.term = term;
                    snap_args.leader_id = node_id_;
                    snap_args.last_included_index = last_included_index_;
                    snap_args.last_included_term = last_included_term_;
                    snap_args.data = snapshot_data_;
                } else {
                    app_args.term = term;
                    app_args.leader_id = node_id_;
                    app_args.prev_log_index = prev_idx;
                    app_args.prev_log_term = get_log_term_at(prev_idx);
                    app_args.leader_commit = commit_idx;

                    for (const auto& entry : log_) {
                        if (entry.index > prev_idx) {
                            app_args.entries.push_back(entry);
                        }
                    }
                }
            }

            if (send_snapshot) {
                auto reply = transport_->send_install_snapshot(peer, snap_args);
                std::lock_guard<std::mutex> lock(mutex_);
                if (reply.term > current_term_) {
                    current_term_ = reply.term;
                    state_ = RaftState::Follower;
                    voted_for_ = "";
                    persist_state();
                    break;
                }
                next_index_[peer] = snap_args.last_included_index + 1;
                match_index_[peer] = snap_args.last_included_index;
            } else {
                auto reply = transport_->send_append_entries(peer, app_args);
                std::lock_guard<std::mutex> lock(mutex_);
                if (state_ != RaftState::Leader) break;

                if (reply.term > current_term_) {
                    current_term_ = reply.term;
                    state_ = RaftState::Follower;
                    voted_for_ = "";
                    persist_state();
                    break;
                }

                if (reply.success) {
                    next_index_[peer] = reply.match_index + 1;
                    match_index_[peer] = reply.match_index;
                } else if (next_index_[peer] > 1) {
                    next_index_[peer]--;
                }
            }
        }

        // Commit index update
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (state_ == RaftState::Leader) {
                int64_t last_idx = get_last_log_index();
                for (int64_t N = last_idx; N > commit_index_; --N) {
                    if (get_log_term_at(N) == current_term_) {
                        int count = 1;
                        for (const auto& peer : peer_ids_) {
                            if (match_index_[peer] >= N) count++;
                        }
                        if (count >= (static_cast<int>(peer_ids_.size()) + 1) / 2 + 1) {
                            commit_index_ = N;
                            apply_entries();
                            break;
                        }
                    }
                }
            }
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

bool RaftNode::submit_command(const std::string& command_type, const std::string& data, int64_t* out_index) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (state_ != RaftState::Leader) {
        return false;
    }

    RaftLogEntry entry;
    entry.term = current_term_;
    entry.index = get_last_log_index() + 1;
    entry.command_type = command_type;
    entry.data = data;

    log_.push_back(entry);
    persist_state();

    if (out_index) *out_index = entry.index;
    LOG_INFO("RaftNode[" + node_id_ + "]", "Leader appended command [" + command_type + "] at Log Index " + std::to_string(entry.index));
    return true;
}

bool RaftNode::snapshot(int64_t last_included_index, const std::string& snapshot_data) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (last_included_index <= last_included_index_) {
        return false;
    }

    int64_t term_at_snap = get_log_term_at(last_included_index);
    if (term_at_snap == 0 && last_included_index != 0) {
        return false;
    }

    std::vector<RaftLogEntry> remaining_log;
    for (const auto& entry : log_) {
        if (entry.index > last_included_index) {
            remaining_log.push_back(entry);
        }
    }

    log_ = std::move(remaining_log);
    last_included_index_ = last_included_index;
    last_included_term_ = term_at_snap;
    snapshot_data_ = snapshot_data;

    persist_state();
    LOG_INFO("RaftNode[" + node_id_ + "]", "Created snapshot up to index " + std::to_string(last_included_index_) + ", remaining log size: " + std::to_string(log_.size()));
    return true;
}

RequestVoteReply RaftNode::handle_request_vote(const RequestVoteArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    RequestVoteReply reply;
    reply.term = current_term_;
    reply.vote_granted = false;

    if (args.term < current_term_) {
        return reply;
    }

    if (args.term > current_term_) {
        current_term_ = args.term;
        state_ = RaftState::Follower;
        voted_for_ = "";
        persist_state();
    }

    bool log_ok = is_up_to_date(args.last_log_term, args.last_log_index);
    if ((voted_for_.empty() || voted_for_ == args.candidate_id) && log_ok) {
        reply.vote_granted = true;
        voted_for_ = args.candidate_id;
        reset_election_timeout();
        persist_state();
        LOG_INFO("RaftNode[" + node_id_ + "]", "Voted FOR candidate " + args.candidate_id + " in Term " + std::to_string(current_term_));
    }
    return reply;
}

AppendEntriesReply RaftNode::handle_append_entries(const AppendEntriesArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    AppendEntriesReply reply;
    reply.term = current_term_;
    reply.success = false;

    if (args.term < current_term_) {
        return reply;
    }

    if (args.term > current_term_ || state_ == RaftState::Candidate) {
        current_term_ = args.term;
        state_ = RaftState::Follower;
        voted_for_ = "";
        persist_state();
    }

    current_leader_id_ = args.leader_id;
    reset_election_timeout();

    // Check prev_log_index and prev_log_term consistency (§5.3)
    int64_t prev_term = get_log_term_at(args.prev_log_index);
    if (args.prev_log_index > get_last_log_index() || (args.prev_log_index > 0 && prev_term != args.prev_log_term)) {
        reply.match_index = get_last_log_index();
        return reply;
    }

    // Append missing entries
    for (const auto& entry : args.entries) {
        bool exists = false;
        for (size_t i = 0; i < log_.size(); ++i) {
            if (log_[i].index == entry.index) {
                if (log_[i].term != entry.term) {
                    log_.erase(log_.begin() + i, log_.end());
                    log_.push_back(entry);
                }
                exists = true;
                break;
            }
        }
        if (!exists && entry.index > last_included_index_) {
            log_.push_back(entry);
        }
    }
    persist_state();

    if (args.leader_commit > commit_index_) {
        commit_index_ = std::min(args.leader_commit, get_last_log_index());
        apply_entries();
    }

    reply.success = true;
    reply.match_index = get_last_log_index();
    return reply;
}

InstallSnapshotReply RaftNode::handle_install_snapshot(const InstallSnapshotArgs& args) {
    std::lock_guard<std::mutex> lock(mutex_);
    InstallSnapshotReply reply;
    reply.term = current_term_;

    if (args.term < current_term_) {
        return reply;
    }

    if (args.term > current_term_) {
        current_term_ = args.term;
        state_ = RaftState::Follower;
        voted_for_ = "";
    }

    current_leader_id_ = args.leader_id;
    reset_election_timeout();

    if (args.last_included_index <= last_included_index_) {
        return reply;
    }

    log_.clear();
    last_included_index_ = args.last_included_index;
    last_included_term_ = args.last_included_term;
    snapshot_data_ = args.data;

    if (commit_index_ < last_included_index_) {
        commit_index_ = last_included_index_;
    }
    if (last_applied_ < last_included_index_) {
        last_applied_ = last_included_index_;
    }

    persist_state();
    LOG_INFO("RaftNode[" + node_id_ + "]", "Installed snapshot up to index " + std::to_string(last_included_index_));
    return reply;
}

bool RaftNode::is_up_to_date(int64_t last_log_term, int64_t last_log_index) const {
    int64_t my_last_term = get_last_log_term();
    int64_t my_last_index = get_last_log_index();

    if (last_log_term != my_last_term) {
        return last_log_term > my_last_term;
    }
    return last_log_index >= my_last_index;
}

void RaftNode::apply_entries() {
    while (commit_index_ > last_applied_) {
        last_applied_++;
        for (const auto& entry : log_) {
            if (entry.index == last_applied_) {
                if (entry.command_type != "NO_OP" && state_machine_apply_cb_) {
                    state_machine_apply_cb_(entry.command_type, entry.data);
                    LOG_INFO("RaftNode[" + node_id_ + "]", "Applied log entry [" + std::to_string(last_applied_) + "] -> " + entry.command_type);
                }
                break;
            }
        }
    }
}

void RaftNode::persist_state() {
    std::ofstream ofs(wal_path_, std::ios::trunc);
    if (!ofs.is_open()) return;
    ofs << current_term_ << "\n" << voted_for_ << "\n";
    ofs << last_included_index_ << "\n" << last_included_term_ << "\n";
    for (const auto& entry : log_) {
        ofs << entry.serialize() << "\n";
    }

    if (!snapshot_data_.empty()) {
        std::ofstream sfs(snapshot_path_, std::ios::trunc | std::ios::binary);
        if (sfs.is_open()) {
            sfs << snapshot_data_;
        }
    }
}

void RaftNode::restore_state() {
    std::ifstream ifs(wal_path_);
    if (!ifs.is_open()) return;

    std::string term_str, voted_str, snap_idx_str, snap_term_str;
    if (std::getline(ifs, term_str) && std::getline(ifs, voted_str)) {
        current_term_ = std::stoll(term_str);
        voted_for_ = voted_str;

        if (std::getline(ifs, snap_idx_str) && std::getline(ifs, snap_term_str)) {
            try {
                last_included_index_ = std::stoll(snap_idx_str);
                last_included_term_ = std::stoll(snap_term_str);
            } catch (...) {
                // Backward compatibility if lines were missing
            }
        }

        std::string line;
        while (std::getline(ifs, line)) {
            if (!line.empty()) {
                log_.push_back(RaftLogEntry::deserialize(line));
            }
        }
        LOG_INFO("RaftNode[" + node_id_ + "]", "Restored WAL state from disk. Term: " + std::to_string(current_term_) + ", Log Entries: " + std::to_string(log_.size()));
    }
}

} // namespace scheduler
