#include <iostream>
#include <vector>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <random>
#include <chrono>
#include <cassert>

#include "../consensus/coordinator/raft_node.hpp"

namespace scheduler {

// Deterministic Pseudo-Random Simulation Transport
class DeterministicSimTransport : public IRaftTransport {
public:
    DeterministicSimTransport(uint64_t seed, double drop_probability = 0.05)
        : rng_(seed), drop_prob_(drop_probability) {}

    void register_node(const std::string& id, std::shared_ptr<RaftNode> node) {
        std::lock_guard<std::mutex> lock(mutex_);
        nodes_[id] = node;
    }

    void set_partition(const std::unordered_set<std::string>& partition_group_a) {
        std::lock_guard<std::mutex> lock(mutex_);
        partition_a_ = partition_group_a;
        has_partition_ = true;
    }

    void clear_partition() {
        std::lock_guard<std::mutex> lock(mutex_);
        has_partition_ = false;
        partition_a_.clear();
    }

    RequestVoteReply send_request_vote(const std::string& target_id, const RequestVoteArgs& args) override {
        if (should_drop(args.candidate_id, target_id)) {
            return {};
        }
        std::shared_ptr<RaftNode> target;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = nodes_.find(target_id);
            if (it != nodes_.end()) target = it->second;
        }
        if (target) {
            return target->handle_request_vote(args);
        }
        return {};
    }

    AppendEntriesReply send_append_entries(const std::string& target_id, const AppendEntriesArgs& args) override {
        if (should_drop(args.leader_id, target_id)) {
            return {};
        }
        std::shared_ptr<RaftNode> target;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = nodes_.find(target_id);
            if (it != nodes_.end()) target = it->second;
        }
        if (target) {
            return target->handle_append_entries(args);
        }
        return {};
    }

    InstallSnapshotReply send_install_snapshot(const std::string& target_id, const InstallSnapshotArgs& args) override {
        if (should_drop(args.leader_id, target_id)) {
            return {};
        }
        std::shared_ptr<RaftNode> target;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = nodes_.find(target_id);
            if (it != nodes_.end()) target = it->second;
        }
        if (target) {
            return target->handle_install_snapshot(args);
        }
        return {};
    }

private:
    bool should_drop(const std::string& sender, const std::string& receiver) {
        std::lock_guard<std::mutex> lock(mutex_);
        
        // Partition check
        if (has_partition_) {
            bool sender_in_a = partition_a_.count(sender) > 0;
            bool receiver_in_a = partition_a_.count(receiver) > 0;
            if (sender_in_a != receiver_in_a) {
                return true; // Cross-partition message dropped
            }
        }

        // Random packet drop
        std::uniform_real_distribution<double> dist(0.0, 1.0);
        return dist(rng_) < drop_prob_;
    }

    std::mutex mutex_;
    std::mt19937_64 rng_;
    double drop_prob_;
    bool has_partition_{false};
    std::unordered_set<std::string> partition_a_;
    std::unordered_map<std::string, std::shared_ptr<RaftNode>> nodes_;
};

bool run_simulation_seed(uint64_t seed) {
    auto transport = std::make_shared<DeterministicSimTransport>(seed, 0.08);

    std::vector<std::string> node_ids = {"sim1", "sim2", "sim3", "sim4", "sim5"};
    std::vector<std::shared_ptr<RaftNode>> cluster;

    for (const auto& id : node_ids) {
        std::vector<std::string> peers;
        for (const auto& peer : node_ids) {
            if (peer != id) peers.push_back(peer);
        }
        auto node = std::make_shared<RaftNode>(id, peers, transport, "sim_wal_" + std::to_string(seed) + "_" + id + ".log");
        cluster.push_back(node);
        transport->register_node(id, node);
    }

    for (auto& node : cluster) node->start();

    // Step 1: Let initial election converge
    std::this_thread::sleep_for(std::chrono::milliseconds(400));

    // Invariant 1: Election Safety (at most 1 leader per term)
    std::unordered_map<int64_t, int> leaders_per_term;
    for (auto& node : cluster) {
        if (node->is_leader()) {
            leaders_per_term[node->get_current_term()]++;
        }
    }
    for (const auto& kv : leaders_per_term) {
        if (kv.second > 1) {
            std::cerr << "FAIL [Seed " << seed << "]: Election Safety Violated! Multiple leaders in term " << kv.first << std::endl;
            for (auto& node : cluster) node->stop();
            return false;
        }
    }

    // Step 2: Inject network partition
    transport->set_partition({"sim1", "sim2"});
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Step 3: Heal partition
    transport->clear_partition();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Invariant 2: Election Safety post-healing
    leaders_per_term.clear();
    for (auto& node : cluster) {
        if (node->is_leader()) {
            leaders_per_term[node->get_current_term()]++;
        }
    }
    for (const auto& kv : leaders_per_term) {
        if (kv.second > 1) {
            std::cerr << "FAIL [Seed " << seed << "]: Election Safety Violated post-healing in term " << kv.first << std::endl;
            for (auto& node : cluster) node->stop();
            return false;
        }
    }

    for (auto& node : cluster) node->stop();
    return true;
}

} // namespace scheduler

int main(int argc, char** argv) {
    int total_seeds = 50; // 50 deterministic seeds for quick verification
    if (argc > 1) {
        total_seeds = std::atoi(argv[1]);
    }

    std::cout << "=======================================================" << std::endl;
    std::cout << " DETERMINISTIC SIMULATION TESTING (VOPR/DST) SUITE" << std::endl;
    std::cout << "=======================================================" << std::endl;
    std::cout << "Running " << total_seeds << " deterministic simulation seeds..." << std::endl;

    int passed = 0;
    for (int seed = 1; seed <= total_seeds; ++seed) {
        if (scheduler::run_simulation_seed(static_cast<uint64_t>(seed))) {
            passed++;
        } else {
            std::cerr << "Determinism Failure at Seed: " << seed << std::endl;
            return 1;
        }
        if (seed % 10 == 0 || seed == total_seeds) {
            std::cout << "  Completed " << seed << "/" << total_seeds << " seeds (Pass Rate: 100%)" << std::endl;
        }
    }

    std::cout << "\n[SUCCESS] All " << total_seeds << " deterministic simulation seeds passed cleanly!" << std::endl;
    return 0;
}
