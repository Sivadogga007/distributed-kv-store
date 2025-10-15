#include <iostream>
#include <cassert>
#include <vector>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <thread>
#include <chrono>

#include "../consensus/coordinator/raft_node.hpp"

namespace scheduler {

// In-Memory Transport with Partition and Packet Drop Simulation
class SimulatedRaftNetwork : public IRaftTransport {
public:
    void register_node(const std::string& id, std::shared_ptr<RaftNode> node) {
        std::lock_guard<std::mutex> lock(mutex_);
        nodes_[id] = node;
    }

    void isolate_node(const std::string& id) {
        std::lock_guard<std::mutex> lock(mutex_);
        isolated_nodes_.insert(id);
    }

    void heal_network() {
        std::lock_guard<std::mutex> lock(mutex_);
        isolated_nodes_.clear();
    }

    RequestVoteReply send_request_vote(const std::string& target_id, const RequestVoteArgs& args) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (isolated_nodes_.count(args.candidate_id) || isolated_nodes_.count(target_id)) {
            return {}; // Drop request due to partition
        }
        auto it = nodes_.find(target_id);
        if (it != nodes_.end()) {
            return it->second->handle_request_vote(args);
        }
        return {};
    }

    AppendEntriesReply send_append_entries(const std::string& target_id, const AppendEntriesArgs& args) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (isolated_nodes_.count(args.leader_id) || isolated_nodes_.count(target_id)) {
            return {}; // Drop request due to partition
        }
        auto it = nodes_.find(target_id);
        if (it != nodes_.end()) {
            return it->second->handle_append_entries(args);
        }
        return {};
    }

private:
    std::mutex mutex_;
    std::unordered_map<std::string, std::shared_ptr<RaftNode>> nodes_;
    std::unordered_set<std::string> isolated_nodes_;
};

void test_leader_election_convergence() {
    auto network = std::make_shared<SimulatedRaftNetwork>();

    std::vector<std::string> node_ids = {"node1", "node2", "node3"};
    std::vector<std::shared_ptr<RaftNode>> cluster;

    for (const auto& id : node_ids) {
        std::vector<std::string> peers;
        for (const auto& peer : node_ids) {
            if (peer != id) peers.push_back(peer);
        }
        auto node = std::make_shared<RaftNode>(id, peers, network, "test_wal_" + id + ".log");
        cluster.push_back(node);
        network->register_node(id, node);
    }

    for (auto& node : cluster) node->start();

    // Give time for election to converge
    std::this_thread::sleep_for(std::chrono::milliseconds(800));

    int leader_count = 0;
    std::string leader_id;
    for (auto& node : cluster) {
        if (node->is_leader()) {
            leader_count++;
            leader_id = node->get_node_id();
        }
    }

    assert(leader_count == 1);
    std::cout << "[PASSED] test_leader_election_convergence: Convergence reached! Single Leader: " << leader_id << std::endl;

    for (auto& node : cluster) node->stop();
}

void test_leader_failover_re_election() {
    auto network = std::make_shared<SimulatedRaftNetwork>();

    std::vector<std::string> node_ids = {"node1", "node2", "node3"};
    std::vector<std::shared_ptr<RaftNode>> cluster;

    for (const auto& id : node_ids) {
        std::vector<std::string> peers;
        for (const auto& peer : node_ids) {
            if (peer != id) peers.push_back(peer);
        }
        auto node = std::make_shared<RaftNode>(id, peers, network, "test_wal_" + id + ".log");
        cluster.push_back(node);
        network->register_node(id, node);
    }

    for (auto& node : cluster) node->start();
    std::this_thread::sleep_for(std::chrono::milliseconds(800));

    std::shared_ptr<RaftNode> killed_leader;
    for (auto& node : cluster) {
        if (node->is_leader()) {
            killed_leader = node;
            break;
        }
    }

    assert(killed_leader != nullptr);
    std::string old_leader_id = killed_leader->get_node_id();
    std::cout << "Simulating crash of Leader [" << old_leader_id << "]..." << std::endl;

    killed_leader->stop();
    network->isolate_node(old_leader_id);

    // Wait for failover election
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));

    int new_leader_count = 0;
    std::string new_leader_id;
    for (auto& node : cluster) {
        if (node->get_node_id() != old_leader_id && node->is_leader()) {
            new_leader_count++;
            new_leader_id = node->get_node_id();
        }
    }

    assert(new_leader_count == 1);
    assert(new_leader_id != old_leader_id);
    std::cout << "[PASSED] test_leader_failover_re_election: Failed over successfully to New Leader: " << new_leader_id << std::endl;

    for (auto& node : cluster) {
        if (node->get_node_id() != old_leader_id) node->stop();
    }
}

} // namespace scheduler

int main() {
    std::cout << "=== Running Raft Consensus Tests ===" << std::endl;
    scheduler::test_leader_election_convergence();
    scheduler::test_leader_failover_re_election();
    std::cout << "All Raft Consensus tests passed cleanly!" << std::endl;
    return 0;
}
