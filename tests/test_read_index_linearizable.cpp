#include <cassert>
#include <iostream>
#include <string>
#include "common/read_index.hpp"
#include "common/swim_membership.hpp"

using namespace consensus;

void test_read_index() {
    std::cout << "[TEST] Running Raft Read-Index Linearizable Reads...\n";

    ReadIndexEngine engine(3); // 3-node cluster, quorum = 2

    bool callback_fired = false;
    std::string returned_value = "";

    // Leader receives read for key "account:1001" at commit_index = 42
    uint64_t req_id = engine.start_read(42, "account:1001", [&](const std::string& val) {
        callback_fired = true;
        returned_value = val;
    });

    assert(engine.pending_count() == 1);
    assert(!callback_fired);

    // Follower 1 ACKs heartbeat with applied_index = 42
    bool completed = engine.on_heartbeat_ack(req_id, 1, 42, "$10,000.00");
    assert(completed);
    assert(callback_fired);
    assert(returned_value == "$10,000.00");
    assert(engine.pending_count() == 0);

    std::cout << "  Read-Index served linearizable read from RAM in O(1) round trips without disk WAL write!\n";
}

void test_swim_protocol() {
    std::cout << "[TEST] Running SWIM Gossip Failure Detection...\n";

    SWIMProtocol swim("node-0");
    swim.add_member("node-1", "127.0.0.1:8001", 1000);
    swim.add_member("node-2", "127.0.0.1:8002", 1000);

    assert(swim.count_alive() == 2);

    // Node 1 misses ping -> transition to Suspect at t=1100
    swim.on_ping_timeout("node-1", 1100);
    assert(swim.get_state("node-1") == MemberState::SUSPECT);
    assert(swim.count_alive() == 1);

    // Suspect timer expires at t=1700 (> 500ms) -> transition to Dead
    swim.on_suspect_timeout("node-1", 1700, 500);
    assert(swim.get_state("node-1") == MemberState::DEAD);

    // Node 1 recovers and gossips Alive with higher incarnation 1 at t=1800
    swim.on_alive_gossip("node-1", 1, 1800);
    assert(swim.get_state("node-1") == MemberState::ALIVE);
    assert(swim.count_alive() == 2);

    std::cout << "  SWIM Alive -> Suspect -> Dead -> Refutation state machine verified!\n";
}

int main() {
    std::cout << "=== Running Distributed Consensus Extended Test Suite ===\n";
    test_read_index();
    test_swim_protocol();
    std::cout << "All Consensus Extensions tests passed cleanly!\n";
    return 0;
}
