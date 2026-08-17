#ifndef DISTRIBUTED_KV_SWIM_MEMBERSHIP_HPP
#define DISTRIBUTED_KV_SWIM_MEMBERSHIP_HPP

#include <string>
#include <vector>
#include <unordered_map>
#include <iostream>
#include <algorithm>

namespace consensus {

enum class MemberState {
    ALIVE,
    SUSPECT,
    DEAD
};

struct Member {
    std::string node_id;
    std::string endpoint;
    MemberState state{MemberState::ALIVE};
    uint64_t incarnation{0};
    uint64_t last_heard_ms{0};
};

class SWIMProtocol {
public:
    SWIMProtocol(const std::string& local_node_id)
        : local_node_id_(local_node_id) {}

    void add_member(const std::string& node_id, const std::string& endpoint, uint64_t now_ms) {
        members_[node_id] = {node_id, endpoint, MemberState::ALIVE, 0, now_ms};
    }

    void on_ping_timeout(const std::string& target_id, uint64_t now_ms) {
        if (members_.count(target_id)) {
            // Transition to Suspect
            members_[target_id].state = MemberState::SUSPECT;
            members_[target_id].last_heard_ms = now_ms;
        }
    }

    void on_suspect_timeout(const std::string& target_id, uint64_t now_ms, uint64_t suspect_period_ms = 500) {
        if (members_.count(target_id)) {
            if (members_[target_id].state == MemberState::SUSPECT &&
                now_ms - members_[target_id].last_heard_ms > suspect_period_ms) {
                members_[target_id].state = MemberState::DEAD;
            }
        }
    }

    void on_alive_gossip(const std::string& node_id, uint64_t incarnation, uint64_t now_ms) {
        if (members_.count(node_id)) {
            if (incarnation > members_[node_id].incarnation) {
                members_[node_id].state = MemberState::ALIVE;
                members_[node_id].incarnation = incarnation;
                members_[node_id].last_heard_ms = now_ms;
            }
        }
    }

    int count_alive() const {
        int count = 0;
        for (const auto& kv : members_) {
            if (kv.second.state == MemberState::ALIVE) count++;
        }
        return count;
    }

    MemberState get_state(const std::string& node_id) const {
        auto it = members_.find(node_id);
        return it != members_.end() ? it->second.state : MemberState::DEAD;
    }

private:
    std::string local_node_id_;
    std::unordered_map<std::string, Member> members_;
};

} // namespace consensus

#endif // DISTRIBUTED_KV_SWIM_MEMBERSHIP_HPP
