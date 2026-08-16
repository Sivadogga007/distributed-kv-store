// Proves the seam: a command proposed to Raft is applied to the LSM tree, and
// is still there after the store is destroyed and reopened.
//
// This is the test that distinguishes "three subsystems in one repo" from
// "one system".
#include <cassert>
#include <filesystem>
#include <iostream>
#include <string>

#include "../kvstore/kv_store.hpp"

namespace {

// Single-node transport: no peers, so every proposal commits immediately once
// the node has elected itself. Enough to exercise the propose -> commit ->
// apply path end to end.
class LoopbackTransport : public scheduler::IRaftTransport {
public:
    scheduler::RequestVoteReply send_request_vote(
        const std::string&, const scheduler::RequestVoteArgs& args) override {
        scheduler::RequestVoteReply r;
        r.term = args.term;
        r.vote_granted = true;
        return r;
    }
    scheduler::AppendEntriesReply send_append_entries(
        const std::string&, const scheduler::AppendEntriesArgs& args) override {
        scheduler::AppendEntriesReply r;
        r.term = args.term;
        r.success = true;
        return r;
    }
};

int failures = 0;

void check(bool cond, const std::string& what) {
    if (cond) {
        std::cout << "[PASSED] " << what << "\n";
    } else {
        std::cout << "[FAILED] " << what << "\n";
        ++failures;
    }
}

void wait_for_applied(kvstore::KvStore& kv, uint64_t target, int max_ms = 5000) {
    for (int i = 0; i < max_ms / 10 && kv.applied_count() < target; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

// A freshly started node begins as a Follower and only becomes Leader after its
// election timeout fires. Proposing before that is correctly rejected, so the
// test must wait for leadership rather than assume it.
bool wait_for_leadership(kvstore::KvStore& kv, int max_ms = 5000) {
    for (int i = 0; i < max_ms / 10; ++i) {
        if (kv.raft().is_leader()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
}

}  // namespace

int main() {
    const std::string dir = "./_kv_integration_test";
    std::filesystem::remove_all(dir);

    std::cout << "=== KV store integration: Raft -> LSM apply path ===\n";

    // --- write path goes through consensus, lands in storage ---
    {
        kvstore::KvStoreOptions opts;
        opts.node_id = "n0";
        opts.peer_ids = {};  // single node
        opts.data_dir = dir;
        kvstore::KvStore kv(opts, std::make_shared<LoopbackTransport>());
        kv.start();

        check(wait_for_leadership(kv), "node wins election and becomes leader");

        bool ok = kv.put("alpha", "one");
        check(ok, "put() accepted by Raft once leader");

        wait_for_applied(kv, 1);
        check(kv.applied_count() >= 1, "committed entry reached the apply callback");

        auto v = kv.get("alpha");
        check(v.has_value() && *v == "one", "value readable from LSM after commit");

        kv.put("beta", "two");
        kv.put("gamma", "three");
        wait_for_applied(kv, 3);

        kv.erase("beta");
        wait_for_applied(kv, 4);
        check(!kv.get("beta").has_value(), "delete replicated and applied as tombstone");

        // binary-safe encoding
        kv.put(std::string("k:with:colons"), std::string("v:with:colons"));
        wait_for_applied(kv, 5);
        auto vc = kv.get("k:with:colons");
        check(vc.has_value() && *vc == "v:with:colons",
              "length-prefixed encoding survives separator characters in payload");

        kv.stop();
    }

    // --- durability across process lifetime ---
    {
        kvstore::KvStoreOptions opts;
        opts.node_id = "n0";
        opts.data_dir = dir;
        kvstore::KvStore kv(opts, std::make_shared<LoopbackTransport>());

        auto a = kv.get("alpha");
        auto g = kv.get("gamma");
        check(a.has_value() && *a == "one", "state recovered from storage after reopen");
        check(g.has_value() && *g == "three", "all committed keys recovered");
        check(!kv.get("beta").has_value(), "tombstone survived reopen");
    }

    std::filesystem::remove_all(dir);

    if (failures == 0) {
        std::cout << "All KV integration tests passed cleanly!\n";
        return 0;
    }
    std::cout << failures << " integration test(s) FAILED\n";
    return 1;
}
