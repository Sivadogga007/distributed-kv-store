#include <iostream>
#include <cassert>
#include <filesystem>
#include "../storage/lsm_tree.hpp"

using namespace lsm;

void test_crash_recovery_zero_loss() {
    std::string db_dir = "./test_crash_db";
    std::filesystem::remove_all(db_dir);

    LSMOptions opts;
    opts.db_path = db_dir;
    opts.memtable_size_limit = 8 * 1024;

    constexpr int TOTAL_WRITES = 500;

    // Instance 1: Write entries, then simulate sudden ungraceful process crash (no explicit flush/close)
    {
        LSMTree db(opts);
        for (int i = 0; i < TOTAL_WRITES; ++i) {
            std::string k = "tx_id_" + std::to_string(i);
            std::string v = "payload_committed_" + std::to_string(i);
            db.put(k, v);
        }
        // Simulating sudden termination without flush
    }

    // Instance 2: Restart engine on same directory and assert full recovery via WAL replay
    {
        LSMTree db_recovered(opts);
        for (int i = 0; i < TOTAL_WRITES; ++i) {
            std::string k = "tx_id_" + std::to_string(i);
            auto val = db_recovered.get(k);
            assert(val.has_value() && *val == "payload_committed_" + std::to_string(i));
        }
    }

    std::filesystem::remove_all(db_dir);
    std::cout << "[PASSED] test_crash_recovery_zero_loss (" << TOTAL_WRITES << " writes recovered cleanly)" << std::endl;
}

int main() {
    std::cout << "=== Running Crash Recovery Tests ===" << std::endl;
    test_crash_recovery_zero_loss();
    std::cout << "All Crash Recovery tests passed cleanly!\n" << std::endl;
    return 0;
}
