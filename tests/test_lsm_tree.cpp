#include <iostream>
#include <cassert>
#include <filesystem>
#include "../storage/lsm_tree.hpp"

using namespace lsm;

void test_lsm_lifecycle_and_mvcc() {
    std::string db_dir = "./test_lsm_db";
    std::filesystem::remove_all(db_dir);

    LSMOptions opts;
    opts.db_path = db_dir;
    opts.memtable_size_limit = 4 * 1024; // 4KB to trigger multiple flushes
    opts.auto_compaction = true;

    {
        LSMTree db(opts);

        // 1. Insert 1000 keys (triggers multiple memtable flushes to L0 and compactions)
        for (int i = 0; i < 1000; ++i) {
            std::string k = "account_" + std::string(4 - std::to_string(i).length(), '0') + std::to_string(i);
            std::string v = "balance_" + std::to_string(i * 10);
            assert(db.put(k, v));
        }

        // Snapshot at seq 1000
        uint64_t snap1 = db.get_current_seq_num();

        // 2. Point lookup verification
        auto val = db.get("account_0042");
        assert(val.has_value() && *val == "balance_420");

        // 3. Overwrite account_0042
        db.put("account_0042", "balance_999999");
        val = db.get("account_0042");
        assert(val.has_value() && *val == "balance_999999");

        // 4. Point-in-time Snapshot read
        auto snap_val = db.get_at_snapshot("account_0042", snap1);
        assert(snap_val.has_value() && *snap_val == "balance_420");

        // 5. Deletion & Tombstone
        db.remove("account_0042");
        val = db.get("account_0042");
        assert(!val.has_value());

        // Snapshot prior to deletion still sees the value
        snap_val = db.get_at_snapshot("account_0042", snap1);
        assert(snap_val.has_value() && *snap_val == "balance_420");
    }

    std::filesystem::remove_all(db_dir);
    std::cout << "[PASSED] test_lsm_lifecycle_and_mvcc" << std::endl;
}

int main() {
    std::cout << "=== Running LSM Tree Tests ===" << std::endl;
    test_lsm_lifecycle_and_mvcc();
    std::cout << "All LSM Tree tests passed cleanly!\n" << std::endl;
    return 0;
}
