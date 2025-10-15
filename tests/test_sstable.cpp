#include <iostream>
#include <cassert>
#include <filesystem>
#include "../storage/sstable.hpp"

using namespace lsm;

void test_sstable_build_and_read() {
    std::string sst_path = "./test_table.sst";
    std::filesystem::remove(sst_path);

    auto cache = std::make_shared<LRUCache<std::string, std::vector<Entry>>>(1024 * 1024);

    {
        SSTableBuilder builder(sst_path, 100);
        for (int i = 0; i < 500; ++i) {
            std::string k = "user_" + std::string(4 - std::to_string(i).length(), '0') + std::to_string(i);
            std::string v = "payload_" + std::to_string(i);
            builder.add(Entry{k, v, static_cast<uint64_t>(i + 1), ValueType::Put});
        }
        assert(builder.finish());
    }

    auto reader = SSTableReader::open(sst_path, cache);
    assert(reader != nullptr);
    assert(reader->get_num_entries() == 500);

    // Point lookups
    auto res = reader->get("user_0123");
    assert(res.found && res.value == "payload_123" && res.seq_num == 124);

    res = reader->get("user_0499");
    assert(res.found && res.value == "payload_499");

    // Absent key lookup
    res = reader->get("user_9999");
    assert(!res.found);

    std::filesystem::remove(sst_path);
    std::cout << "[PASSED] test_sstable_build_and_read" << std::endl;
}

int main() {
    std::cout << "=== Running SSTable Tests ===" << std::endl;
    test_sstable_build_and_read();
    std::cout << "All SSTable tests passed cleanly!\n" << std::endl;
    return 0;
}
