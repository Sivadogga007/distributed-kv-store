#include <iostream>
#include <cassert>
#include <filesystem>
#include "../storage/wal.hpp"

using namespace lsm;

void test_wal_append_and_recovery() {
    std::string wal_path = "./test_wal.log";
    std::filesystem::remove(wal_path);

    {
        WriteAheadLog wal(wal_path);
        wal.append(Entry{"k1", "v1", 1, ValueType::Put});
        wal.append(Entry{"k2", "v2", 2, ValueType::Put});
        wal.append(Entry{"k3", "", 3, ValueType::Tombstone});
    }

    auto recovered = WriteAheadLog::recover(wal_path);
    assert(recovered.size() == 3);
    assert(recovered[0].key == "k1" && recovered[0].value == "v1" && recovered[0].seq_num == 1);
    assert(recovered[1].key == "k2" && recovered[1].value == "v2" && recovered[1].seq_num == 2);
    assert(recovered[2].key == "k3" && recovered[2].is_tombstone() && recovered[2].seq_num == 3);

    std::filesystem::remove(wal_path);
    std::cout << "[PASSED] test_wal_append_and_recovery" << std::endl;
}

void test_wal_corruption_handling() {
    std::string wal_path = "./test_wal_corrupt.log";
    std::filesystem::remove(wal_path);

    {
        WriteAheadLog wal(wal_path);
        wal.append(Entry{"safe1", "val1", 1, ValueType::Put});
        wal.append(Entry{"safe2", "val2", 2, ValueType::Put});
    }

    // Append corrupted partial write to simulate crash mid-append
    std::ofstream corrupt_out(wal_path, std::ios::app | std::ios::binary);
    const char garbage[] = "\xFF\xFF\xFF\xFF\x00\x00\x00\x05GARBAGE";
    corrupt_out.write(garbage, sizeof(garbage));
    corrupt_out.close();

    // Recovery must safely recover uncorrupted records and stop cleanly at corruption boundary
    auto recovered = WriteAheadLog::recover(wal_path);
    assert(recovered.size() == 2);
    assert(recovered[0].key == "safe1");
    assert(recovered[1].key == "safe2");

    std::filesystem::remove(wal_path);
    std::cout << "[PASSED] test_wal_corruption_handling" << std::endl;
}

int main() {
    std::cout << "=== Running WriteAheadLog Tests ===" << std::endl;
    test_wal_append_and_recovery();
    test_wal_corruption_handling();
    std::cout << "All WriteAheadLog tests passed cleanly!\n" << std::endl;
    return 0;
}
