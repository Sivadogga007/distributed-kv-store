#include <iostream>
#include <cassert>
#include <thread>
#include <vector>
#include "../storage/skip_list.hpp"

using namespace lsm;

void test_basic_crud() {
    SkipList list;
    list.insert("user:100", "Alice", 1);
    list.insert("user:101", "Bob", 2);
    list.insert("user:102", "Charlie", 3);

    auto res = list.get("user:100");
    assert(res.found && res.value == "Alice" && res.seq_num == 1);

    res = list.get("user:101");
    assert(res.found && res.value == "Bob");

    res = list.get("user:999");
    assert(!res.found);

    // Overwrite with higher sequence number
    list.insert("user:100", "AliceUpdated", 4);
    res = list.get("user:100");
    assert(res.found && res.value == "AliceUpdated" && res.seq_num == 4);

    // Historical snapshot read at seq=2
    res = list.get("user:100", 2);
    assert(res.found && res.value == "Alice" && res.seq_num == 1);

    // Tombstone deletion
    list.insert("user:101", "", 5, ValueType::Tombstone);
    res = list.get("user:101");
    assert(res.found && res.is_tombstone);

    std::cout << "[PASSED] test_basic_crud" << std::endl;
}

void test_concurrent_insert() {
    SkipList list;
    constexpr int NUM_THREADS = 8;
    constexpr int KEYS_PER_THREAD = 500;

    std::vector<std::thread> threads;
    for (int t = 0; t < NUM_THREADS; ++t) {
        threads.emplace_back([&list, t]() {
            for (int i = 0; i < KEYS_PER_THREAD; ++i) {
                std::string k = "key_" + std::to_string(t * KEYS_PER_THREAD + i);
                std::string v = "val_" + std::to_string(i);
                list.insert(k, v, static_cast<uint64_t>(t * KEYS_PER_THREAD + i + 1));
            }
        });
    }

    for (auto& th : threads) th.join();
    assert(list.size() == NUM_THREADS * KEYS_PER_THREAD);

    for (int t = 0; t < NUM_THREADS; ++t) {
        for (int i = 0; i < KEYS_PER_THREAD; ++i) {
            std::string k = "key_" + std::to_string(t * KEYS_PER_THREAD + i);
            auto res = list.get(k);
            assert(res.found && res.value == "val_" + std::to_string(i));
        }
    }

    std::cout << "[PASSED] test_concurrent_insert (" << list.size() << " keys)" << std::endl;
}

int main() {
    std::cout << "=== Running SkipList Tests ===" << std::endl;
    test_basic_crud();
    test_concurrent_insert();
    std::cout << "All SkipList tests passed cleanly!\n" << std::endl;
    return 0;
}
