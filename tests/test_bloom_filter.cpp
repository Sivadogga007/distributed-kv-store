#include <iostream>
#include <cassert>
#include <vector>
#include "../storage/bloom_filter.hpp"

using namespace lsm;

void test_bloom_filter_accuracy() {
    constexpr size_t N = 2000;
    BloomFilter filter(N, 0.01);

    // Insert keys
    for (size_t i = 0; i < N; ++i) {
        filter.add("inserted_key_" + std::to_string(i));
    }

    // Invariant: ZERO False Negatives
    for (size_t i = 0; i < N; ++i) {
        assert(filter.may_contain("inserted_key_" + std::to_string(i)));
    }

    // Measure False Positive Rate on unseen keys
    size_t false_positives = 0;
    constexpr size_t TEST_UNSEEN = 10000;
    for (size_t i = 0; i < TEST_UNSEEN; ++i) {
        if (filter.may_contain("absent_key_" + std::to_string(i))) {
            false_positives++;
        }
    }

    double measured_fpr = static_cast<double>(false_positives) / TEST_UNSEEN;
    std::cout << "  Bloom Filter Measured FPR: " << (measured_fpr * 100.0) << "% (Target: ~1.0%)" << std::endl;
    assert(measured_fpr <= 0.03); // Within acceptable statistical tolerance

    std::cout << "[PASSED] test_bloom_filter_accuracy" << std::endl;
}

int main() {
    std::cout << "=== Running BloomFilter Tests ===" << std::endl;
    test_bloom_filter_accuracy();
    std::cout << "All BloomFilter tests passed cleanly!\n" << std::endl;
    return 0;
}
