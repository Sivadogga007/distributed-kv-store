#include <iostream>
#include <cassert>
#include "../net/pool/connection_pool.hpp"

using namespace async_server;

void test_pool_checkout_checkin() {
    ConnectionPool pool(5, PoolExhaustionPolicy::QueueWithBackpressure, 100);

    auto conn1 = pool.checkout();
    assert(conn1 != nullptr);
    assert(conn1->id > 0);
    assert(pool.get_active_checkouts() == 1);

    auto conn2 = pool.checkout();
    assert(conn2 != nullptr);
    assert(pool.get_active_checkouts() == 2);

    pool.checkin(conn1);
    assert(pool.get_active_checkouts() == 1);

    pool.checkin(conn2);
    assert(pool.get_active_checkouts() == 0);

    std::cout << "[PASSED] test_pool_checkout_checkin" << std::endl;
}

void test_pool_fail_fast_exhaustion() {
    ConnectionPool pool(2, PoolExhaustionPolicy::FailFast, 50);

    auto c1 = pool.checkout();
    auto c2 = pool.checkout();
    assert(c1 != nullptr && c2 != nullptr);

    // 3rd checkout should fail immediately under FailFast
    auto c3 = pool.checkout();
    assert(c3 == nullptr);

    pool.checkin(c1);
    pool.checkin(c2);

    std::cout << "[PASSED] test_pool_fail_fast_exhaustion" << std::endl;
}

void test_unhealthy_connection_eviction() {
    ConnectionPool pool(2, PoolExhaustionPolicy::FailFast, 50);

    auto conn = pool.checkout();
    assert(conn != nullptr);

    // Mark connection unhealthy and check in
    pool.checkin(conn, true);
    assert(pool.get_evicted_count() == 1);

    std::cout << "[PASSED] test_unhealthy_connection_eviction" << std::endl;
}

int main() {
    std::cout << "=== Running Connection Pool Tests ===" << std::endl;
    test_pool_checkout_checkin();
    test_pool_fail_fast_exhaustion();
    test_unhealthy_connection_eviction();
    std::cout << "All Connection Pool tests passed cleanly!" << std::endl;
    return 0;
}
