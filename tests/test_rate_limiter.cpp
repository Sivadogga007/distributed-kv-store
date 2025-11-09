#include <iostream>
#include <cassert>
#include <thread>
#include <chrono>

#include "../gateway/ratelimit/rate_limiter.hpp"

using namespace api_gateway;

void test_token_bucket_burst_and_refill() {
    // 5 QPS, Burst capacity of 3 tokens
    TokenBucketRateLimiter limiter(5.0, 3.0);
    std::string client = "192.168.1.100";

    // First 3 requests should succeed (burst capacity)
    assert(limiter.allow_request(client) == true);
    assert(limiter.allow_request(client) == true);
    assert(limiter.allow_request(client) == true);

    // 4th request should fail immediately
    int retry_after = 0;
    assert(limiter.allow_request(client, &retry_after) == false);
    assert(retry_after >= 1);

    // Wait for refill (250ms)
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    assert(limiter.allow_request(client) == true);

    std::cout << "[PASSED] test_token_bucket_burst_and_refill" << std::endl;
}

void test_client_isolation() {
    TokenBucketRateLimiter limiter(1.0, 1.0);
    std::string clientA = "10.0.0.1";
    std::string clientB = "10.0.0.2";

    // Exhaust client A
    assert(limiter.allow_request(clientA) == true);
    assert(limiter.allow_request(clientA) == false);

    // Client B should remain un-affected
    assert(limiter.allow_request(clientB) == true);

    std::cout << "[PASSED] test_client_isolation" << std::endl;
}

void test_sliding_window_rate_limiter() {
    SlidingWindowRateLimiter limiter(2, 1); // 2 requests per 1 second
    std::string client = "172.16.0.1";

    assert(limiter.allow_request(client) == true);
    assert(limiter.allow_request(client) == true);
    assert(limiter.allow_request(client) == false);

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    assert(limiter.allow_request(client) == true);

    std::cout << "[PASSED] test_sliding_window_rate_limiter" << std::endl;
}

int main() {
    std::cout << "=== Running Rate Limiter Tests ===" << std::endl;
    test_token_bucket_burst_and_refill();
    test_client_isolation();
    test_sliding_window_rate_limiter();
    std::cout << "All Rate Limiter tests passed cleanly!" << std::endl;
    return 0;
}
