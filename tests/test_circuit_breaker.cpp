#include <iostream>
#include <cassert>
#include <thread>
#include <chrono>

#include "../gateway/circuitbreaker/circuit_breaker.hpp"

using namespace api_gateway;

void test_circuit_breaker_transitions() {
    // Failure threshold: 3, Cooldown: 200ms
    CircuitBreaker cb("test_service", 3, 200);
    assert(cb.get_state() == CircuitState::Closed);

    // 2 Failures: still Closed
    cb.record_result(false);
    cb.record_result(false);
    assert(cb.get_state() == CircuitState::Closed);
    assert(cb.allow_request() == true);

    // 3rd Failure: Trips to OPEN
    cb.record_result(false);
    assert(cb.get_state() == CircuitState::Open);
    assert(cb.allow_request() == false); // Fast failure

    // Wait for cooldown to elapse (220ms)
    std::this_thread::sleep_for(std::chrono::milliseconds(220));

    // allow_request should transition to Half-Open
    assert(cb.allow_request() == true);
    assert(cb.get_state() == CircuitState::HalfOpen);

    // 2 Successful trial requests in Half-Open transition back to Closed
    cb.record_result(true);
    cb.record_result(true);
    assert(cb.get_state() == CircuitState::Closed);

    std::cout << "[PASSED] test_circuit_breaker_transitions" << std::endl;
}

int main() {
    std::cout << "=== Running Circuit Breaker Tests ===" << std::endl;
    test_circuit_breaker_transitions();
    std::cout << "All Circuit Breaker tests passed cleanly!" << std::endl;
    return 0;
}
