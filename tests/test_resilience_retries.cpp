#include <iostream>
#include <cassert>
#include "../gateway/resilience/retry_engine.hpp"

using namespace api_gateway;

void test_idempotency_detection() {
    assert(RetryEngine::is_idempotent(HttpMethod::GET) == true);
    assert(RetryEngine::is_idempotent(HttpMethod::HEAD) == true);
    assert(RetryEngine::is_idempotent(HttpMethod::PUT) == true);
    assert(RetryEngine::is_idempotent(HttpMethod::POST) == false);
    assert(RetryEngine::is_idempotent(HttpMethod::DELETE_METHOD) == false);

    std::cout << "[PASSED] test_idempotency_detection" << std::endl;
}

void test_exponential_backoff_retry() {
    int attempts = 0;
    HttpResponse resp = RetryEngine::execute_with_retry(
        HttpMethod::GET,
        3, // max retries
        10, // base backoff ms
        [&attempts](int attempt) -> HttpResponse {
            attempts++;
            HttpResponse r;
            if (attempt < 2) {
                r.status = HttpStatus::BAD_GATEWAY;
            } else {
                r.status = HttpStatus::OK;
                r.body = "Success";
            }
            return r;
        }
    );

    assert(resp.status == HttpStatus::OK);
    assert(attempts == 3); // Initial attempt + 2 retries

    std::cout << "[PASSED] test_exponential_backoff_retry" << std::endl;
}

int main() {
    std::cout << "=== Running Resilience Retry Tests ===" << std::endl;
    test_idempotency_detection();
    test_exponential_backoff_retry();
    std::cout << "All Resilience Retry tests passed cleanly!" << std::endl;
    return 0;
}
