#include <iostream>
#include <cassert>
#include "../gateway/common/http_types.hpp"
#include "../gateway/config/gateway_config.hpp"

using namespace api_gateway;

void test_hop_by_hop_header_stripping() {
    assert(is_hop_by_hop_header("Connection") == true);
    assert(is_hop_by_hop_header("Keep-Alive") == true);
    assert(is_hop_by_hop_header("Transfer-Encoding") == true);
    assert(is_hop_by_hop_header("Upgrade") == true);
    assert(is_hop_by_hop_header("Content-Type") == false);
    assert(is_hop_by_hop_header("Authorization") == false);

    std::cout << "[PASSED] test_hop_by_hop_header_stripping" << std::endl;
}

void test_http_status_formatting() {
    assert(httpStatusToString(HttpStatus::OK) == "200 OK");
    assert(httpStatusToString(HttpStatus::TOO_MANY_REQUESTS) == "429 Too Many Requests");
    assert(httpStatusToString(HttpStatus::SERVICE_UNAVAILABLE) == "503 Service Unavailable");

    std::cout << "[PASSED] test_http_status_formatting" << std::endl;
}

int main() {
    std::cout << "=== Running Proxy Routing Tests ===" << std::endl;
    test_hop_by_hop_header_stripping();
    test_http_status_formatting();
    std::cout << "All Proxy Routing tests passed cleanly!" << std::endl;
    return 0;
}
