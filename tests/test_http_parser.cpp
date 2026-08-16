#include <iostream>
#include <cassert>
#include "../net/http/http_parser.hpp"

using namespace async_server;

void test_basic_get_request() {
    HttpParser parser;
    std::string raw = "GET /index.html HTTP/1.1\r\nHost: localhost\r\nUser-Agent: curl/7.68.0\r\n\r\n";

    auto state = parser.parse(raw.data(), raw.size());
    assert(state == ParseState::Complete);

    const auto& req = parser.get_request();
    assert(req.method == HttpMethod::GET);
    assert(req.path == "/index.html");
    assert(req.version == "HTTP/1.1");
    assert(req.get_header("host") == "localhost");
    assert(req.keep_alive == true);

    std::cout << "[PASSED] test_basic_get_request" << std::endl;
}

void test_streaming_partial_reads() {
    HttpParser parser;
    std::string part1 = "POST /api/data HTTP/1.1\r\nHost: test.local\r\nContent-";
    std::string part2 = "Length: 13\r\n\r\nHello, World!";

    auto state1 = parser.parse(part1.data(), part1.size());
    assert(state1 != ParseState::Complete);

    auto state2 = parser.parse(part2.data(), part2.size());
    assert(state2 == ParseState::Complete);

    const auto& req = parser.get_request();
    assert(req.method == HttpMethod::POST);
    assert(req.body == "Hello, World!");
    assert(req.content_length == 13);

    std::cout << "[PASSED] test_streaming_partial_reads" << std::endl;
}

void test_chunked_encoding() {
    HttpParser parser;
    std::string chunked_req = "POST /chunked HTTP/1.1\r\nHost: test.com\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nHello\r\n7\r\n World!\r\n0\r\n\r\n";

    auto state = parser.parse(chunked_req.data(), chunked_req.size());
    assert(state == ParseState::Complete);

    const auto& req = parser.get_request();
    assert(req.is_chunked == true);
    assert(req.body == "Hello World!");

    std::cout << "[PASSED] test_chunked_encoding" << std::endl;
}

void test_malformed_input() {
    HttpParser parser;
    std::string bad_req = "INVALID_REQUEST_LINE_WITHOUT_SPACES\r\n\r\n";

    auto state = parser.parse(bad_req.data(), bad_req.size());
    assert(state == ParseState::Error);

    std::cout << "[PASSED] test_malformed_input" << std::endl;
}

int main() {
    std::cout << "=== Running HTTP Parser Tests ===" << std::endl;
    test_basic_get_request();
    test_streaming_partial_reads();
    test_chunked_encoding();
    test_malformed_input();
    std::cout << "All HTTP Parser tests passed cleanly!" << std::endl;
    return 0;
}
