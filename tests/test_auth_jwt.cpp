#include <iostream>
#include <cassert>
#include "../gateway/auth/auth_middleware.hpp"

using namespace api_gateway;

void test_api_key_auth() {
    std::unordered_set<std::string> valid_keys = {"key_alpha", "key_beta"};
    ApiKeyAuth auth("x-api-key", valid_keys);

    HttpRequest req1;
    req1.set_header("x-api-key", "key_alpha");
    auto res1 = auth.authenticate(req1);
    assert(res1.authenticated == true);
    assert(res1.user_id.find("apikey_user_") != std::string::npos);

    HttpRequest req2;
    req2.set_header("x-api-key", "invalid_key");
    auto res2 = auth.authenticate(req2);
    assert(res2.authenticated == false);

    std::cout << "[PASSED] test_api_key_auth" << std::endl;
}

void test_jwt_auth_and_tamper_detection() {
    std::string secret = "super_secret_key_12345";
    JwtAuth jwt_auth(secret);

    std::string valid_token = JwtAuth::create_mock_jwt("user_42", "admin", secret);

    HttpRequest req1;
    req1.set_header("authorization", "Bearer " + valid_token);
    auto res1 = jwt_auth.authenticate(req1);
    assert(res1.authenticated == true);
    assert(res1.user_id == "user_42");

    // Tamper payload
    std::string tampered_token = valid_token;
    tampered_token[15] = 'X'; // Modify payload character

    HttpRequest req2;
    req2.set_header("authorization", "Bearer " + tampered_token);
    auto res2 = jwt_auth.authenticate(req2);
    assert(res2.authenticated == false);
    assert(res2.error_message.find("Tampered token") != std::string::npos);

    std::cout << "[PASSED] test_jwt_auth_and_tamper_detection" << std::endl;
}

void test_jwt_expired_token() {
    std::string secret = "super_secret_key_12345";
    JwtAuth jwt_auth(secret);

    // Create token with negative TTL (-10 seconds -> already expired)
    std::string expired_token = JwtAuth::create_mock_jwt("user_99", "guest", secret, -10);

    HttpRequest req;
    req.set_header("authorization", "Bearer " + expired_token);
    auto res = jwt_auth.authenticate(req);
    assert(res.authenticated == false);
    assert(res.error_message.find("expired") != std::string::npos);

    std::cout << "[PASSED] test_jwt_expired_token" << std::endl;
}

int main() {
    std::cout << "=== Running Auth Middleware Tests ===" << std::endl;
    test_api_key_auth();
    test_jwt_auth_and_tamper_detection();
    test_jwt_expired_token();
    std::cout << "All Auth Middleware tests passed cleanly!" << std::endl;
    return 0;
}
