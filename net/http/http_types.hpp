#ifndef ASYNC_SERVER_HTTP_TYPES_HPP
#define ASYNC_SERVER_HTTP_TYPES_HPP

#include <string>
#include <unordered_map>
#include <sstream>

namespace async_server {

enum class HttpMethod {
    GET,
    POST,
    PUT,
    DELETE_METHOD,
    HEAD,
    OPTIONS,
    UNKNOWN
};

inline std::string httpMethodToString(HttpMethod method) {
    switch (method) {
        case HttpMethod::GET:           return "GET";
        case HttpMethod::POST:          return "POST";
        case HttpMethod::PUT:           return "PUT";
        case HttpMethod::DELETE_METHOD: return "DELETE";
        case HttpMethod::HEAD:          return "HEAD";
        case HttpMethod::OPTIONS:       return "OPTIONS";
        default:                        return "UNKNOWN";
    }
}

inline HttpMethod stringToHttpMethod(const std::string& method) {
    if (method == "GET") return HttpMethod::GET;
    if (method == "POST") return HttpMethod::POST;
    if (method == "PUT") return HttpMethod::PUT;
    if (method == "DELETE") return HttpMethod::DELETE_METHOD;
    if (method == "HEAD") return HttpMethod::HEAD;
    if (method == "OPTIONS") return HttpMethod::OPTIONS;
    return HttpMethod::UNKNOWN;
}

enum class HttpStatus {
    OK = 200,
    CREATED = 201,
    BAD_REQUEST = 400,
    NOT_FOUND = 404,
    METHOD_NOT_ALLOWED = 405,
    SERVICE_UNAVAILABLE = 503,
    INTERNAL_SERVER_ERROR = 500
};

inline std::string httpStatusToString(HttpStatus status) {
    switch (status) {
        case HttpStatus::OK:                    return "200 OK";
        case HttpStatus::CREATED:               return "201 Created";
        case HttpStatus::BAD_REQUEST:           return "400 Bad Request";
        case HttpStatus::NOT_FOUND:             return "404 Not Found";
        case HttpStatus::METHOD_NOT_ALLOWED:    return "405 Method Not Allowed";
        case HttpStatus::SERVICE_UNAVAILABLE:   return "503 Service Unavailable";
        case HttpStatus::INTERNAL_SERVER_ERROR: return "500 Internal Server Error";
        default:                                return "500 Internal Server Error";
    }
}

struct HttpRequest {
    HttpMethod method{HttpMethod::GET};
    std::string path;
    std::string version{"HTTP/1.1"};
    std::unordered_map<std::string, std::string> headers;
    std::string body;
    bool keep_alive{true};
    size_t content_length{0};
    bool is_chunked{false};

    std::string get_header(const std::string& key) const {
        auto it = headers.find(key);
        if (it != headers.end()) return it->second;
        return "";
    }
};

struct HttpResponse {
    HttpStatus status{HttpStatus::OK};
    std::unordered_map<std::string, std::string> headers;
    std::string body;
    bool keep_alive{true};

    std::string serialize() const {
        std::ostringstream ss;
        ss << "HTTP/1.1 " << httpStatusToString(status) << "\r\n";
        ss << "Content-Length: " << body.size() << "\r\n";
        ss << "Connection: " << (keep_alive ? "keep-alive" : "close") << "\r\n";
        
        for (const auto& [k, v] : headers) {
            ss << k << ": " << v << "\r\n";
        }
        ss << "\r\n";
        ss << body;
        return ss.str();
    }
};

} // namespace async_server

#endif // ASYNC_SERVER_HTTP_TYPES_HPP
