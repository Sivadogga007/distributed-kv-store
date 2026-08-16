#ifndef ASYNC_SERVER_HTTP_ROUTER_HPP
#define ASYNC_SERVER_HTTP_ROUTER_HPP

#include <string>
#include <unordered_map>
#include <functional>

#include "http_types.hpp"

namespace async_server {

using HttpHandler = std::function<HttpResponse(const HttpRequest&)>;

class HttpRouter {
public:
    HttpRouter() = default;

    void add_route(HttpMethod method, const std::string& path, HttpHandler handler) {
        std::string key = httpMethodToString(method) + ":" + path;
        routes_[key] = handler;
    }

    void get(const std::string& path, HttpHandler handler) {
        add_route(HttpMethod::GET, path, handler);
    }

    void post(const std::string& path, HttpHandler handler) {
        add_route(HttpMethod::POST, path, handler);
    }

    HttpResponse dispatch(const HttpRequest& request) const {
        std::string key = httpMethodToString(request.method) + ":" + request.path;
        auto it = routes_.find(key);
        if (it != routes_.end()) {
            return it->second(request);
        }

        // Return 404 Not Found
        HttpResponse resp;
        resp.status = HttpStatus::NOT_FOUND;
        resp.body = "{\"error\": \"Route Not Found\", \"path\": \"" + request.path + "\"}";
        resp.headers["Content-Type"] = "application/json";
        return resp;
    }

private:
    std::unordered_map<std::string, HttpHandler> routes_;
};

} // namespace async_server

#endif // ASYNC_SERVER_HTTP_ROUTER_HPP
