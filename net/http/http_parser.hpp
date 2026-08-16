#ifndef ASYNC_SERVER_HTTP_PARSER_HPP
#define ASYNC_SERVER_HTTP_PARSER_HPP

#include <string>
#include <vector>
#include <algorithm>
#include <cctype>
#include "http_types.hpp"

namespace async_server {

enum class ParseState {
    RequestLine,
    Headers,
    Body,
    ChunkSize,
    ChunkData,
    Complete,
    Error
};

class HttpParser {
public:
    HttpParser() = default;

    void reset() {
        state_ = ParseState::RequestLine;
        request_ = HttpRequest();
        buffer_.clear();
        chunk_bytes_remaining_ = 0;
    }

    ParseState parse(const char* data, size_t len) {
        buffer_.append(data, len);

        while (state_ != ParseState::Complete && state_ != ParseState::Error) {
            if (state_ == ParseState::RequestLine) {
                size_t pos = buffer_.find("\r\n");
                if (pos == std::string::npos) break; // Need more data

                std::string line = buffer_.substr(0, pos);
                buffer_.erase(0, pos + 2);

                if (!parse_request_line(line)) {
                    state_ = ParseState::Error;
                    break;
                }
                state_ = ParseState::Headers;
            }
            else if (state_ == ParseState::Headers) {
                size_t pos = buffer_.find("\r\n");
                if (pos == std::string::npos) break;

                if (pos == 0) { // Empty line indicates end of headers
                    buffer_.erase(0, 2);
                    
                    // Determine body state
                    std::string connection = request_.get_header("connection");
                    std::transform(connection.begin(), connection.end(), connection.begin(), ::tolower);
                    if (connection == "close") {
                        request_.keep_alive = false;
                    }

                    std::string transfer_encoding = request_.get_header("transfer-encoding");
                    std::transform(transfer_encoding.begin(), transfer_encoding.end(), transfer_encoding.begin(), ::tolower);
                    if (transfer_encoding.find("chunked") != std::string::npos) {
                        request_.is_chunked = true;
                        state_ = ParseState::ChunkSize;
                    } else {
                        std::string cl_str = request_.get_header("content-length");
                        if (!cl_str.empty()) {
                            try {
                                request_.content_length = std::stoul(cl_str);
                            } catch (...) {
                                state_ = ParseState::Error;
                                break;
                            }
                        }
                        state_ = (request_.content_length > 0) ? ParseState::Body : ParseState::Complete;
                    }
                } else {
                    std::string line = buffer_.substr(0, pos);
                    buffer_.erase(0, pos + 2);
                    if (!parse_header_line(line)) {
                        state_ = ParseState::Error;
                        break;
                    }
                }
            }
            else if (state_ == ParseState::Body) {
                if (buffer_.size() >= request_.content_length) {
                    request_.body = buffer_.substr(0, request_.content_length);
                    buffer_.erase(0, request_.content_length);
                    state_ = ParseState::Complete;
                } else {
                    break; // Wait for full body
                }
            }
            else if (state_ == ParseState::ChunkSize) {
                size_t pos = buffer_.find("\r\n");
                if (pos == std::string::npos) break;

                std::string line = buffer_.substr(0, pos);
                buffer_.erase(0, pos + 2);

                try {
                    chunk_bytes_remaining_ = std::stoul(line, nullptr, 16);
                } catch (...) {
                    state_ = ParseState::Error;
                    break;
                }

                if (chunk_bytes_remaining_ == 0) {
                    state_ = ParseState::Complete;
                } else {
                    state_ = ParseState::ChunkData;
                }
            }
            else if (state_ == ParseState::ChunkData) {
                if (buffer_.size() >= chunk_bytes_remaining_ + 2) {
                    request_.body.append(buffer_.substr(0, chunk_bytes_remaining_));
                    buffer_.erase(0, chunk_bytes_remaining_ + 2); // erase data + \r\n
                    state_ = ParseState::ChunkSize;
                } else {
                    break;
                }
            }
        }

        return state_;
    }

    const HttpRequest& get_request() const { return request_; }
    ParseState get_state() const { return state_; }

private:
    bool parse_request_line(const std::string& line) {
        std::istringstream ss(line);
        std::string method_str, path, version;
        if (!(ss >> method_str >> path >> version)) return false;

        request_.method = stringToHttpMethod(method_str);
        request_.path = path;
        request_.version = version;
        return true;
    }

    bool parse_header_line(const std::string& line) {
        size_t colon_pos = line.find(':');
        if (colon_pos == std::string::npos) return false;

        std::string key = line.substr(0, colon_pos);
        std::string value = line.substr(colon_pos + 1);

        // Trim leading/trailing whitespace
        key.erase(0, key.find_first_not_of(" \t"));
        key.erase(key.find_last_not_of(" \t") + 1);
        value.erase(0, value.find_first_not_of(" \t"));
        value.erase(value.find_last_not_of(" \t") + 1);

        std::transform(key.begin(), key.end(), key.begin(), ::tolower);
        request_.headers[key] = value;
        return true;
    }

    ParseState state_{ParseState::RequestLine};
    HttpRequest request_;
    std::string buffer_;
    size_t chunk_bytes_remaining_{0};
};

} // namespace async_server

#endif // ASYNC_SERVER_HTTP_PARSER_HPP
