#ifndef ASYNC_SERVER_METRICS_HPP
#define ASYNC_SERVER_METRICS_HPP

#include <atomic>
#include <vector>
#include <mutex>
#include <algorithm>
#include <sstream>
#include <iomanip>
#include <chrono>

namespace async_server {

class ServerMetrics {
public:
    static ServerMetrics& getInstance() {
        static ServerMetrics instance;
        return instance;
    }

    void record_connection_accepted() {
        total_connections_++;
        active_connections_++;
    }

    void record_connection_closed() {
        if (active_connections_ > 0) active_connections_--;
    }

    void record_request_processed(int64_t latency_us) {
        requests_processed_++;
        std::lock_guard<std::mutex> lock(mutex_);
        latencies_us_.push_back(latency_us);
        if (latencies_us_.size() > 20000) {
            latencies_us_.erase(latencies_us_.begin(), latencies_us_.begin() + 2000);
        }
    }

    void record_request_failed() {
        requests_failed_++;
    }

    void record_rejected_connection() {
        rejected_connections_++;
    }

    struct LatencyPercentiles {
        double p50_ms{0.0};
        double p95_ms{0.0};
        double p99_ms{0.0};
        double p999_ms{0.0};
        double avg_ms{0.0};
    };

    LatencyPercentiles get_latency_percentiles() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (latencies_us_.empty()) return {};

        std::vector<int64_t> sorted = latencies_us_;
        std::sort(sorted.begin(), sorted.end());

        LatencyPercentiles p;
        size_t n = sorted.size();
        p.p50_ms = sorted[static_cast<size_t>(n * 0.50)] / 1000.0;
        p.p95_ms = sorted[static_cast<size_t>(n * 0.95 >= n ? n - 1 : n * 0.95)] / 1000.0;
        p.p99_ms = sorted[static_cast<size_t>(n * 0.99 >= n ? n - 1 : n * 0.99)] / 1000.0;
        p.p999_ms = sorted[static_cast<size_t>(n * 0.999 >= n ? n - 1 : n * 0.999)] / 1000.0;

        double sum = 0;
        for (auto v : sorted) sum += v;
        p.avg_ms = (sum / n) / 1000.0;

        return p;
    }

    std::string get_metrics_json() {
        auto lat = get_latency_percentiles();
        auto now = std::chrono::steady_clock::now();
        double elapsed_sec = std::chrono::duration<double>(now - start_time_).count();
        double qps = elapsed_sec > 0 ? (requests_processed_.load() / elapsed_sec) : 0.0;

        std::ostringstream ss;
        ss << "{\n"
           << "  \"total_connections\": " << total_connections_.load() << ",\n"
           << "  \"active_connections\": " << active_connections_.load() << ",\n"
           << "  \"rejected_connections\": " << rejected_connections_.load() << ",\n"
           << "  \"requests_processed\": " << requests_processed_.load() << ",\n"
           << "  \"requests_failed\": " << requests_failed_.load() << ",\n"
           << "  \"qps\": " << std::fixed << std::setprecision(2) << qps << ",\n"
           << "  \"latency_ms\": {\n"
           << "    \"p50\": " << lat.p50_ms << ",\n"
           << "    \"p95\": " << lat.p95_ms << ",\n"
           << "    \"p99\": " << lat.p99_ms << ",\n"
           << "    \"p999\": " << lat.p999_ms << ",\n"
           << "    \"avg\": " << lat.avg_ms << "\n"
           << "  }\n"
           << "}";
        return ss.str();
    }

private:
    ServerMetrics() : start_time_(std::chrono::steady_clock::now()) {}

    std::atomic<uint64_t> total_connections_{0};
    std::atomic<uint64_t> active_connections_{0};
    std::atomic<uint64_t> rejected_connections_{0};
    std::atomic<uint64_t> requests_processed_{0};
    std::atomic<uint64_t> requests_failed_{0};

    std::mutex mutex_;
    std::vector<int64_t> latencies_us_;

    std::chrono::steady_clock::time_point start_time_;
};

} // namespace async_server

#endif // ASYNC_SERVER_METRICS_HPP
