#ifndef SCHEDULER_METRICS_HPP
#define SCHEDULER_METRICS_HPP

#include <atomic>
#include <vector>
#include <mutex>
#include <algorithm>
#include <sstream>
#include <iomanip>
#include <chrono>

namespace scheduler {

class MetricsCollector {
public:
    static MetricsCollector& getInstance() {
        static MetricsCollector instance;
        return instance;
    }

    void record_task_submitted() {
        tasks_submitted_++;
    }

    void record_task_completed(int64_t latency_ms) {
        tasks_completed_++;
        std::lock_guard<std::mutex> lock(latency_mutex_);
        latencies_ms_.push_back(latency_ms);
        if (latencies_ms_.size() > 10000) {
            latencies_ms_.erase(latencies_ms_.begin(), latencies_ms_.begin() + 1000);
        }
    }

    void record_task_failed() {
        tasks_failed_++;
    }

    void set_queue_depth(size_t depth) {
        queue_depth_ = depth;
    }

    void set_worker_counts(int healthy, int suspected, int dead) {
        healthy_workers_ = healthy;
        suspected_workers_ = suspected;
        dead_workers_ = dead;
    }

    void set_raft_info(int64_t term, const std::string& leader, int election_count) {
        raft_term_ = term;
        current_leader_ = leader;
        election_count_ = election_count;
    }

    struct LatencyPercentiles {
        double p50{0.0};
        double p95{0.0};
        double p99{0.0};
        double avg{0.0};
    };

    LatencyPercentiles get_latency_percentiles() {
        std::lock_guard<std::mutex> lock(latency_mutex_);
        if (latencies_ms_.empty()) return {};

        std::vector<int64_t> sorted = latencies_ms_;
        std::sort(sorted.begin(), sorted.end());

        LatencyPercentiles p;
        size_t n = sorted.size();
        p.p50 = sorted[static_cast<size_t>(n * 0.50)];
        p.p95 = sorted[static_cast<size_t>(n * 0.95 >= n ? n - 1 : n * 0.95)];
        p.p99 = sorted[static_cast<size_t>(n * 0.99 >= n ? n - 1 : n * 0.99)];

        double sum = 0;
        for (auto v : sorted) sum += v;
        p.avg = sum / n;

        return p;
    }

    std::string get_metrics_json() {
        auto lat = get_latency_percentiles();

        auto now = std::chrono::steady_clock::now();
        double elapsed_sec = std::chrono::duration<double>(now - start_time_).count();
        double throughput = elapsed_sec > 0 ? (tasks_completed_.load() / elapsed_sec) : 0.0;

        std::ostringstream ss;
        ss << "{\n"
           << "  \"tasks_submitted\": " << tasks_submitted_.load() << ",\n"
           << "  \"tasks_completed\": " << tasks_completed_.load() << ",\n"
           << "  \"tasks_failed\": " << tasks_failed_.load() << ",\n"
           << "  \"throughput_tasks_per_sec\": " << std::fixed << std::setprecision(2) << throughput << ",\n"
           << "  \"queue_depth\": " << queue_depth_.load() << ",\n"
           << "  \"latency_ms\": {\n"
           << "    \"p50\": " << lat.p50 << ",\n"
           << "    \"p95\": " << lat.p95 << ",\n"
           << "    \"p99\": " << lat.p99 << ",\n"
           << "    \"avg\": " << lat.avg << "\n"
           << "  },\n"
           << "  \"workers\": {\n"
           << "    \"healthy\": " << healthy_workers_.load() << ",\n"
           << "    \"suspected\": " << suspected_workers_.load() << ",\n"
           << "    \"dead\": " << dead_workers_.load() << "\n"
           << "  },\n"
           << "  \"raft\": {\n"
           << "    \"term\": " << raft_term_.load() << ",\n"
           << "    \"leader\": \"" << current_leader_ << "\",\n"
           << "    \"election_count\": " << election_count_.load() << "\n"
           << "  }\n"
           << "}";
        return ss.str();
    }

private:
    MetricsCollector() : start_time_(std::chrono::steady_clock::now()) {}

    std::atomic<uint64_t> tasks_submitted_{0};
    std::atomic<uint64_t> tasks_completed_{0};
    std::atomic<uint64_t> tasks_failed_{0};
    std::atomic<size_t> queue_depth_{0};

    std::atomic<int> healthy_workers_{0};
    std::atomic<int> suspected_workers_{0};
    std::atomic<int> dead_workers_{0};

    std::atomic<int64_t> raft_term_{0};
    std::string current_leader_{"unknown"};
    std::atomic<int> election_count_{0};

    std::mutex latency_mutex_;
    std::vector<int64_t> latencies_ms_;

    std::chrono::steady_clock::time_point start_time_;
};

} // namespace scheduler

#endif // SCHEDULER_METRICS_HPP
