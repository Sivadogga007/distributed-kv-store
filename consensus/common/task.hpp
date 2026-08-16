#ifndef SCHEDULER_TASK_HPP
#define SCHEDULER_TASK_HPP

#include <string>
#include <vector>
#include <chrono>
#include <functional>
#include <sstream>
#include <iomanip>
#include <memory>

namespace scheduler {

enum class TaskStatus {
    Pending = 0,
    Running = 1,
    Completed = 2,
    Failed = 3,
    Cancelled = 4
};

inline std::string taskStatusToString(TaskStatus status) {
    switch (status) {
        case TaskStatus::Pending:   return "Pending";
        case TaskStatus::Running:   return "Running";
        case TaskStatus::Completed: return "Completed";
        case TaskStatus::Failed:    return "Failed";
        case TaskStatus::Cancelled: return "Cancelled";
        default:                    return "Unknown";
    }
}

enum class WorkerStatus {
    Healthy = 0,
    Suspected = 1,
    Dead = 2
};

inline std::string workerStatusToString(WorkerStatus status) {
    switch (status) {
        case WorkerStatus::Healthy:   return "Healthy";
        case WorkerStatus::Suspected: return "Suspected";
        case WorkerStatus::Dead:      return "Dead";
        default:                      return "Unknown";
    }
}

struct Task {
    std::string id;
    std::string payload;
    int priority{0}; // Higher numeric value = higher priority
    TaskStatus status{TaskStatus::Pending};
    int64_t created_at_ms{0};
    std::vector<std::string> dependencies;
    int retry_count{0};
    int max_retries{3};
    std::string assigned_worker_id;
    std::string error_message;
    std::string trace_id;

    // Callable for execution (local or in-memory)
    std::function<void()> executable;

    Task() {
        auto now = std::chrono::system_clock::now().time_since_epoch();
        created_at_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
    }

    // Serialization helper for RPC transmission
    std::string serialize() const {
        std::ostringstream ss;
        ss << id << "|" << priority << "|" << static_cast<int>(status) << "|"
           << created_at_ms << "|" << retry_count << "|" << max_retries << "|"
           << assigned_worker_id << "|" << trace_id << "|";
        
        // Escape pipeline in payload
        for (char c : payload) {
            if (c == '|') ss << "\\p";
            else if (c == '\n') ss << "\\n";
            else ss << c;
        }
        ss << "|";

        for (size_t i = 0; i < dependencies.size(); ++i) {
            ss << dependencies[i] << (i + 1 < dependencies.size() ? "," : "");
        }
        ss << "|";
        
        for (char c : error_message) {
            if (c == '|') ss << "\\p";
            else if (c == '\n') ss << "\\n";
            else ss << c;
        }

        return ss.str();
    }

    static Task deserialize(const std::string& data) {
        Task t;
        std::vector<std::string> tokens;
        std::string token;
        std::istringstream tokenStream(data);
        while (std::getline(tokenStream, token, '|')) {
            tokens.push_back(token);
        }

        if (tokens.size() >= 8) {
            t.id = tokens[0];
            t.priority = std::stoi(tokens[1]);
            t.status = static_cast<TaskStatus>(std::stoi(tokens[2]));
            t.created_at_ms = std::stoll(tokens[3]);
            t.retry_count = std::stoi(tokens[4]);
            t.max_retries = std::stoi(tokens[5]);
            t.assigned_worker_id = tokens[6];
            t.trace_id = tokens[7];
        }

        if (tokens.size() >= 9) {
            std::string raw_payload = tokens[8];
            std::string unescaped;
            for (size_t i = 0; i < raw_payload.size(); ++i) {
                if (i + 1 < raw_payload.size() && raw_payload[i] == '\\' && raw_payload[i+1] == 'p') {
                    unescaped += '|'; ++i;
                } else if (i + 1 < raw_payload.size() && raw_payload[i] == '\\' && raw_payload[i+1] == 'n') {
                    unescaped += '\n'; ++i;
                } else {
                    unescaped += raw_payload[i];
                }
            }
            t.payload = unescaped;
        }

        if (tokens.size() >= 10 && !tokens[9].empty()) {
            std::istringstream depStream(tokens[9]);
            std::string dep;
            while (std::getline(depStream, dep, ',')) {
                if (!dep.empty()) t.dependencies.push_back(dep);
            }
        }

        if (tokens.size() >= 11) {
            t.error_message = tokens[10];
        }

        return t;
    }
};

struct TaskResult {
    std::string task_id;
    std::string worker_id;
    TaskStatus status;
    std::string error_message;
    int64_t execution_time_ms{0};
    std::string trace_id;
};

struct TaskStatusResponse {
    std::string task_id;
    TaskStatus status{TaskStatus::Pending};
    std::string error_message;
    int64_t completed_at_ms{0};
};

// Custom Comparator for Priority Queue (Higher priority first, then earlier creation time)
struct TaskPriorityComparator {
    bool operator()(const Task& a, const Task& b) const {
        if (a.priority != b.priority) {
            return a.priority < b.priority; // max-heap on priority
        }
        return a.created_at_ms > b.created_at_ms; // min-heap on timestamp
    }
};

} // namespace scheduler

#endif // SCHEDULER_TASK_HPP
