#ifndef SCHEDULER_LOGGER_HPP
#define SCHEDULER_LOGGER_HPP

#include <iostream>
#include <sstream>
#include <mutex>
#include <chrono>
#include <iomanip>
#include <string>

namespace scheduler {

enum class LogLevel {
    DEBUG = 0,
    INFO = 1,
    WARN = 2,
    ERROR = 3
};

class Logger {
public:
    static Logger& getInstance() {
        static Logger instance;
        return instance;
    }

    void setLevel(LogLevel level) {
        current_level_ = level;
    }

    void log(LogLevel level, const std::string& component, const std::string& trace_id, const std::string& message) {
        if (level < current_level_) return;

        std::lock_guard<std::mutex> lock(mutex_);

        auto now = std::chrono::system_clock::now();
        auto now_c = std::chrono::system_clock::to_time_t(now);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;

        std::ostringstream ss;
        ss << std::put_time(std::localtime(&now_c), "%Y-%m-%d %H:%M:%S")
           << '.' << std::setfill('0') << std::setw(3) << ms.count() << " ";

        const char* color = "";
        const char* level_str = "";
        switch (level) {
            case LogLevel::DEBUG: color = "\033[36m"; level_str = "[DEBUG]"; break; // Cyan
            case LogLevel::INFO:  color = "\033[32m"; level_str = "[INFO] "; break; // Green
            case LogLevel::WARN:  color = "\033[33m"; level_str = "[WARN] "; break; // Yellow
            case LogLevel::ERROR: color = "\033[31m"; level_str = "[ERROR]"; break; // Red
        }

        ss << color << level_str << "\033[0m ";
        ss << "[" << component << "] ";
        if (!trace_id.empty()) {
            ss << "[trace:" << trace_id << "] ";
        }
        ss << message;

        std::cout << ss.str() << std::endl;
    }

private:
    Logger() = default;
    LogLevel current_level_{LogLevel::INFO};
    std::mutex mutex_;
};

#define LOG_DEBUG(comp, msg) scheduler::Logger::getInstance().log(scheduler::LogLevel::DEBUG, comp, "", msg)
#define LOG_INFO(comp, msg) scheduler::Logger::getInstance().log(scheduler::LogLevel::INFO, comp, "", msg)
#define LOG_WARN(comp, msg) scheduler::Logger::getInstance().log(scheduler::LogLevel::WARN, comp, "", msg)
#define LOG_ERROR(comp, msg) scheduler::Logger::getInstance().log(scheduler::LogLevel::ERROR, comp, "", msg)

#define LOG_TRACE_INFO(comp, trace_id, msg) scheduler::Logger::getInstance().log(scheduler::LogLevel::INFO, comp, trace_id, msg)
#define LOG_TRACE_ERROR(comp, trace_id, msg) scheduler::Logger::getInstance().log(scheduler::LogLevel::ERROR, comp, trace_id, msg)

} // namespace scheduler

#endif // SCHEDULER_LOGGER_HPP
