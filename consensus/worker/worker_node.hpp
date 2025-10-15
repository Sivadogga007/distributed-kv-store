#ifndef SCHEDULER_WORKER_NODE_HPP
#define SCHEDULER_WORKER_NODE_HPP

#include <string>
#include <vector>
#include <memory>
#include <thread>
#include <atomic>
#include <chrono>

#include "../common/task.hpp"
#include "../common/logger.hpp"
#include "../common/thread_pool.hpp"
#include "../common/rpc.hpp"

namespace scheduler {

class WorkerNode {
public:
    WorkerNode(const std::string& worker_id,
               const std::string& host,
               int port,
               const std::string& coordinator_host,
               int coordinator_port,
               int num_threads = 4)
        : worker_id_(worker_id),
          host_(host),
          port_(port),
          coordinator_host_(coordinator_host),
          coordinator_port_(coordinator_port),
          num_threads_(num_threads),
          thread_pool_(num_threads),
          rpc_server_(port),
          running_(false) {
        
        register_rpc_handlers();
    }

    ~WorkerNode() {
        stop();
    }

    void start() {
        if (running_) return;
        running_ = true;

        thread_pool_.start();
        rpc_server_.start();

        register_with_coordinator();

        heartbeat_thread_ = std::thread(&WorkerNode::heartbeat_loop, this);
        LOG_INFO("WorkerNode[" + worker_id_ + "]", "Worker Node started on " + host_ + ":" + std::to_string(port_));
    }

    void stop() {
        if (!running_) return;
        running_ = false;

        if (heartbeat_thread_.joinable()) heartbeat_thread_.join();

        rpc_server_.stop();
        thread_pool_.shutdown();

        LOG_INFO("WorkerNode[" + worker_id_ + "]", "Worker Node stopped");
    }

private:
    void register_rpc_handlers() {
        rpc_server_.register_handler("AssignTask", [this](const std::string& body) -> std::string {
            Task task = Task::deserialize(body);
            LOG_TRACE_INFO("WorkerNode[" + worker_id_ + "]", task.trace_id, "Received task assignment: " + task.id);

            // Set executable wrapper
            task.executable = [this, task]() {
                execute_assigned_task(task);
            };

            thread_pool_.submit(task);
            return "OK|TaskAccepted|" + task.id;
        });
    }

    void execute_assigned_task(Task task) {
        auto start = std::chrono::steady_clock::now();
        std::string err_msg;
        TaskStatus status = TaskStatus::Completed;

        try {
            // Simulate task payload work or actual calculation
            if (task.payload.find("SLEEP_MS:") == 0) {
                int ms = std::stoi(task.payload.substr(9));
                std::this_thread::sleep_for(std::chrono::milliseconds(ms));
            } else if (task.payload == "THROW_EXCEPTION") {
                throw std::runtime_error("Simulated execution exception in task " + task.id);
            } else {
                // Trivial execution work
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        } catch (const std::exception& e) {
            status = TaskStatus::Failed;
            err_msg = e.what();
        } catch (...) {
            status = TaskStatus::Failed;
            err_msg = "Unknown execution failure";
        }

        auto end = std::chrono::steady_clock::now();
        int64_t exec_time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();

        report_task_result(task.id, status, err_msg, exec_time_ms);
    }

    void register_with_coordinator() {
        std::string payload = worker_id_ + "|" + host_ + "|" + std::to_string(port_) + "|" + std::to_string(num_threads_);
        std::string resp = RPCClient::send_request(coordinator_host_, coordinator_port_, "RegisterWorker", payload);
        LOG_INFO("WorkerNode[" + worker_id_ + "]", "Registration response from coordinator: " + resp);
    }

    void heartbeat_loop() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            int current_load = thread_pool_.get_submitted_count() - thread_pool_.get_completed_count() - thread_pool_.get_failed_count();
            std::string payload = worker_id_ + "|" + std::to_string(current_load);

            std::string resp = RPCClient::send_request(coordinator_host_, coordinator_port_, "WorkerHeartbeat", payload, 1000);
            if (resp.find("ERROR") == 0) {
                LOG_WARN("WorkerNode[" + worker_id_ + "]", "Heartbeat to coordinator failed: " + resp + ". Re-registering...");
                register_with_coordinator();
            }
        }
    }

    void report_task_result(const std::string& task_id, TaskStatus status, const std::string& err_msg, int64_t exec_time_ms) {
        std::string payload = task_id + "|" + worker_id_ + "|" + std::to_string(static_cast<int>(status)) + "|" + err_msg + "|" + std::to_string(exec_time_ms);
        std::string resp = RPCClient::send_request(coordinator_host_, coordinator_port_, "ReportTaskResult", payload);
        LOG_INFO("WorkerNode[" + worker_id_ + "]", "Reported result for task " + task_id + " -> " + resp);
    }

    std::string worker_id_;
    std::string host_;
    int port_;
    std::string coordinator_host_;
    int coordinator_port_;
    int num_threads_;

    ThreadPool thread_pool_;
    RPCServer rpc_server_;

    std::atomic<bool> running_;
    std::thread heartbeat_thread_;
};

} // namespace scheduler

#endif // SCHEDULER_WORKER_NODE_HPP
