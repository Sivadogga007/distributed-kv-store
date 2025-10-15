#ifndef SCHEDULER_COORDINATOR_SERVER_HPP
#define SCHEDULER_COORDINATOR_SERVER_HPP

#include <string>
#include <vector>
#include <memory>
#include <unordered_map>
#include <mutex>
#include <thread>
#include <atomic>

#include "../common/task.hpp"
#include "../common/logger.hpp"
#include "../common/priority_queue.hpp"
#include "../common/metrics.hpp"
#include "../common/rpc.hpp"
#include "worker_registry.hpp"
#include "failure_detector.hpp"
#include "raft_node.hpp"

namespace scheduler {

class DirectSocketRaftTransport : public IRaftTransport {
public:
    void register_peer_port(const std::string& peer_id, int rpc_port) {
        peer_ports_[peer_id] = rpc_port;
    }

    RequestVoteReply send_request_vote(const std::string& target_id, const RequestVoteArgs& args) override {
        auto it = peer_ports_.find(target_id);
        if (it == peer_ports_.end()) return {};

        std::string payload = std::to_string(args.term) + "|" + args.candidate_id + "|" +
                              std::to_string(args.last_log_index) + "|" + std::to_string(args.last_log_term);
        std::string resp = RPCClient::send_request("127.0.0.1", it->second, "RequestVote", payload, 500);

        RequestVoteReply reply;
        if (resp.find("ERROR") == 0 || resp.empty()) return reply;

        std::vector<std::string> parts;
        std::string part;
        std::istringstream ss(resp);
        while (std::getline(ss, part, '|')) parts.push_back(part);

        if (parts.size() >= 2) {
            reply.term = std::stoll(parts[0]);
            reply.vote_granted = (parts[1] == "1");
        }
        return reply;
    }

    AppendEntriesReply send_append_entries(const std::string& target_id, const AppendEntriesArgs& args) override {
        auto it = peer_ports_.find(target_id);
        if (it == peer_ports_.end()) return {};

        std::ostringstream ss;
        ss << args.term << "|" << args.leader_id << "|" << args.prev_log_index << "|"
           << args.prev_log_term << "|" << args.leader_commit << "|";

        for (size_t i = 0; i < args.entries.size(); ++i) {
            ss << args.entries[i].serialize() << (i + 1 < args.entries.size() ? ";" : "");
        }

        std::string resp = RPCClient::send_request("127.0.0.1", it->second, "AppendEntries", ss.str(), 500);

        AppendEntriesReply reply;
        if (resp.find("ERROR") == 0 || resp.empty()) return reply;

        std::vector<std::string> parts;
        std::string part;
        std::istringstream rss(resp);
        while (std::getline(rss, part, '|')) parts.push_back(part);

        if (parts.size() >= 3) {
            reply.term = std::stoll(parts[0]);
            reply.success = (parts[1] == "1");
            reply.match_index = std::stoll(parts[2]);
        }
        return reply;
    }

private:
    std::unordered_map<std::string, int> peer_ports_;
};

class CoordinatorServer {
public:
    CoordinatorServer(const std::string& coordinator_id,
                      int rpc_port,
                      const std::vector<std::string>& peer_ids,
                      const std::unordered_map<std::string, int>& peer_ports)
        : coordinator_id_(coordinator_id),
          rpc_port_(rpc_port),
          rpc_server_(rpc_port),
          running_(false) {

        auto transport = std::make_shared<DirectSocketRaftTransport>();
        for (const auto& [peer, port] : peer_ports) {
            transport->register_peer_port(peer, port);
        }

        raft_node_ = std::make_unique<RaftNode>(coordinator_id, peer_ids, transport);

        failure_detector_ = std::make_unique<FailureDetector>(
            worker_registry_,
            [this](const std::string& dead_worker_id, const std::vector<std::string>& orphan_tasks) {
                handle_worker_death(dead_worker_id, orphan_tasks);
            },
            3000
        );

        register_rpc_handlers();
    }

    ~CoordinatorServer() {
        stop();
    }

    void start() {
        if (running_) return;
        running_ = true;

        rpc_server_.start();
        raft_node_->start();
        failure_detector_->start();

        dispatch_thread_ = std::thread(&CoordinatorServer::dispatch_loop, this);
        LOG_INFO("CoordinatorServer[" + coordinator_id_ + "]", "Coordinator cluster node started on port " + std::to_string(rpc_port_));
    }

    void stop() {
        if (!running_) return;
        running_ = false;

        failure_detector_->stop();
        raft_node_->stop();
        rpc_server_.stop();

        pending_queue_.shutdown();

        if (dispatch_thread_.joinable()) {
            dispatch_thread_.join();
        }
        LOG_INFO("CoordinatorServer[" + coordinator_id_ + "]", "Coordinator stopped");
    }

    std::string submit_task(Task task) {
        int wait_count = 0;
        while (!raft_node_->is_leader() && wait_count < 20) {
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
            wait_count++;
        }

        if (!raft_node_->is_leader()) {
            return "ERROR|NOT_LEADER|" + raft_node_->get_leader_id();
        }

        task.status = TaskStatus::Pending;
        MetricsCollector::getInstance().record_task_submitted();

        {
            std::lock_guard<std::mutex> lock(tasks_mutex_);
            tasks_db_[task.id] = task;
        }

        pending_queue_.push(task);
        LOG_TRACE_INFO("Coordinator", task.trace_id, "Submitted Task ID: " + task.id + " (Priority: " + std::to_string(task.priority) + ")");
        return "OK|" + task.id;
    }

    TaskStatusResponse get_task_status(const std::string& task_id) {
        std::lock_guard<std::mutex> lock(tasks_mutex_);
        TaskStatusResponse resp;
        resp.task_id = task_id;

        auto it = tasks_db_.find(task_id);
        if (it != tasks_db_.end()) {
            resp.status = it->second.status;
            resp.error_message = it->second.error_message;
        } else {
            resp.status = TaskStatus::Failed;
            resp.error_message = "Task not found";
        }
        return resp;
    }

private:
    void register_rpc_handlers() {
        rpc_server_.register_handler("SubmitTask", [this](const std::string& body) -> std::string {
            Task task = Task::deserialize(body);
            return submit_task(task);
        });

        rpc_server_.register_handler("GetTaskStatus", [this](const std::string& body) -> std::string {
            auto resp = get_task_status(body);
            return std::to_string(static_cast<int>(resp.status)) + "|" + resp.error_message;
        });

        rpc_server_.register_handler("RegisterWorker", [this](const std::string& body) -> std::string {
            std::vector<std::string> parts;
            std::string part;
            std::istringstream ss(body);
            while (std::getline(ss, part, '|')) parts.push_back(part);

            if (parts.size() >= 4) {
                worker_registry_.register_worker(parts[0], parts[1], std::stoi(parts[2]), std::stoi(parts[3]));
                update_metrics();
                return "OK|Registered|" + parts[0];
            }
            return "ERROR|Invalid worker info";
        });

        rpc_server_.register_handler("WorkerHeartbeat", [this](const std::string& body) -> std::string {
            std::vector<std::string> parts;
            std::string part;
            std::istringstream ss(body);
            while (std::getline(ss, part, '|')) parts.push_back(part);

            if (parts.size() >= 2) {
                worker_registry_.update_heartbeat(parts[0], std::stoi(parts[1]));
                update_metrics();
                return "OK|HeartbeatAck";
            }
            return "ERROR|Invalid heartbeat";
        });

        rpc_server_.register_handler("ReportTaskResult", [this](const std::string& body) -> std::string {
            std::vector<std::string> parts;
            std::string part;
            std::istringstream ss(body);
            while (std::getline(ss, part, '|')) parts.push_back(part);

            if (parts.size() >= 5) {
                std::string task_id = parts[0];
                std::string worker_id = parts[1];
                TaskStatus status = static_cast<TaskStatus>(std::stoi(parts[2]));
                std::string err = parts[3];
                int64_t exec_time_ms = std::stoll(parts[4]);

                {
                    std::lock_guard<std::mutex> lock(tasks_mutex_);
                    auto it = tasks_db_.find(task_id);
                    if (it != tasks_db_.end()) {
                        it->second.status = status;
                        it->second.error_message = err;
                    }
                }

                worker_registry_.remove_assigned_task(worker_id, task_id);

                if (status == TaskStatus::Completed) {
                    MetricsCollector::getInstance().record_task_completed(exec_time_ms);
                    LOG_INFO("Coordinator", "Task " + task_id + " completed by worker " + worker_id + " in " + std::to_string(exec_time_ms) + "ms");
                } else {
                    MetricsCollector::getInstance().record_task_failed();
                    LOG_ERROR("Coordinator", "Task " + task_id + " failed on worker " + worker_id + ": " + err);
                }

                update_metrics();
                return "OK|Ack";
            }
            return "ERROR|Invalid task result";
        });

        rpc_server_.register_handler("Metrics", [this](const std::string&) -> std::string {
            update_metrics();
            return MetricsCollector::getInstance().get_metrics_json();
        });

        rpc_server_.register_handler("RequestVote", [this](const std::string& body) -> std::string {
            std::vector<std::string> parts;
            std::string part;
            std::istringstream ss(body);
            while (std::getline(ss, part, '|')) parts.push_back(part);

            if (parts.size() >= 4) {
                RequestVoteArgs args;
                args.term = std::stoll(parts[0]);
                args.candidate_id = parts[1];
                args.last_log_index = std::stoll(parts[2]);
                args.last_log_term = std::stoll(parts[3]);

                auto reply = raft_node_->handle_request_vote(args);
                return std::to_string(reply.term) + "|" + (reply.vote_granted ? "1" : "0");
            }
            return "ERROR|Invalid RequestVote";
        });

        rpc_server_.register_handler("AppendEntries", [this](const std::string& body) -> std::string {
            std::vector<std::string> parts;
            std::string part;
            std::istringstream ss(body);
            while (std::getline(ss, part, '|')) parts.push_back(part);

            if (parts.size() >= 5) {
                AppendEntriesArgs args;
                args.term = std::stoll(parts[0]);
                args.leader_id = parts[1];
                args.prev_log_index = std::stoll(parts[2]);
                args.prev_log_term = std::stoll(parts[3]);
                args.leader_commit = std::stoll(parts[4]);

                if (parts.size() >= 6 && !parts[5].empty()) {
                    std::istringstream ess(parts[5]);
                    std::string entry_str;
                    while (std::getline(ess, entry_str, ';')) {
                        if (!entry_str.empty()) {
                            args.entries.push_back(RaftLogEntry::deserialize(entry_str));
                        }
                    }
                }

                auto reply = raft_node_->handle_append_entries(args);
                return std::to_string(reply.term) + "|" + (reply.success ? "1" : "0") + "|" + std::to_string(reply.match_index);
            }
            return "ERROR|Invalid AppendEntries";
        });
    }

    void dispatch_loop() {
        std::vector<Task> blocked_tasks;

        while (running_) {
            if (!raft_node_->is_leader()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }

            auto opt_task = pending_queue_.wait_for_pop(50);
            if (!opt_task) {
                // Re-enqueue blocked tasks if queue becomes empty or on cycle
                if (!blocked_tasks.empty()) {
                    for (auto& bt : blocked_tasks) {
                        pending_queue_.push(bt);
                    }
                    blocked_tasks.clear();
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
                continue;
            }

            Task task = *opt_task;

            // Check dependencies before dispatching
            if (!are_dependencies_completed(task)) {
                blocked_tasks.push_back(task);
                continue;
            }

            // If we found a ready task, re-enqueue any collected blocked tasks
            if (!blocked_tasks.empty()) {
                for (auto& bt : blocked_tasks) {
                    pending_queue_.push(bt);
                }
                blocked_tasks.clear();
            }

            // Find least loaded worker
            std::string worker_id = worker_registry_.select_least_loaded_worker();
            if (worker_id.empty()) {
                // No available healthy worker, re-enqueue task
                pending_queue_.push(task);
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
                continue;
            }

            auto opt_worker = worker_registry_.get_worker(worker_id);
            if (!opt_worker) continue;

            // Dispatch task to worker via AssignTask RPC
            task.assigned_worker_id = worker_id;
            task.status = TaskStatus::Running;

            {
                std::lock_guard<std::mutex> lock(tasks_mutex_);
                tasks_db_[task.id] = task;
            }
            worker_registry_.assign_task(worker_id, task.id);

            std::string resp = RPCClient::send_request(opt_worker->host, opt_worker->port, "AssignTask", task.serialize(), 1000);
            if (resp.find("OK") == 0) {
                LOG_INFO("Coordinator", "Dispatched task " + task.id + " -> worker " + worker_id);
            } else {
                LOG_ERROR("Coordinator", "Failed to dispatch task " + task.id + " to worker " + worker_id + ": " + resp);
                pending_queue_.push(task);
            }
        }
    }

    bool are_dependencies_completed(const Task& task) {
        if (task.dependencies.empty()) return true;

        std::lock_guard<std::mutex> lock(tasks_mutex_);
        for (const auto& dep_id : task.dependencies) {
            auto it = tasks_db_.find(dep_id);
            if (it == tasks_db_.end() || it->second.status != TaskStatus::Completed) {
                return false;
            }
        }
        return true;
    }

    void handle_worker_death(const std::string& dead_worker_id, const std::vector<std::string>& orphan_tasks) {
        LOG_ERROR("Coordinator", "Worker " + dead_worker_id + " died. Re-scheduling " + std::to_string(orphan_tasks.size()) + " orphaned tasks...");
        
        std::lock_guard<std::mutex> lock(tasks_mutex_);
        for (const auto& task_id : orphan_tasks) {
            auto it = tasks_db_.find(task_id);
            if (it != tasks_db_.end() && it->second.status != TaskStatus::Completed) {
                if (it->second.retry_count < it->second.max_retries) {
                    it->second.retry_count++;
                    it->second.status = TaskStatus::Pending;
                    it->second.assigned_worker_id = "";
                    pending_queue_.push(it->second);
                    LOG_WARN("Coordinator", "Re-enqueued orphaned task " + task_id + " (Retry " + std::to_string(it->second.retry_count) + "/" + std::to_string(it->second.max_retries) + ")");
                } else {
                    it->second.status = TaskStatus::Failed;
                    it->second.error_message = "Failed due to worker death and max retries exceeded";
                    LOG_ERROR("Coordinator", "Orphaned task " + task_id + " exceeded max retries");
                }
            }
        }
        update_metrics();
    }

    void update_metrics() {
        int healthy = 0, suspected = 0, dead = 0;
        for (const auto& w : worker_registry_.get_all_workers()) {
            if (w.status == WorkerStatus::Healthy) healthy++;
            else if (w.status == WorkerStatus::Suspected) suspected++;
            else if (w.status == WorkerStatus::Dead) dead++;
        }

        MetricsCollector::getInstance().set_worker_counts(healthy, suspected, dead);
        MetricsCollector::getInstance().set_queue_depth(pending_queue_.size());
        MetricsCollector::getInstance().set_raft_info(
            raft_node_->get_current_term(),
            raft_node_->get_leader_id(),
            raft_node_->get_election_count()
        );
    }

    std::string coordinator_id_;
    int rpc_port_;
    RPCServer rpc_server_;

    std::unique_ptr<RaftNode> raft_node_;
    WorkerRegistry worker_registry_;
    std::unique_ptr<FailureDetector> failure_detector_;

    ThreadSafePriorityQueue pending_queue_;

    std::mutex tasks_mutex_;
    std::unordered_map<std::string, Task> tasks_db_;

    std::atomic<bool> running_;
    std::thread dispatch_thread_;
};

} // namespace scheduler

#endif // SCHEDULER_COORDINATOR_SERVER_HPP
