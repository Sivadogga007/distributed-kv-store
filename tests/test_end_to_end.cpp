#include <iostream>
#include <cassert>
#include <thread>
#include <chrono>

#include "../consensus/coordinator/coordinator_server.hpp"
#include "../consensus/worker/worker_node.hpp"
#include "../consensus/common/task.hpp"

using namespace scheduler;

void test_full_system_integration() {
    std::cout << "Starting full system integration test (1 Coordinator + 2 Workers)..." << std::endl;

    int coord_port = 18001;
    std::string coord_id = "coord-1";

    CoordinatorServer coordinator(coord_id, coord_port, {}, {});
    coordinator.start();

    // Give coordinator time to start
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    WorkerNode worker1("w1", "127.0.0.1", 19001, "127.0.0.1", coord_port, 2);
    WorkerNode worker2("w2", "127.0.0.1", 19002, "127.0.0.1", coord_port, 2);

    worker1.start();
    worker2.start();

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // Submit 20 tasks with dependencies
    const int N = 20;
    for (int i = 0; i < N; ++i) {
        Task t;
        t.id = "integration_task_" + std::to_string(i);
        t.payload = "SLEEP_MS:20";
        t.priority = i % 5;
        t.trace_id = "trace_" + std::to_string(i);

        if (i > 0) {
            // Task i depends on Task i-1
            t.dependencies.push_back("integration_task_" + std::to_string(i - 1));
        }

        std::string res = coordinator.submit_task(t);
        assert(res.find("OK") == 0);
    }

    // Wait for task completion
    int wait_cycles = 0;
    while (wait_cycles < 50) {
        auto resp = coordinator.get_task_status("integration_task_" + std::to_string(N - 1));
        if (resp.status == TaskStatus::Completed) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        wait_cycles++;
    }

    auto final_resp = coordinator.get_task_status("integration_task_" + std::to_string(N - 1));
    assert(final_resp.status == TaskStatus::Completed);

    std::cout << "[PASSED] test_full_system_integration: All " << N << " dependent tasks completed cleanly across workers!" << std::endl;

    worker1.stop();
    worker2.stop();
    coordinator.stop();
}

int main() {
    std::cout << "=== Running End-to-End System Tests ===" << std::endl;
    test_full_system_integration();
    std::cout << "All End-to-End integration tests passed cleanly!" << std::endl;
    return 0;
}
