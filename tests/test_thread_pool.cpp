#include <iostream>
#include <cassert>
#include <atomic>
#include <chrono>

#include "../consensus/common/thread_pool.hpp"

using namespace scheduler;

void test_task_execution() {
    ThreadPool pool(4);
    pool.start();

    std::atomic<int> counter{0};
    const int N = 100;

    for (int i = 0; i < N; ++i) {
        Task t;
        t.id = "task_" + std::to_string(i);
        t.executable = [&counter]() {
            counter++;
        };
        pool.submit(t);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    pool.shutdown();

    assert(counter.load() == N);
    assert(pool.get_completed_count() == N);
    assert(pool.get_failed_count() == 0);
    std::cout << "[PASSED] test_task_execution" << std::endl;
}

void test_exception_handling_and_thread_survival() {
    ThreadPool pool(2);
    pool.start();

    std::atomic<int> successful_tasks{0};

    // Submit a task that throws an exception
    Task fail_task;
    fail_task.id = "failing_task";
    fail_task.executable = []() {
        throw std::runtime_error("Simulated crash exception");
    };
    pool.submit(fail_task);

    // Submit valid tasks after failing task
    for (int i = 0; i < 10; ++i) {
        Task t;
        t.id = "good_task_" + std::to_string(i);
        t.executable = [&successful_tasks]() {
            successful_tasks++;
        };
        pool.submit(t);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    pool.shutdown();

    assert(pool.get_failed_count() == 1);
    assert(successful_tasks.load() == 10);
    assert(pool.get_completed_count() == 10);
    std::cout << "[PASSED] test_exception_handling_and_thread_survival" << std::endl;
}

int main() {
    std::cout << "=== Running Thread Pool Tests ===" << std::endl;
    test_task_execution();
    test_exception_handling_and_thread_survival();
    std::cout << "All Thread Pool tests passed cleanly!" << std::endl;
    return 0;
}
