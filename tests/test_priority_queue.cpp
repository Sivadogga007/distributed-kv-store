#include <iostream>
#include <cassert>
#include <thread>
#include <vector>
#include <atomic>

#include "../consensus/common/priority_queue.hpp"
#include "../consensus/common/task.hpp"

using namespace scheduler;

void test_priority_ordering() {
    ThreadSafePriorityQueue queue;

    Task t1; t1.id = "task1"; t1.priority = 1;
    Task t2; t2.id = "task2"; t2.priority = 10;
    Task t3; t3.id = "task3"; t3.priority = 5;

    queue.push(t1);
    queue.push(t2);
    queue.push(t3);

    assert(queue.size() == 3);

    auto popped1 = queue.pop();
    assert(popped1.has_value());
    assert(popped1->id == "task2"); // Priority 10 first

    auto popped2 = queue.pop();
    assert(popped2.has_value());
    assert(popped2->id == "task3"); // Priority 5 second

    auto popped3 = queue.pop();
    assert(popped3.has_value());
    assert(popped3->id == "task1"); // Priority 1 third

    assert(queue.empty());
    std::cout << "[PASSED] test_priority_ordering" << std::endl;
}

void test_concurrent_producers_consumers() {
    ThreadSafePriorityQueue queue;
    const int num_producers = 4;
    const int tasks_per_producer = 250;
    std::atomic<int> tasks_consumed{0};

    std::vector<std::thread> producers;
    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&queue, p, tasks_per_producer]() {
            for (int i = 0; i < tasks_per_producer; ++i) {
                Task t;
                t.id = "p" + std::to_string(p) + "_t" + std::to_string(i);
                t.priority = i % 10;
                queue.push(t);
            }
        });
    }

    std::vector<std::thread> consumers;
    for (int c = 0; c < 4; ++c) {
        consumers.emplace_back([&queue, &tasks_consumed]() {
            for (int i = 0; i < 250; ++i) {
                auto opt = queue.wait_for_pop(500);
                if (opt) {
                    tasks_consumed++;
                }
            }
        });
    }

    for (auto& t : producers) t.join();
    for (auto& t : consumers) t.join();

    assert(tasks_consumed.load() == num_producers * tasks_per_producer);
    std::cout << "[PASSED] test_concurrent_producers_consumers" << std::endl;
}

int main() {
    std::cout << "=== Running Priority Queue Tests ===" << std::endl;
    test_priority_ordering();
    test_concurrent_producers_consumers();
    std::cout << "All Priority Queue tests passed cleanly!" << std::endl;
    return 0;
}
