#include <iostream>
#include <cassert>
#include <thread>
#include "../consensus/common/work_stealing_deque.hpp"

using namespace scheduler;

void test_lifo_local_pop() {
    WorkStealingDeque deque;

    Task t1; t1.id = "t1";
    Task t2; t2.id = "t2";
    Task t3; t3.id = "t3";

    deque.push(t1);
    deque.push(t2);
    deque.push(t3);

    assert(deque.size() == 3);

    auto p1 = deque.pop();
    assert(p1.has_value() && p1->id == "t3");

    auto p2 = deque.pop();
    assert(p2.has_value() && p2->id == "t2");

    auto p3 = deque.pop();
    assert(p3.has_value() && p3->id == "t1");

    assert(deque.empty());
    std::cout << "[PASSED] test_lifo_local_pop" << std::endl;
}

void test_fifo_stealing() {
    WorkStealingDeque deque;

    Task t1; t1.id = "t1";
    Task t2; t2.id = "t2";
    Task t3; t3.id = "t3";

    deque.push(t1);
    deque.push(t2);
    deque.push(t3);

    // Foreign thread steals from head (FIFO)
    auto stolen1 = deque.steal();
    assert(stolen1.has_value() && stolen1->id == "t1");

    auto stolen2 = deque.steal();
    assert(stolen2.has_value() && stolen2->id == "t2");

    // Local thread pops from tail (LIFO)
    auto pop1 = deque.pop();
    assert(pop1.has_value() && pop1->id == "t3");

    assert(deque.empty());
    std::cout << "[PASSED] test_fifo_stealing" << std::endl;
}

int main() {
    std::cout << "=== Running Work-Stealing Deque Tests ===" << std::endl;
    test_lifo_local_pop();
    test_fifo_stealing();
    std::cout << "All Work-Stealing tests passed cleanly!" << std::endl;
    return 0;
}
