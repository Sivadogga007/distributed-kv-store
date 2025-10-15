#include <iostream>
#include <cassert>
#include <thread>
#include <chrono>

#include "../net/core/event_loop.hpp"
#include "../net/common/socket_utils.hpp"

using namespace async_server;

void test_poll_reactor_init_and_stop() {
    int listen_fd = SocketUtils::create_listen_socket(28010, true);
    assert(listen_fd >= 0);

    PollReactor reactor(100);
    assert(reactor.init(listen_fd));

    std::thread reactor_thread([&reactor]() {
        reactor.run_loop();
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    reactor.stop();

    if (reactor_thread.joinable()) reactor_thread.join();
    close(listen_fd);

    std::cout << "[PASSED] test_poll_reactor_init_and_stop" << std::endl;
}

void test_epoll_reactor_init_and_stop() {
    int listen_fd = SocketUtils::create_listen_socket(28020, true);
    assert(listen_fd >= 0);

    EpollReactor reactor(100);
    assert(reactor.init(listen_fd));

    std::thread reactor_thread([&reactor]() {
        reactor.run_loop();
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    reactor.stop();

    if (reactor_thread.joinable()) reactor_thread.join();
    close(listen_fd);

    std::cout << "[PASSED] test_epoll_reactor_init_and_stop" << std::endl;
}

void test_io_uring_reactor_init_and_stop() {
    int listen_fd = SocketUtils::create_listen_socket(28030, true);
    assert(listen_fd >= 0);

    IOUringReactor reactor(100);
    assert(reactor.init(listen_fd));

    std::thread reactor_thread([&reactor]() {
        reactor.run_loop();
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    reactor.stop();

    if (reactor_thread.joinable()) reactor_thread.join();
    close(listen_fd);

    std::cout << "[PASSED] test_io_uring_reactor_init_and_stop" << std::endl;
}

int main() {
    std::cout << "=== Running Event Loop Tests ===" << std::endl;
    test_poll_reactor_init_and_stop();
    test_epoll_reactor_init_and_stop();
    test_io_uring_reactor_init_and_stop();
    std::cout << "All Event Loop tests passed cleanly!" << std::endl;
    return 0;
}
