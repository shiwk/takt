#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "takt/http/http.hpp"
#include "takt/runner/runner.hpp"

namespace takt::runner {
namespace {

bool waitFor(const std::function<bool()>& predicate, int timeoutMs = 3000)
{
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate())
            return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return predicate();
}

Runner::Config configFor(std::uint16_t port)
{
    Runner::Config config;
    config.host = "127.0.0.1";
    config.port = port;
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    return config;
}

TEST(RunnerResilienceTest, RegistrationRetriesUntilControllerAccepts)
{
    std::atomic<int> registrations{0};
    http::HttpServer server(
        "127.0.0.1", 0,
        [&registrations](const http::Request& request) {
            if (request.target == "/v1/runners/register") {
                if (++registrations < 3)
                    return http::Response{503, "{}", "application/json"};
                return http::Response{200, "{}", "application/json"};
            }
            if (request.target.find("/lease") != std::string::npos)
                return http::Response{200, "{\"jobs\":[]}", "application/json"};
            return http::Response{404, "{}", "application/json"};
        });
    server.start();

    Runner runner(configFor(server.port()),
                  std::make_shared<FakeRuntime>());
    runner.start();
    EXPECT_TRUE(waitFor([&registrations] { return registrations >= 3; }));
    EXPECT_TRUE(runner.running());
    runner.stop();
    server.stop();
}

TEST(RunnerResilienceTest, EmptyHostUsesLoopback)
{
    std::atomic<int> registrations{0};
    http::HttpServer server(
        "", 0,
        [&registrations](const http::Request& request) {
            if (request.target == "/v1/runners/register") {
                ++registrations;
                return http::Response{200, "{}", "application/json"};
            }
            if (request.target.find("/lease") != std::string::npos)
                return http::Response{200, "{\"jobs\":[]}", "application/json"};
            return http::Response{404, "{}", "application/json"};
        });
    server.start();

    Runner::Config config;
    config.port = server.port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";

    Runner runner(config, std::make_shared<FakeRuntime>());
    runner.start();
    EXPECT_TRUE(waitFor([&registrations] { return registrations >= 1; }));
    runner.stop();
    server.stop();
}

TEST(RunnerResilienceTest, LeaseNotFoundTriggersReRegistration)
{
    std::atomic<int> registrations{0};
    std::atomic<int> leases{0};
    http::HttpServer server(
        "127.0.0.1", 0,
        [&registrations, &leases](const http::Request& request) {
            if (request.target == "/v1/runners/register") {
                ++registrations;
                return http::Response{200, "{}", "application/json"};
            }
            if (request.target.find("/lease") != std::string::npos) {
                if (++leases == 1)
                    return http::Response{404, "{}", "application/json"};
                return http::Response{200, "{\"jobs\":[]}", "application/json"};
            }
            return http::Response{404, "{}", "application/json"};
        });
    server.start();

    Runner runner(configFor(server.port()),
                  std::make_shared<FakeRuntime>());
    runner.start();
    EXPECT_TRUE(waitFor([&registrations] { return registrations >= 2; }));
    EXPECT_TRUE(leases.load() >= 1);
    runner.stop();
    server.stop();
}

} // namespace
} // namespace takt::runner