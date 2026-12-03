#include <gtest/gtest.h>

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>

#include "takt/http/http.hpp"

namespace takt::http {
namespace {

AsyncHttpClient::Result get(AsyncHttpClient& client, const std::string& target)
{
    auto promise = std::make_shared<std::promise<AsyncHttpClient::Result>>();
    auto future = promise->get_future();
    client.get(target, [promise](AsyncHttpClient::Result result) {
        promise->set_value(std::move(result));
    });
    return future.get();
}

TEST(AsyncHttpTest, EmptyHostResolvesToLoopback)
{
    HttpServer server(
        "", 0,
        [](const Request&) {
            return Response{200, "{}", "application/json", true};
        });
    server.start();
    EXPECT_EQ(loopbackHost(), server.host());

    HttpClient client(loopbackHost(), server.port());
    const auto result = client.get("/v1/health");
    EXPECT_TRUE(result.ok) << result.error;
    EXPECT_EQ(200, result.status);
    server.stop();
}

TEST(AsyncHttpTest, KeepAliveClientHandlesRepeatedRequests)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{200, "{\"ok\":true}", "application/json", true};
        });
    server.start();

    boost::asio::io_context io;
    auto work = boost::asio::make_work_guard(io);
    std::thread thread([&io] { io.run(); });

    AsyncHttpClient client(io, "127.0.0.1", server.port(), 1000, true);
    const auto first = get(client, "/v1/health");
    const auto second = get(client, "/v1/health");
    EXPECT_TRUE(first.ok) << first.error;
    EXPECT_EQ(200, first.status);
    EXPECT_TRUE(second.ok) << second.error;
    EXPECT_EQ(200, second.status);

    client.stop();
    work.reset();
    thread.join();
    server.stop();
}

TEST(AsyncHttpTest, TimedOutRequestDoesNotPoisonNextRequest)
{
    ServerOptions options;
    options.handlerThreads = 2;
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request& request) {
            if (request.target == "/slow")
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
            return Response{200, "{}", "application/json", true};
        },
        options);
    server.start();

    boost::asio::io_context io;
    auto work = boost::asio::make_work_guard(io);
    std::thread thread([&io] { io.run(); });

    AsyncHttpClient client(io, "127.0.0.1", server.port(), 50, true);
    const auto slow = get(client, "/slow");
    EXPECT_FALSE(slow.ok);
    const auto fast = get(client, "/fast");
    EXPECT_TRUE(fast.ok) << fast.error;
    EXPECT_EQ(200, fast.status);

    client.stop();
    work.reset();
    thread.join();
    server.stop();
}

TEST(AsyncHttpTest, RequestTimesOut)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            return Response{200, "{}", "application/json", true};
        });
    server.start();

    boost::asio::io_context io;
    auto work = boost::asio::make_work_guard(io);
    std::thread thread([&io] { io.run(); });

    AsyncHttpClient client(io, "127.0.0.1", server.port(), 50, true);
    const auto result = get(client, "/v1/health");
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("timeout"));

    client.stop();
    work.reset();
    thread.join();
    server.stop();
}

} // namespace
} // namespace takt::http