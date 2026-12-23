#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "takt/agent/json.hpp"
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


class CountingRuntime final : public Runtime {
public:
    RuntimeResult run(const agent::TaskEnvelope&, const AbortFn&) override
    {
        runs.fetch_add(1);
        RuntimeResult result{true, "artifact://jobs/job-race/result", {}};
        result.usage.present = true;
        result.usage.source = "offline-runtime";
        result.usage.eventId = "usage-job-race";
        result.usage.model = "sim-model";
        result.usage.unit = "tokens";
        result.usage.measure = "measured";
        result.usage.hasTotal = true;
        result.usage.total = 10;
        return result;
    }
    std::atomic<int> runs{0};
};

class ScriptedCompletionServer {
public:
    enum class Mode { LeaseLostDuringRetry, LostResponse, ReceiptMismatch,
                      ReceiptContentMismatch, ReceiptQueryFails,
                      LegacyAcceptedOnly, DelayedUsage };
    explicit ScriptedCompletionServer(Mode mode) : mode_(mode)
    {
        started_ = std::chrono::steady_clock::now();
        listener_ = ::socket(AF_INET, SOCK_STREAM, 0);
        int reuse = 1;
        ::setsockopt(listener_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = 0;
        ::bind(listener_, reinterpret_cast<sockaddr*>(&address), sizeof(address));
        socklen_t length = sizeof(address);
        ::getsockname(listener_, reinterpret_cast<sockaddr*>(&address), &length);
        port_ = ntohs(address.sin_port);
        ::listen(listener_, 16);
        accept_ = std::thread([this] { acceptLoop(); });
    }

    ~ScriptedCompletionServer()
    {
        stop_.store(true);
        if (accept_.joinable())
            accept_.join();
        ::close(listener_);
        std::lock_guard<std::mutex> lock(threadsMutex_);
        for (auto& worker : threads_) {
            if (worker.joinable())
                worker.join();
        }
    }

    std::uint16_t port() const { return port_; }
    int completeCount() const { return completeCount_.load(); }
    int receiptCount() const { return receiptCount_.load(); }
    int heartbeatCount() const { return heartbeatCount_.load(); }
    int usageCount() const { return usageCount_.load(); }
    long long completeArrivalMs() const { return completeArrivalMs_.load(); }
    long long usageResponseMs() const { return usageResponseMs_.load(); }

private:
    void acceptLoop()
    {
        while (!stop_.load()) {
            fd_set readSet;
            FD_ZERO(&readSet);
            FD_SET(listener_, &readSet);
            timeval timeout{0, 100000};
            if (::select(listener_ + 1, &readSet, nullptr, nullptr, &timeout) <= 0)
                continue;
            const int client = ::accept(listener_, nullptr, nullptr);
            if (client < 0)
                continue;
            std::lock_guard<std::mutex> lock(threadsMutex_);
            threads_.emplace_back([this, client] {
                handle(client);
                ::close(client);
            });
        }
    }

    static void respond(int client, int status, const std::string& body)
    {
        const std::string header =
            "HTTP/1.1 " + std::to_string(status) + " OK\r\n"
            "Content-Type: application/json\r\nContent-Length: "
            + std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n";
        const std::string response = header + body;
        ::send(client, response.data(), response.size(), 0);
    }

    std::string leaseBody()
    {
        if (leased_.exchange(true))
            return "{\"jobs\":[],\"waiting\":[]}";
        agent::Job job;
        job.id = "job-race";
        job.flowId = "flow-race";
        job.nodeId = "root";
        job.runtime = "fake";
        job.model = "model";
        job.status = agent::JobStatus::Running;
        job.leaseOwner = "r1";
        job.leaseId = "lease-1";
        job.leaseExpiresAtMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count()
            + 30000;
        job.inputUri = "fake://ok";
        return "{\"jobs\":[" + agent::toJson(job) + "],\"waiting\":[]}";
    }

    void handle(int client)
    {
        char buffer[8192];
        const ssize_t got = ::recv(client, buffer, sizeof(buffer), 0);
        if (got <= 0)
            return;
        const std::string request(buffer, static_cast<std::size_t>(got));
        const std::size_t firstSpace = request.find(' ');
        const std::size_t secondSpace = request.find(' ', firstSpace + 1);
        if (firstSpace == std::string::npos)
            return;
        const std::string method = request.substr(0, firstSpace);
        const std::string path = request.substr(
            firstSpace + 1,
            secondSpace == std::string::npos ? std::string::npos
                                             : secondSpace - firstSpace - 1);

        if (method == "POST" && path == "/v1/runners/register") {
            respond(client, 200, "{}");
            return;
        }
        if (method == "POST" && path == "/v1/runners/r1/lease") {
            respond(client, 200, leaseBody());
            return;
        }
        if (method == "POST" && path == "/v1/jobs/job-race/usage") {
            usageCount_.fetch_add(1);
            if (mode_ == Mode::DelayedUsage) {
                std::this_thread::sleep_for(std::chrono::milliseconds(3000));
                usageResponseMs_.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - started_).count());
                respond(client, 503, "{}");
                return;
            }
            respond(client, 200, "{\"accepted\":true,\"result\":\"recorded\"}");
            return;
        }
        if (method == "POST" && path == "/v1/jobs/job-race/heartbeat") {
            const int count = heartbeatCount_.fetch_add(1) + 1;
            bool observedComplete = false;
            {
                std::lock_guard<std::mutex> lock(stateMutex_);
                observedComplete = completeSeen_;
            }
            if (mode_ == Mode::LeaseLostDuringRetry && observedComplete) {
                respond(client, 409, "{\"error\":\"lease is no longer valid\"}");
                return;
            }
            const long long expiry =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count()
                + 30000;
            respond(client, 200,
                    "{\"accepted\":true,\"lease_id\":\"lease-1\","
                    "\"lease_expires_at_ms\":" + std::to_string(expiry)
                        + ",\"renew_seq\":" + std::to_string(count) + "}");
            return;
        }
        if (method == "POST" && path == "/v1/jobs/job-race/complete") {
            completeCount_.fetch_add(1);
            completeArrivalMs_.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - started_).count());
            {
                std::lock_guard<std::mutex> lock(stateMutex_);
                completeSeen_ = true;
            }
            if (mode_ == Mode::DelayedUsage) {
                const std::string expectedUri = "artifact://jobs/job-race/result";
                const std::string expectedDigest = agent::completionRequestDigest(
                    "job-race", "lease-1", "r1", true, expectedUri, "", -1, {}, "");
                respond(client, 200,
                        "{\"accepted\":true,\"job_id\":\"job-race\","
                        "\"lease_id\":\"lease-1\",\"decision\":\"accepted\","
                        "\"status\":\"succeeded\",\"result_uri\":\""
                        + expectedUri + "\",\"completion_digest\":\""
                        + expectedDigest + "\"}");
            } else if (mode_ == Mode::LeaseLostDuringRetry) {
                respond(client, 503, "{}");
            } else if (mode_ == Mode::LostResponse) {
                respond(client, 503, "{}");
            } else if (mode_ == Mode::LegacyAcceptedOnly) {
                respond(client, 200, "{\"accepted\":true}");
            } else {
                respond(client, 409, "{\"accepted\":false}");
            }
            return;
        }
        if (method == "GET" && path.rfind("/v1/jobs/job-race/receipt", 0) == 0) {
            receiptCount_.fetch_add(1);
            const std::string expectedUri = "artifact://jobs/job-race/result";
            const std::string expectedDigest = agent::completionRequestDigest(
                "job-race", "lease-1", "r1", true, expectedUri, "", -1, {}, "");
            if (mode_ == Mode::LostResponse || mode_ == Mode::LeaseLostDuringRetry
                || mode_ == Mode::LegacyAcceptedOnly) {
                respond(client, 200,
                        "{\"job_id\":\"job-race\",\"lease_id\":\"lease-1\","
                        "\"decision\":\"accepted\",\"status\":\"succeeded\","
                        "\"result_uri\":\"" + expectedUri
                        + "\",\"completion_digest\":\"" + expectedDigest + "\"}");
            } else if (mode_ == Mode::ReceiptMismatch) {
                respond(client, 200,
                        "{\"job_id\":\"job-other\",\"lease_id\":\"lease-1\","
                        "\"decision\":\"accepted\",\"status\":\"succeeded\","
                        "\"result_uri\":\"" + expectedUri
                        + "\",\"completion_digest\":\"" + expectedDigest + "\"}");
            } else if (mode_ == Mode::ReceiptContentMismatch) {
                const std::string otherUri = "artifact://different";
                const std::string otherDigest = agent::completionRequestDigest(
                    "job-race", "lease-1", "r1", true, otherUri, "", -1, {}, "");
                respond(client, 200,
                        "{\"job_id\":\"job-race\",\"lease_id\":\"lease-1\","
                        "\"decision\":\"accepted\",\"status\":\"succeeded\","
                        "\"result_uri\":\"artifact://different\","
                        "\"completion_digest\":\"" + otherDigest + "\"}");
            } else {
                respond(client, 503, "{}");
            }
            return;
        }
        respond(client, 404, "{}");
    }

    Mode mode_;
    int listener_ = -1;
    std::uint16_t port_ = 0;
    std::atomic<bool> stop_{false};
    std::thread accept_;
    std::mutex threadsMutex_;
    std::vector<std::thread> threads_;
    std::atomic<bool> leased_{false};
    std::atomic<int> completeCount_{0};
    std::atomic<int> receiptCount_{0};
    std::atomic<int> heartbeatCount_{0};
    std::atomic<int> usageCount_{0};
    std::atomic<long long> completeArrivalMs_{0};
    std::atomic<long long> usageResponseMs_{0};
    std::chrono::steady_clock::time_point started_;
    std::mutex stateMutex_;
    bool completeSeen_ = false;
};

Runner::Config completionConfig(std::uint16_t port)
{
    Runner::Config config;
    config.id = "r1";
    config.host = "127.0.0.1";
    config.port = port;
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    return config;
}

TEST(RunnerResilienceTest, Heartbeat409DuringCompleteRetryStillReconcilesReceipt)
{
    ScriptedCompletionServer server(
        ScriptedCompletionServer::Mode::LeaseLostDuringRetry);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner::Config config = completionConfig(server.port());
    config.leaseSeconds = 1;
    Runner runner(config, runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 7000));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_GE(server.completeCount(), 2);
    EXPECT_GE(server.heartbeatCount(), 1);
    EXPECT_GE(server.receiptCount(), 1);
    EXPECT_EQ("accepted", runner.completionOutcome("job-race"));
    runner.stop();
}

TEST(RunnerResilienceTest, LostCompleteResponseQueriesReceiptWithoutRerun)
{
    ScriptedCompletionServer server(ScriptedCompletionServer::Mode::LostResponse);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner runner(completionConfig(server.port()), runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 9000));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(6, server.completeCount());
    EXPECT_EQ(1, server.receiptCount());
    EXPECT_EQ(1, server.usageCount());
    EXPECT_EQ("accepted", runner.completionOutcome("job-race"));
    runner.stop();
}

TEST(RunnerResilienceTest, MismatchedReceiptStopsWithoutRerun)
{
    ScriptedCompletionServer server(ScriptedCompletionServer::Mode::ReceiptMismatch);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner runner(completionConfig(server.port()), runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 4000));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(1, server.completeCount());
    EXPECT_EQ(1, server.receiptCount());
    EXPECT_EQ("conflict", runner.completionOutcome("job-race"));
    runner.stop();
}

TEST(RunnerResilienceTest, LegacyAcceptedResponseQueriesReceipt)
{
    ScriptedCompletionServer server(
        ScriptedCompletionServer::Mode::LegacyAcceptedOnly);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner runner(completionConfig(server.port()), runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 4000));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(1, server.completeCount());
    EXPECT_EQ(1, server.receiptCount());
    EXPECT_EQ("accepted", runner.completionOutcome("job-race"));
    runner.stop();
}

TEST(RunnerResilienceTest, DelayedUsageEndpointDoesNotBlockCompletionOrStop)
{
    ScriptedCompletionServer server(
        ScriptedCompletionServer::Mode::DelayedUsage);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner runner(completionConfig(server.port()), runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 2500));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(1, server.completeCount());
    EXPECT_LT(server.completeArrivalMs(), 1000);
    EXPECT_TRUE(server.usageResponseMs() == 0
                || server.completeArrivalMs() < server.usageResponseMs());
    EXPECT_EQ("accepted", runner.completionOutcome("job-race"));
    const auto stopStarted = std::chrono::steady_clock::now();
    runner.stop();
    const auto stopMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - stopStarted).count();
    EXPECT_LT(stopMs, 500);
}

TEST(RunnerResilienceTest, ReceiptContentMismatchReportsConflict)
{
    ScriptedCompletionServer server(
        ScriptedCompletionServer::Mode::ReceiptContentMismatch);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner runner(completionConfig(server.port()), runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 4000));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(1, server.completeCount());
    EXPECT_EQ(1, server.receiptCount());
    EXPECT_EQ("conflict", runner.completionOutcome("job-race"));
    runner.stop();
}

TEST(RunnerResilienceTest, ReceiptQueryFailureRetriesThenStopsWithoutRerun)
{
    ScriptedCompletionServer server(ScriptedCompletionServer::Mode::ReceiptQueryFails);
    auto runtime = std::make_shared<CountingRuntime>();
    Runner runner(completionConfig(server.port()), runtime);
    runner.start();
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1 && runner.activeJobs() == 0;
    }, 9000));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(1, server.completeCount());
    EXPECT_EQ(6, server.receiptCount());
    EXPECT_EQ("unknown", runner.completionOutcome("job-race"));
    runner.stop();
}

} // namespace
} // namespace takt::runner