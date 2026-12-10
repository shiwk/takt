#include <gtest/gtest.h>

#include <rapidjson/document.h>

#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/runner/runner.hpp"

namespace {

using namespace takt;

agent::AgentSpec workerAgent()
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";
    return worker;
}

agent::FlowNode workerNode(const std::string& id,
                           const std::string& inputUri,
                           std::vector<std::string> dependsOn = {})
{
    agent::FlowNode node;
    node.id = id;
    node.agentId = "worker";
    node.dependsOn = std::move(dependsOn);
    node.inputUri = inputUri;
    return node;
}

class TwoRunnerTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        controller::Controller::Config config;
        config.port = 0;
        config.maxConcurrency = 1;
        config.leaseSeconds = 1;
        config.tickMs = 20;
        config.maxAttempts = 3;
        config.retryBackoffMs = 10;
        config.maxBackoffMs = 100;

        controller_ = std::make_unique<controller::Controller>(config);
        controller_->start();
        client_ = std::make_unique<http::HttpClient>("127.0.0.1", controller_->port());
        probe_ = std::make_shared<runner::ConcurrencyProbe>();
    }

    void TearDown() override
    {
        stopRunnerA();
        stopRunnerB();
        if (controller_)
            controller_->stop();
    }

    runner::Runner::Config runnerConfig(const std::string& id) const
    {
        runner::Runner::Config config;
        config.id = id;
        config.host = "127.0.0.1";
        config.port = controller_->port();
        config.slots = 2;
        config.leaseSeconds = 1;
        config.pollMs = 10;
        config.runtime = "fake";
        return config;
    }

    void startRunnerA()
    {
        runnerA_ = std::make_unique<runner::Runner>(
            runnerConfig("runner-a"),
            std::make_shared<runner::FakeRuntime>(probe_));
        runnerA_->start();
    }

    void startRunnerB()
    {
        runnerB_ = std::make_unique<runner::Runner>(
            runnerConfig("runner-b"),
            std::make_shared<runner::FakeRuntime>(probe_));
        runnerB_->start();
    }

    void stopRunnerA()
    {
        if (runnerA_) {
            runnerA_->stop();
            runnerA_.reset();
        }
    }

    void stopRunnerB()
    {
        if (runnerB_) {
            runnerB_->stop();
            runnerB_.reset();
        }
    }

    std::string submit(const agent::FlowSpec& spec)
    {
        const std::string body = "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(workerAgent()) + "]}";
        const auto result = client_->post("/v1/flows", body);
        EXPECT_TRUE(result.ok) << result.error;
        EXPECT_EQ(201, result.status) << result.body;
        if (!result.ok || result.status != 201)
            return {};

        const auto document = agent::parseJsonObject(result.body);
        const auto id = document.FindMember("id");
        if (id == document.MemberEnd() || !id->value.IsString())
            return {};
        return id->value.GetString();
    }

    std::string flowStatus(const std::string& flowId)
    {
        const auto result = client_->get("/v1/flows/" + flowId);
        if (!result.ok || result.status != 200)
            return "unavailable";
        try {
            const auto document = agent::parseJsonObject(result.body);
            return document["flow"]["status"].GetString();
        } catch (const std::exception&) {
            return "unparseable";
        }
    }

    bool waitFor(const std::function<bool()>& predicate, int timeoutMs = 20000)
    {
        const auto deadline = std::chrono::steady_clock::now()
            + std::chrono::milliseconds(timeoutMs);
        while (std::chrono::steady_clock::now() < deadline) {
            if (predicate())
                return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return predicate();
    }

    bool waitForFlow(const std::string& flowId, const std::string& status)
    {
        return waitFor([&] { return flowStatus(flowId) == status; });
    }

    std::size_t eventCount(const std::string& flowId, const std::string& type)
    {
        std::size_t count = 0;
        for (const agent::Event& event : controller_->scheduler().listEvents(flowId)) {
            if (event.type == type)
                ++count;
        }
        return count;
    }

    std::shared_ptr<runner::ConcurrencyProbe> probe_;
    std::unique_ptr<controller::Controller> controller_;
    std::unique_ptr<http::HttpClient> client_;
    std::unique_ptr<runner::Runner> runnerA_;
    std::unique_ptr<runner::Runner> runnerB_;
};

} // namespace

TEST_F(TwoRunnerTest, RegisteredRunnerAdvertisesItsRuntime)
{
    runner::Runner::Config config = runnerConfig("runner-runtime");
    config.runtime = "fake-custom";
    runner::Runner runner(config, std::make_shared<runner::FakeRuntime>());
    runner.start();

    const auto runners = controller_->store().listRunners();
    ASSERT_EQ(1u, runners.size());
    EXPECT_EQ("fake-custom", runners[0].runtime);

    runner.stop();
}

TEST_F(TwoRunnerTest, GlobalCapHoldsAcrossTwoRunners)
{
    startRunnerA();
    startRunnerB();

    agent::FlowSpec spec;
    spec.name = "cap";
    spec.nodes = {
        workerNode("n1", "fake://sleep/150"),
        workerNode("n2", "fake://sleep/150"),
        workerNode("n3", "fake://sleep/150"),
        workerNode("n4", "fake://sleep/150"),
    };

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitForFlow(flowId, "succeeded"))
        << "final status: " << flowStatus(flowId);

    EXPECT_EQ(1, probe_->maxActive());

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(4u, jobs.size());
    for (const agent::Job& job : jobs) {
        EXPECT_EQ(agent::JobStatus::Succeeded, job.status);
        EXPECT_EQ(1, job.attempts);
    }

    EXPECT_EQ(4u, eventCount(flowId, "job.started"));
    EXPECT_EQ(4u, eventCount(flowId, "job.succeeded"));
    EXPECT_EQ(1u, eventCount(flowId, "flow.succeeded"));
}

TEST_F(TwoRunnerTest, SecondRunnerTakesOverAfterTheFirstStops)
{
    startRunnerA();

    agent::FlowSpec spec;
    spec.name = "takeover";
    spec.nodes = {workerNode("only", "fake://sleep/1500")};

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitFor([&] { return probe_->active() >= 1; }, 5000))
        << "runner-a never started the fake job";

    // Start the second runner while the first holds the lease, then simulate a
    // crash by stopping the first runner. Its heartbeat stops and the
    // controller must reclaim the job after the lease deadline.
    startRunnerB();
    stopRunnerA();

    ASSERT_TRUE(waitForFlow(flowId, "succeeded"))
        << "final status: " << flowStatus(flowId);

    EXPECT_EQ(1, probe_->maxActive());

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(agent::JobStatus::Succeeded, jobs[0].status);
    EXPECT_GE(jobs[0].attempts, 2);

    EXPECT_GE(eventCount(flowId, "job.started"), 2u);
    EXPECT_GE(eventCount(flowId, "job.lease_expired"), 1u);
    EXPECT_EQ(1u, eventCount(flowId, "job.succeeded"));
    EXPECT_EQ(1u, eventCount(flowId, "flow.succeeded"));

    // A completion from the crashed owner must lose to the new owner.
    const auto stale = client_->post(
        "/v1/jobs/" + jobs[0].id + "/complete",
        "{\"runner_id\":\"runner-a\",\"lease_id\":\"stale-lease\",\"success\":true,"
        "\"result_uri\":\"artifact://stale\",\"error\":\"\"}");
    ASSERT_TRUE(stale.ok) << stale.error;
    EXPECT_EQ(409, stale.status) << stale.body;
}