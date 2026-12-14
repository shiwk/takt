#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/runner/process_runtime.hpp"
#include "takt/runner/runner.hpp"

#ifndef TAKT_JOB_WORKER_PATH
#define TAKT_JOB_WORKER_PATH "takt_job_worker"
#endif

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
                           int maxAttempts = 0)
{
    agent::FlowNode node;
    node.id = id;
    node.agentId = "worker";
    node.inputUri = inputUri;
    node.maxAttempts = maxAttempts;
    return node;
}

class RunnerSlotsTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        controller::Controller::Config config;
        config.port = 0;
        config.maxConcurrency = 4;
        config.leaseSeconds = 2;
        config.tickMs = 20;
        config.maxAttempts = 2;
        config.retryBackoffMs = 20;
        config.maxBackoffMs = 100;

        controller_ = std::make_unique<controller::Controller>(config);
        controller_->start();
        client_ = std::make_unique<http::HttpClient>("127.0.0.1", controller_->port());
        probe_ = std::make_shared<runner::ConcurrencyProbe>();
    }

    void TearDown() override
    {
        if (runner_)
            runner_->stop();
        if (controller_)
            controller_->stop();
    }

    runner::Runner::Config runnerConfig(int slots) const
    {
        runner::Runner::Config config;
        config.id = "runner-slots";
        config.host = "127.0.0.1";
        config.port = controller_->port();
        config.slots = slots;
        config.leaseSeconds = 2;
        config.pollMs = 10;
        config.runtime = "fake";
        return config;
    }

    void startFakeRunner(int slots)
    {
        runner_ = std::make_unique<runner::Runner>(
            runnerConfig(slots), std::make_shared<runner::FakeRuntime>(probe_));
        runner_->start();
    }

    void startProcessRunner(int slots, const std::string& workerPath)
    {
        runner::ProcessRuntimeConfig runtimeConfig;
        runtimeConfig.executable = workerPath;
        runtimeConfig.pollMs = 10;
        runtimeConfig.terminateGraceMs = 500;
        runner_ = std::make_unique<runner::Runner>(
            runnerConfig(slots),
            std::make_shared<runner::ProcessRuntime>(runtimeConfig));
        runner_->start();
    }

    std::string submit(const agent::FlowSpec& spec)
    {
        return submit(spec, workerAgent());
    }

    std::string submit(const agent::FlowSpec& spec, const agent::AgentSpec& agent)
    {
        const std::string body = "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}";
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

    bool waitFor(const std::function<bool()>& predicate, int timeoutMs = 10000)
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

    std::shared_ptr<runner::ConcurrencyProbe> probe_;
    std::unique_ptr<controller::Controller> controller_;
    std::unique_ptr<http::HttpClient> client_;
    std::unique_ptr<runner::Runner> runner_;
};

} // namespace

TEST_F(RunnerSlotsTest, RunsSlotsJobsConcurrently)
{
    startFakeRunner(2);

    agent::FlowSpec spec;
    spec.name = "slots";
    spec.nodes = {
        workerNode("n1", "fake://sleep/400"),
        workerNode("n2", "fake://sleep/400"),
    };

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitForFlow(flowId, "succeeded"))
        << "final status: " << flowStatus(flowId);

    EXPECT_EQ(2, probe_->maxActive());
    EXPECT_EQ(0, runner_->activeJobs());

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(2u, jobs.size());
    for (const agent::Job& job : jobs) {
        EXPECT_EQ(agent::JobStatus::Succeeded, job.status);
        EXPECT_EQ(1, job.attempts);
    }
}

TEST_F(RunnerSlotsTest, ProcessRuntimeExecutesAJobInAChildProcess)
{
    startProcessRunner(1, TAKT_JOB_WORKER_PATH);

    agent::FlowSpec spec;
    spec.name = "process-ok";
    spec.nodes = {workerNode("only", "fake://ok")};

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitForFlow(flowId, "succeeded"))
        << "final status: " << flowStatus(flowId);

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(agent::JobStatus::Succeeded, jobs[0].status);
    EXPECT_EQ(1, jobs[0].attempts);
    EXPECT_NE(std::string::npos, jobs[0].resultUri.find("artifact://"));
}

TEST_F(RunnerSlotsTest, ProcessRuntimeReportsAChildJobFailure)
{
    startProcessRunner(1, TAKT_JOB_WORKER_PATH);

    agent::FlowSpec spec;
    spec.name = "process-fail";
    spec.nodes = {workerNode("only", "fake://fail", 1)};

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitForFlow(flowId, "failed"))
        << "final status: " << flowStatus(flowId);

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(agent::JobStatus::Failed, jobs[0].status);
    EXPECT_EQ("fake failure", jobs[0].error);
}

TEST(ProcessRuntimeTest, EnforcesPolicyWallSeconds)
{
    runner::ProcessRuntimeConfig config;
    config.executable = TAKT_JOB_WORKER_PATH;
    config.pollMs = 10;
    config.terminateGraceMs = 200;
    runner::ProcessRuntime runtime(config);

    agent::Job job;
    job.id = "job-wall";
    job.flowId = "flow-wall";
    job.nodeId = "node-wall";
    job.runtime = "fake";
    job.model = "model";
    job.inputUri = "fake://sleep/5000";
    job.policy.wallSeconds = 1;

    const auto started = std::chrono::steady_clock::now();
    const runner::RuntimeResult result = runtime.run(
        agent::taskEnvelopeFromJob(job), [] { return false; });
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);

    EXPECT_FALSE(result.success);
    EXPECT_NE(std::string::npos, result.error.find("wall clock exceeded"));
    EXPECT_LT(elapsed.count(), 4000);
}

TEST_F(RunnerSlotsTest, FlowPolicyWallSecondsStopsTheJob)
{
    startProcessRunner(1, TAKT_JOB_WORKER_PATH);

    agent::AgentSpec agent = workerAgent();
    agent.policy.wallSeconds = 1;

    agent::FlowSpec spec;
    spec.name = "process-wall";
    spec.nodes = {workerNode("only", "fake://sleep/5000", 1)};

    const auto started = std::chrono::steady_clock::now();
    const std::string flowId = submit(spec, agent);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitForFlow(flowId, "failed"))
        << "final status: " << flowStatus(flowId);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(agent::JobStatus::Failed, jobs[0].status);
    EXPECT_NE(std::string::npos, jobs[0].error.find("wall clock exceeded"));
    EXPECT_LT(elapsed.count(), 5000);
}

TEST_F(RunnerSlotsTest, StopTerminatesARunningWorkerProcess)
{
    startProcessRunner(1, TAKT_JOB_WORKER_PATH);

    agent::FlowSpec spec;
    spec.name = "process-stop";
    spec.nodes = {workerNode("only", "fake://sleep/5000")};

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitFor([&] { return runner_->activeJobs() == 1; }, 5000))
        << "worker process never started";

    const auto started = std::chrono::steady_clock::now();
    runner_->stop();
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);
    EXPECT_LT(elapsed.count(), 3000);
}

TEST_F(RunnerSlotsTest, MissingWorkerIsReportedWithoutCrashingTheRunner)
{
    startProcessRunner(1, "/nonexistent/takt_job_worker");

    agent::FlowSpec spec;
    spec.name = "missing-worker";
    spec.nodes = {workerNode("only", "fake://ok", 1)};

    const std::string flowId = submit(spec);
    ASSERT_FALSE(flowId.empty());
    ASSERT_TRUE(waitForFlow(flowId, "failed"))
        << "final status: " << flowStatus(flowId);

    const auto jobs = controller_->scheduler().listJobs(flowId);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(agent::JobStatus::Failed, jobs[0].status);
    EXPECT_NE(std::string::npos, jobs[0].error.find("cannot start job worker"));
}