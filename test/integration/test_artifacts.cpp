#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>

#include "capsule/agent.hpp"
#include "takt/agent/json.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#include "takt/runner/runner.hpp"

#ifndef TAKT_HAS_CAPSULE
#error "test_artifacts requires the Capsule adapter"
#endif

namespace {

using namespace takt;

class PromptRuntime final : public runner::Runtime {
public:
    PromptRuntime(std::string hostDir = "", std::string containerDir = "")
        : hostDir_(std::move(hostDir)), containerDir_(std::move(containerDir)) {}

    runner::RuntimeResult run(const agent::TaskEnvelope& job,
                             const AbortFn&) override
    {
        if (job.promptRef.rfind("file://", 0) != 0)
            return {false, {}, "prompt was not materialized"};
        lastPromptRef = job.promptRef;
        std::string path = job.promptRef.substr(7);
        if (!containerDir_.empty() && path.rfind(containerDir_ + "/", 0) == 0)
            path = hostDir_ + "/" + path.substr(containerDir_.size() + 1);
        std::ifstream input(path, std::ios::binary);
        if (!input)
            return {false, {}, "cannot read materialized prompt"};
        prompt = std::string((std::istreambuf_iterator<char>(input)),
                             std::istreambuf_iterator<char>());
        seen.store(true);
        return {true, "artifact://test/result", {}};
    }

    std::atomic<bool> seen{false};
    std::string prompt;
    std::string lastPromptRef;

private:
    std::string hostDir_;
    std::string containerDir_;
};

class SlowRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext& context) override
    {
        for (int i = 0; i < 25 && !context.isCancelled(); ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = "{\"output\":\"slow-done\"}";
        return result;
    }
};

class ArtifactIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        artifactDir_ = "/tmp/takt_artifact_integration_"
            + std::to_string(static_cast<long long>(getpid()));
        std::filesystem::remove_all(artifactDir_);

        controller::Controller::Config config;
        config.port = 0;
        config.leaseSeconds = 2;
        config.tickMs = 20;
        config.artifactDir = artifactDir_;
        controller_ = std::make_unique<controller::Controller>(config);
        controller_->start();
        client_ = std::make_unique<http::HttpClient>("127.0.0.1", controller_->port());
    }

    void TearDown() override
    {
        if (runner_)
            runner_->stop();
        if (controller_)
            controller_->stop();
        std::filesystem::remove_all(artifactDir_);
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

    std::string artifactDir_;
    std::unique_ptr<controller::Controller> controller_;
    std::unique_ptr<http::HttpClient> client_;
    std::unique_ptr<runner::Runner> runner_;
};

TEST_F(ArtifactIntegrationTest, StoresArtifactsThroughController)
{
    runner::ControllerArtifactStore store("127.0.0.1", controller_->port());
    capsule::sdk::Artifact artifact;
    artifact.key = "inputs/prompt.md";
    artifact.content_type = "text/markdown";
    artifact.data = "prompt-body";
    ASSERT_TRUE(store.put(artifact));

    capsule::sdk::Artifact loaded;
    ASSERT_TRUE(store.get(artifact.key, loaded));
    EXPECT_EQ("prompt-body", loaded.data);
    EXPECT_TRUE(store.exists(artifact.key));
}

TEST_F(ArtifactIntegrationTest, MaterializesArtifactPromptBeforeRuntime)
{
    runner::ControllerArtifactStore store("127.0.0.1", controller_->port());
    capsule::sdk::Artifact artifact;
    artifact.key = "inputs/energy.md";
    artifact.content_type = "text/markdown";
    artifact.data = "PROMPT";
    ASSERT_TRUE(store.put(artifact));

    const std::string promptDir = artifactDir_ + "/prompts";
    auto runtime = std::make_shared<PromptRuntime>(promptDir, "/takt-input");
    runner::Runner::Config config;
    config.id = "artifact-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "test";
    config.promptHostDir = promptDir;
    config.promptContainerDir = "/takt-input";
    runner_ = std::make_unique<runner::Runner>(config, runtime);
    runner_->start();

    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "test";
    agent.model = "model";
    agent.promptRef = "artifact://inputs/energy.md";

    agent::FlowNode node;
    node.id = "report";
    node.agentId = "worker";
    node.inputUri = "artifact://inputs/energy.md";

    agent::FlowSpec spec;
    spec.name = "artifact-prompt";
    spec.nodes = {node};

    const std::string body = "{\"flow\":" + agent::toJson(spec)
        + ",\"agents\":[" + agent::toJson(agent) + "]}";
    const auto submitted = client_->post("/v1/flows", body);
    ASSERT_TRUE(submitted.ok) << submitted.error;
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    ASSERT_TRUE(waitFor([this, &flowId] {
        return flowStatus(flowId) == "succeeded";
    })) << flowStatus(flowId);
    EXPECT_TRUE(runtime->seen.load());
    EXPECT_EQ("PROMPT", runtime->prompt);
    EXPECT_EQ(0u, runtime->lastPromptRef.rfind("file:///takt-input/", 0));
}

TEST_F(ArtifactIntegrationTest, RejectsAnInputWhoseDigestDoesNotMatch)
{
    runner::ControllerArtifactStore store("127.0.0.1", controller_->port());
    capsule::sdk::Artifact artifact;
    artifact.key = "inputs/data.json";
    artifact.content_type = "application/json";
    artifact.data = "DATA";
    ASSERT_TRUE(store.put(artifact));

    const std::string promptDir = artifactDir_ + "/prompts";
    auto probe = std::make_shared<runner::ConcurrencyProbe>();
    runner::Runner::Config config;
    config.id = "digest-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::FakeRuntime>(probe));
    runner_->start();

    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "model";

    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.inputs["source"] = agent::FlowInputRef{
        "artifact://inputs/data.json", "", "", "wrong-digest"};

    agent::FlowSpec spec;
    spec.name = "digest-mismatch";
    spec.nodes = {node};

    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    ASSERT_TRUE(waitFor([this, &flowId] {
        return flowStatus(flowId) == "failed";
    })) << flowStatus(flowId);
    EXPECT_EQ(0, probe->maxActive());

    const auto flow = client_->get("/v1/flows/" + flowId);
    ASSERT_TRUE(flow.ok) << flow.error;
    EXPECT_NE(std::string::npos, flow.body.find("input hash mismatch"));
}

TEST_F(ArtifactIntegrationTest, SlowJobRenewsLeaseAndUsesWorkBudget)
{
    controller_->stop();
    artifactDir_ = "/tmp/takt_artifact_renew_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(artifactDir_);
    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 1;
    config.tickMs = 20;
    config.artifactDir = artifactDir_;
    controller_ = std::make_unique<controller::Controller>(config);
    controller_->start();
    client_ = std::make_unique<http::HttpClient>("127.0.0.1", controller_->port());

    auto artifacts = std::make_shared<runner::ControllerArtifactStore>(
        "127.0.0.1", controller_->port());
    auto runtime = std::make_shared<runner::CapsuleRuntime>(
        std::make_shared<SlowRuntime>(), artifacts);

    runner::Runner::Config runnerConfig;
    runnerConfig.id = "slow-runner";
    runnerConfig.host = "127.0.0.1";
    runnerConfig.port = controller_->port();
    runnerConfig.slots = 1;
    runnerConfig.leaseSeconds = 1;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runner_ = std::make_unique<runner::Runner>(runnerConfig, runtime);
    runner_->start();

    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "capsule";
    agent.model = "model";
    agent.policy.wallSeconds = 9;

    agent::FlowNode node;
    node.id = "slow";
    node.agentId = "worker";
    agent::FlowSpec spec;
    spec.name = "slow";
    spec.nodes = {node};

    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    ASSERT_TRUE(waitFor([this, &flowId] {
        return flowStatus(flowId) == "succeeded";
    }, 12000)) << flowStatus(flowId);
}

} // namespace