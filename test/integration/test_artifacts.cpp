#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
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
#include "takt/client.hpp"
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
        if (!input && !hostDir_.empty()) {
            // Materialized prompts live in a per-attempt directory now.
            const std::string wanted =
                std::filesystem::path(path).filename().string();
            std::error_code ignored;
            for (const auto& entry : std::filesystem::recursive_directory_iterator(
                     hostDir_, ignored)) {
                if (entry.is_regular_file()
                    && entry.path().filename().string() == wanted) {
                    input.open(entry.path(), std::ios::binary);
                    break;
                }
            }
        }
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

class PendingCleanupRuntime final : public runner::Runtime {
public:
    runner::RuntimeResult run(const agent::TaskEnvelope&, const AbortFn&) override
    {
        ++runs;
        runner::RuntimeResult result{false, {}, "cleanup_pending: release failed"};
        result.cleanupPending = true;
        return result;
    }
    std::atomic<int> runs{0};
};

class ScopedPath final {
public:
    explicit ScopedPath(const std::string& value) : old_(std::getenv("PATH")) {
        ::setenv("PATH", value.c_str(), 1);
    }
    ~ScopedPath() {
        if (old_.has_value())
            ::setenv("PATH", old_->c_str(), 1);
        else
            ::unsetenv("PATH");
    }
private:
    std::optional<std::string> old_;
};

std::string writeFakeDocker(const std::string& binDir)
{
    std::filesystem::create_directories(binDir);
    const std::string script = binDir + "/docker";
    {
        std::ofstream out(script, std::ios::binary | std::ios::trunc);
        out << "#!/bin/sh\n"
               "echo \"$@\" >> \"$DOCKER_LOG\"\n"
               "if [ -f \"$DOCKER_FAIL\" ]; then exit 1; fi\n"
               "exit 0\n";
    }
    std::filesystem::permissions(
        script, std::filesystem::perms::owner_all, std::filesystem::perm_options::add);
    return script;
}

class FixedWorkerRuntime final : public capsule::sdk::AgentRuntime {
public:
    explicit FixedWorkerRuntime(std::string output) : output_(std::move(output)) {}
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        runs.fetch_add(1);
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = output_;
        return result;
    }
    std::string output_;
    std::atomic<int> runs{0};
};

class SlowSuccessRuntime final : public runner::Runtime {
public:
    explicit SlowSuccessRuntime(int delayMs)
        : delayMs_(delayMs), probe_(std::make_shared<runner::ConcurrencyProbe>()) {}
    runner::RuntimeResult run(const agent::TaskEnvelope&, const AbortFn& aborted) override
    {
        probe_->enter();
        runs.fetch_add(1);
        for (int elapsed = 0; elapsed < delayMs_ && !(aborted && aborted());
             elapsed += 10) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        probe_->leave();
        return {true, "capsule://result", {}};
    }
    int delayMs_;
    std::atomic<int> runs{0};
    std::shared_ptr<runner::ConcurrencyProbe> probe_;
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

TEST_F(ArtifactIntegrationTest, ReconcilesStructuredCleanupMarkersOnStart)
{
    const std::string promptDir = artifactDir_ + "/prompts";
    const std::string pendingDir = promptDir + "/cleanup-pending";
    std::filesystem::create_directories(pendingDir);
    const std::string marker = "/tmp/takt_cleanup_ran_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove(marker);
    auto writeMarker = [&](const std::string& name, const std::string& body) {
        std::ofstream out(pendingDir + "/" + name,
                          std::ios::binary | std::ios::trunc);
        out << body;
    };
    writeMarker("foreign.json",
        "{\"type\":\"docker_container\",\"runner_id\":\"other\","
        "\"attempt_id\":\"a\",\"container\":\"takt-foreign\"}");
    writeMarker("invalid.json",
        "{\"type\":\"docker_container\",\"runner_id\":\"cleanup-runner\","
        "\"attempt_id\":\"b\",\"container\":\"bad;touch " + marker + "\"}");
    writeMarker("malformed.json", "not-json");

    runner::Runner::Config config;
    config.id = "cleanup-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::FakeRuntime>());
    runner_->start();

    EXPECT_FALSE(std::filesystem::exists(marker));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/foreign.json"));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/invalid.json"));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/malformed.json"));
}


TEST_F(ArtifactIntegrationTest, RefusesToStartWhenCleanupRegistrationFails)
{
    const std::string promptDir = artifactDir_ + "/reg-prompts";
    std::filesystem::create_directories(promptDir);
    {
        std::ofstream file(promptDir + "/cleanup-pending",
                           std::ios::binary | std::ios::trunc);
        file << "not-a-directory";
    }
    auto probe = std::make_shared<runner::ConcurrencyProbe>();
    runner::Runner::Config config;
    config.id = "registration-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    config.cleanupBackend = "docker_container";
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
    node.inputUri = "fake://ok";
    node.maxAttempts = 1;
    agent::FlowSpec spec;
    spec.name = "registration-fails";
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
    ASSERT_TRUE(flow.ok);
    EXPECT_NE(std::string::npos, flow.body.find("cleanup registration failed"));
}

TEST_F(ArtifactIntegrationTest, HoldsSlotUntilPendingCleanupIsConfirmed)
{
    const std::string promptDir = artifactDir_ + "/pending-prompts";
    const std::string binDir = artifactDir_ + "/pending-bin";
    const std::string logPath = artifactDir_ + "/docker-calls.log";
    const std::string failPath = artifactDir_ + "/docker-fail";
    {
        std::ofstream fail(failPath, std::ios::trunc);
        fail << "1";
    }
    writeFakeDocker(binDir);
    ::setenv("DOCKER_LOG", logPath.c_str(), 1);
    ::setenv("DOCKER_FAIL", failPath.c_str(), 1);
    ScopedPath pathGuard(binDir + ":" + std::getenv("PATH"));

    auto runtime = std::make_shared<PendingCleanupRuntime>();
    runner::Runner::Config config;
    config.id = "pending-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    config.cleanupBackend = "docker_container";
    runner_ = std::make_unique<runner::Runner>(config, runtime);
    runner_->start();

    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "model";
    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.inputUri = "fake://ok";
    node.maxAttempts = 1;
    agent::FlowSpec spec;
    spec.name = "pending-cleanup";
    spec.nodes = {node};
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    const std::string pendingDir = promptDir + "/cleanup-pending";
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1
            && std::filesystem::is_directory(pendingDir);
    }));
    // Cleanup keeps failing: the marker remains and the slot stays occupied.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    EXPECT_EQ(1, runtime->runs.load());
    EXPECT_EQ(1, runner_->activeJobs());
    EXPECT_NE("failed", flowStatus(flowId));
    std::size_t markers = 0;
    for (const auto& entry : std::filesystem::directory_iterator(pendingDir)) {
        if (entry.path().extension() == ".json")
            ++markers;
    }
    EXPECT_EQ(1u, markers);

    std::filesystem::remove(failPath);
    ASSERT_TRUE(waitFor([&] {
        return runtime->runs.load() == 1
            && flowStatus(flowId) == "failed"
            && runner_->activeJobs() == 0;
    }, 5000)) << flowStatus(flowId);
    markers = 0;
    for (const auto& entry : std::filesystem::directory_iterator(pendingDir)) {
        if (entry.path().extension() == ".json")
            ++markers;
    }
    EXPECT_EQ(0u, markers);
    runner_->stop();
    runner_.reset();

    // Restart with no pending marker must not replay the cleanup.
    {
        std::ofstream clear(logPath, std::ios::trunc);
    }
    runner_ = std::make_unique<runner::Runner>(config, runtime);
    runner_->start();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    std::ifstream log(logPath);
    const std::string calls((std::istreambuf_iterator<char>(log)),
                            std::istreambuf_iterator<char>());
    EXPECT_TRUE(calls.empty()) << calls;
}

TEST_F(ArtifactIntegrationTest, ReconcilesOnlyVerifiedCleanupMarkersOnRestart)
{
    const std::string promptDir = artifactDir_ + "/reconcile-prompts";
    const std::string pendingDir = promptDir + "/cleanup-pending";
    std::filesystem::create_directories(pendingDir);
    const std::string binDir = artifactDir_ + "/reconcile-bin";
    const std::string logPath = artifactDir_ + "/reconcile-docker.log";
    const std::string failPath = artifactDir_ + "/reconcile-fail";
    {
        std::ofstream fail(failPath, std::ios::trunc);
        fail << "1";
    }
    writeFakeDocker(binDir);
    ::setenv("DOCKER_LOG", logPath.c_str(), 1);
    ::setenv("DOCKER_FAIL", failPath.c_str(), 1);
    ScopedPath pathGuard(binDir + ":" + std::getenv("PATH"));

    auto writeMarker = [&](const std::string& filename, const std::string& attempt,
                           const std::string& container) {
        std::ofstream out(pendingDir + "/" + filename, std::ios::binary | std::ios::trunc);
        out << "{\"type\":\"docker_container\",\"runner_id\":\"reconcile-runner\","
               "\"attempt_id\":\"" << attempt << "\",\"container\":\"" << container << "\"}";
    };
    writeMarker("job-a-lease-a.json", "job-a-lease-a", "takt-job-a-lease-a");
    writeMarker("job-b-lease-b.json", "job-b-lease-b", "takt-other");
    writeMarker("wrong-file.json", "job-c-lease-c", "takt-job-c-lease-c");

    runner::Runner::Config config;
    config.id = "reconcile-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    config.cleanupBackend = "docker_container";

    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::FakeRuntime>());
    runner_->start();
    ASSERT_TRUE(waitFor([&] {
        std::ifstream log(logPath);
        const std::string calls((std::istreambuf_iterator<char>(log)),
                                std::istreambuf_iterator<char>());
        return calls.find("rm -f takt-job-a-lease-a") != std::string::npos;
    }));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/job-a-lease-a.json"));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/job-b-lease-b.json"));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/wrong-file.json"));
    runner_->stop();
    runner_.reset();
    {
        std::ifstream log(logPath);
        const std::string calls((std::istreambuf_iterator<char>(log)),
                                std::istreambuf_iterator<char>());
        EXPECT_NE(std::string::npos, calls.find("rm -f takt-job-a-lease-a")) << calls;
        EXPECT_EQ(std::string::npos, calls.find("takt-other")) << calls;
        EXPECT_EQ(std::string::npos, calls.find("takt-job-c")) << calls;
    }

    std::filesystem::remove(failPath);
    {
        std::ofstream clear(logPath, std::ios::trunc);
    }
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::FakeRuntime>());
    runner_->start();
    ASSERT_TRUE(waitFor([&] {
        return !std::filesystem::exists(pendingDir + "/job-a-lease-a.json");
    }));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/job-b-lease-b.json"));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/wrong-file.json"));
    runner_->stop();
    runner_.reset();

    // Repeated restart executes nothing because only mismatched markers remain.
    {
        std::ofstream clear(logPath, std::ios::trunc);
    }
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::FakeRuntime>());
    runner_->start();
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    {
        std::ifstream log(logPath);
        const std::string calls((std::istreambuf_iterator<char>(log)),
                                std::istreambuf_iterator<char>());
        EXPECT_TRUE(calls.empty()) << calls;
    }
}


TEST_F(ArtifactIntegrationTest, StartupPendingCleanupBlocksSingleSlotUntilReleased)
{
    const std::string promptDir = artifactDir_ + "/slot-prompts";
    const std::string pendingDir = promptDir + "/cleanup-pending";
    std::filesystem::create_directories(pendingDir);
    const std::string binDir = artifactDir_ + "/slot-bin";
    const std::string logPath = artifactDir_ + "/slot-docker.log";
    const std::string failPath = artifactDir_ + "/slot-fail";
    {
        std::ofstream fail(failPath, std::ios::trunc);
        fail << "1";
    }
    writeFakeDocker(binDir);
    ::setenv("DOCKER_LOG", logPath.c_str(), 1);
    ::setenv("DOCKER_FAIL", failPath.c_str(), 1);
    ScopedPath pathGuard(binDir + ":" + std::getenv("PATH"));
    {
        std::ofstream out(pendingDir + "/job-a-lease-a.json",
                          std::ios::binary | std::ios::trunc);
        out << "{\"type\":\"docker_container\",\"runner_id\":\"slot-runner\","
               "\"attempt_id\":\"job-a-lease-a\",\"container\":\"takt-job-a-lease-a\"}";
    }
    auto runtime = std::make_shared<SlowSuccessRuntime>(10);
    runner::Runner::Config config;
    config.id = "slot-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 2;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    config.cleanupBackend = "docker_container";
    runner_ = std::make_unique<runner::Runner>(config, runtime);
    runner_->start();

    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "model";
    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.inputUri = "fake://ok";
    agent::FlowSpec spec;
    spec.name = "after-cleanup";
    spec.nodes = {node};
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    ASSERT_TRUE(waitFor([&] {
        std::ifstream log(logPath);
        const std::string calls((std::istreambuf_iterator<char>(log)),
                                std::istreambuf_iterator<char>());
        std::size_t count = 0;
        std::size_t pos = 0;
        while ((pos = calls.find("rm -f takt-job-a-lease-a", pos))
               != std::string::npos) {
            ++count;
            pos += 1;
        }
        return count >= 2;
    }, 3000));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(0, runtime->runs.load());
    EXPECT_EQ("queued", flowStatus(flowId));
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/job-a-lease-a.json"));

    std::filesystem::remove(failPath);
    ASSERT_TRUE(waitFor([&] {
        return flowStatus(flowId) == "succeeded"
            && runtime->runs.load() == 1
            && !std::filesystem::exists(pendingDir + "/job-a-lease-a.json");
    }, 5000)) << flowStatus(flowId);
    EXPECT_EQ(1, runtime->runs.load());
}

TEST_F(ArtifactIntegrationTest, StartupPendingCleanupLeavesRemainingSlotCapacity)
{
    const std::string promptDir = artifactDir_ + "/multi-prompts";
    const std::string pendingDir = promptDir + "/cleanup-pending";
    std::filesystem::create_directories(pendingDir);
    const std::string binDir = artifactDir_ + "/multi-bin";
    const std::string logPath = artifactDir_ + "/multi-docker.log";
    const std::string failPath = artifactDir_ + "/multi-fail";
    {
        std::ofstream fail(failPath, std::ios::trunc);
        fail << "1";
    }
    writeFakeDocker(binDir);
    ::setenv("DOCKER_LOG", logPath.c_str(), 1);
    ::setenv("DOCKER_FAIL", failPath.c_str(), 1);
    ScopedPath pathGuard(binDir + ":" + std::getenv("PATH"));
    {
        std::ofstream out(pendingDir + "/job-b-lease-b.json",
                          std::ios::binary | std::ios::trunc);
        out << "{\"type\":\"docker_container\",\"runner_id\":\"multi-runner\","
               "\"attempt_id\":\"job-b-lease-b\",\"container\":\"takt-job-b-lease-b\"}";
    }
    auto runtime = std::make_shared<SlowSuccessRuntime>(200);
    runner::Runner::Config config;
    config.id = "multi-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 2;
    config.leaseSeconds = 3;
    config.pollMs = 10;
    config.runtime = "fake";
    config.promptHostDir = promptDir;
    config.cleanupBackend = "docker_container";
    runner_ = std::make_unique<runner::Runner>(config, runtime);
    runner_->start();

    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "model";
    agent::FlowNode first;
    first.id = "first";
    first.agentId = "worker";
    first.inputUri = "fake://ok";
    agent::FlowNode second;
    second.id = "second";
    second.agentId = "worker";
    second.inputUri = "fake://ok";
    agent::FlowSpec spec;
    spec.name = "multi-slot";
    spec.nodes = {first, second};
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(waitFor([&] {
        return flowStatus(flowId) == "succeeded" && runtime->runs.load() == 2;
    }, 6000)) << flowStatus(flowId);
    EXPECT_EQ(1, runtime->probe_->maxActive());
    EXPECT_TRUE(std::filesystem::exists(pendingDir + "/job-b-lease-b.json"));
}


TEST_F(ArtifactIntegrationTest, StrictNamedOutputContractFailuresStopBeforeDownstream)
{
    const std::vector<std::pair<std::string, std::string>> cases = {
        {"{\"fields\":{\"n\":1},\"warnings\":[],\"extra\":42}", "unexpected output"},
        {"{\"fields\":{\"n\":1}}", "missing output"},
        {"{\"fields\":{\"n\":1},\"fields\":{},\"warnings\":[]}", "duplicate output"},
        {"{\"fields\":", "invalid JSON"},
    };
    int index = 0;
    for (const auto& item : cases) {
        auto runtime = std::make_shared<FixedWorkerRuntime>(item.first);
        auto artifacts = std::make_shared<runner::ControllerArtifactStore>(
            "127.0.0.1", controller_->port());
        auto capsuleRuntime =
            std::make_shared<runner::CapsuleRuntime>(runtime, artifacts);
        runner::Runner::Config config;
        config.id = "strict-runner-" + std::to_string(index);
        config.host = "127.0.0.1";
        config.port = controller_->port();
        config.slots = 2;
        config.leaseSeconds = 1;
        config.pollMs = 10;
        config.runtime = "capsule";
        config.promptHostDir = artifactDir_ + "/strict-prompts-" + std::to_string(index);
        config.capabilities = {"task-envelope.v1", "named-outputs.v1",
                               "sandbox:read-only", "network:none"};
        runner_ = std::make_unique<runner::Runner>(config, capsuleRuntime);
        runner_->start();

        agent::AgentSpec agent;
        agent.id = "worker";
        agent.runtime = "capsule";
        agent.model = "model";
        agent.policy.sandbox = "read-only";
        agent.policy.network = "none";
        agent::FlowNode root;
        root.id = "root";
        root.agentId = "worker";
        root.outputs = {"fields", "warnings"};
        root.maxAttempts = 1;
        agent::FlowNode child;
        child.id = "child";
        child.agentId = "worker";
        child.dependsOn = {"root"};
        child.inputs["fields"] = agent::FlowInputRef{"", "root", "fields"};
        agent::FlowSpec spec;
        spec.name = "strict-contract";
        spec.nodes = {root, child};
        const auto started = std::chrono::steady_clock::now();
        const auto submitted = client_->post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(agent) + "]}");
        ASSERT_EQ(201, submitted.status) << submitted.body;
        const std::string flowId =
            agent::parseJsonObject(submitted.body)["id"].GetString();
        ASSERT_TRUE(waitFor([this, &flowId] {
            return flowStatus(flowId) == "failed";
        }, 3000)) << flowStatus(flowId);
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - started);
        EXPECT_LT(elapsed.count(), 2500) << item.first;

        const auto detail = client_->get("/v1/flows/" + flowId);
        ASSERT_TRUE(detail.ok);
        const auto document = agent::parseJsonObject(detail.body);
        bool foundError = false;
        bool childNotStarted = true;
        for (const auto& job : document["jobs"].GetArray()) {
            const std::string node = job["node_id"].GetString();
            const std::string error = job["error"].IsString()
                ? job["error"].GetString() : "";
            if (node == "root") {
                EXPECT_NE(std::string::npos, error.find("output contract")) << error;
                EXPECT_NE(std::string::npos, error.find(item.second)) << error;
                foundError = true;
            } else if (node == "child") {
                childNotStarted = job["attempts"].GetInt() == 0;
            }
        }
        EXPECT_TRUE(foundError);
        EXPECT_TRUE(childNotStarted);
        EXPECT_FALSE(std::filesystem::exists(artifactDir_ + "/jobs"));
        runner_->stop();
        runner_.reset();
        ++index;
    }
}


TEST_F(ArtifactIntegrationTest, OutputNameCollisionIsRejectedAtSubmission)
{
    agent::AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "capsule";
    agent.model = "model";
    agent.policy.sandbox = "read-only";
    agent.policy.network = "none";
    agent::FlowNode node;
    node.id = "extract";
    node.agentId = "worker";
    node.outputs = {"r 1", "r_1"};
    agent::FlowSpec spec;
    spec.name = "collision";
    spec.nodes = {node};
    auto runtime = std::make_shared<FixedWorkerRuntime>(
        "{\"r 1\":1,\"r_1\":2}");
    runner::Runner::Config config;
    config.id = "collision-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 1;
    config.pollMs = 10;
    config.runtime = "capsule";
    config.promptHostDir = artifactDir_ + "/collision-prompts";
    config.capabilities = {"task-envelope.v1", "named-outputs.v1",
                           "sandbox:read-only", "network:none"};
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::CapsuleRuntime>(
            runtime, std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller_->port())));
    runner_->start();
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(agent) + "]}");
    EXPECT_EQ(400, submitted.status) << submitted.body;
    EXPECT_NE(std::string::npos, submitted.body.find("r 1")) << submitted.body;
    EXPECT_NE(std::string::npos, submitted.body.find("r_1")) << submitted.body;
    EXPECT_NE(std::string::npos, submitted.body.find("collide")) << submitted.body;
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    EXPECT_EQ(0, runtime->runs.load());
    EXPECT_FALSE(std::filesystem::exists(artifactDir_ + "/jobs"));
}

TEST_F(ArtifactIntegrationTest, LegacySingleDeclarationKeepsRawBodyAndStrictSplits)
{
    const std::string raw =
        "{\"report\":{\"output\":\"ok\"},\"source\":\"A\"}";
    auto runtime = std::make_shared<FixedWorkerRuntime>(raw);
    runner::Runner::Config config;
    config.id = "single-mode-runner";
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.slots = 1;
    config.leaseSeconds = 1;
    config.pollMs = 10;
    config.runtime = "capsule";
    config.promptHostDir = artifactDir_ + "/single-prompts";
    config.capabilities = {"task-envelope.v1", "sandbox:read-only", "network:none"};
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::CapsuleRuntime>(
            runtime, std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller_->port())));
    runner_->start();

    auto submit = [&](bool requireNamed) {
        agent::AgentSpec agent;
        agent.id = "worker";
        agent.runtime = "capsule";
        agent.model = "model";
        agent.policy.sandbox = "read-only";
        agent.policy.network = "none";
        agent::FlowNode node;
        node.id = "root";
        node.agentId = "worker";
        node.outputs = {"report"};
        if (requireNamed)
            node.requiredCapabilities = {"named-outputs.v1"};
        node.maxAttempts = 1;
        agent::FlowSpec spec;
        spec.name = requireNamed ? "strict-single" : "legacy-single";
        spec.nodes = {node};
        const auto submitted = client_->post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(agent) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        return std::string(
            agent::parseJsonObject(submitted.body)["id"].GetString());
    };

    // Legacy single declaration has no named-outputs capability: keep raw body.
    const std::string legacyFlow = submit(false);
    ASSERT_TRUE(waitFor([this, &legacyFlow] {
        return flowStatus(legacyFlow) == "succeeded";
    }, 3000)) << flowStatus(legacyFlow);
    auto detail = client_->get("/v1/flows/" + legacyFlow);
    ASSERT_EQ(200, detail.status);
    {
        const auto document = agent::parseJsonObject(detail.body);
        const auto& job = document["jobs"][0];
        const std::string uri = job["result_uri"].GetString();
        EXPECT_NE(std::string::npos, uri.find("/result.json")) << uri;
        EXPECT_EQ(uri, std::string(job["outputs"]["report"].GetString()));
        const auto downloaded = client_->get(
            "/v1/artifacts/" + sdk::Client::artifactKey(uri));
        ASSERT_EQ(200, downloaded.status) << downloaded.body;
        EXPECT_EQ(raw, downloaded.body);
    }

    // Explicit named-outputs.v1 splits the single declared output.
    runner_->stop();
    runner_.reset();
    config.id = "strict-single-runner";
    config.capabilities = {"task-envelope.v1", "named-outputs.v1",
                           "sandbox:read-only", "network:none"};
    runtime = std::make_shared<FixedWorkerRuntime>(
        "{\"report\":{\"output\":\"ok\"}}");
    runner_ = std::make_unique<runner::Runner>(
        config, std::make_shared<runner::CapsuleRuntime>(
            runtime, std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller_->port())));
    runner_->start();
    const std::string strictFlow = submit(true);
    ASSERT_TRUE(waitFor([this, &strictFlow] {
        return flowStatus(strictFlow) == "succeeded";
    }, 3000)) << flowStatus(strictFlow);
    detail = client_->get("/v1/flows/" + strictFlow);
    ASSERT_EQ(200, detail.status);
    {
        const auto document = agent::parseJsonObject(detail.body);
        const auto& job = document["jobs"][0];
        const std::string uri = job["result_uri"].GetString();
        EXPECT_NE(std::string::npos, uri.find("/report.json")) << uri;
        EXPECT_EQ(uri, std::string(job["outputs"]["report"].GetString()));
        const auto downloaded = client_->get(
            "/v1/artifacts/" + sdk::Client::artifactKey(uri));
        ASSERT_EQ(200, downloaded.status) << downloaded.body;
        EXPECT_EQ("{\"output\":\"ok\"}", downloaded.body);
    }
}


TEST_F(ArtifactIntegrationTest, RunnerOutcomeMatchesPersistentDecision)
{
    const std::string prompts = artifactDir_ + "/decision-prompts";
    auto startRunner = [&](const std::string& id, const std::string& output) {
        auto runtime = std::make_shared<FixedWorkerRuntime>(output);
        runner::Runner::Config config;
        config.id = id;
        config.host = "127.0.0.1";
        config.port = controller_->port();
        config.slots = 1;
        config.leaseSeconds = 1;
        config.pollMs = 10;
        config.runtime = "capsule";
        config.promptHostDir = prompts;
        config.capabilities = {"task-envelope.v1", "named-outputs.v1",
                               "sandbox:read-only", "network:none"};
        runner_ = std::make_unique<runner::Runner>(
            config, std::make_shared<runner::CapsuleRuntime>(
                runtime, std::make_shared<runner::ControllerArtifactStore>(
                    "127.0.0.1", controller_->port())));
        runner_->start();
    };
    auto submit = [&](int maxAttempts) {
        agent::AgentSpec agent;
        agent.id = "worker";
        agent.runtime = "capsule";
        agent.model = "model";
        agent.policy.sandbox = "read-only";
        agent.policy.network = "none";
        agent::FlowNode node;
        node.id = "root";
        node.agentId = "worker";
        node.outputs = {"fields", "warnings"};
        node.maxAttempts = maxAttempts;
        agent::FlowSpec spec;
        spec.name = "decision";
        spec.nodes = {node};
        const auto submitted = client_->post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(agent) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        return std::string(
            agent::parseJsonObject(submitted.body)["id"].GetString());
    };
    struct JobInfo {
        std::string id;
        std::string lease;
        std::string status;
    };
    auto findJob = [&](const std::string& flowId) {
        const auto detail = client_->get("/v1/flows/" + flowId);
        EXPECT_TRUE(detail.ok);
        const auto document = agent::parseJsonObject(detail.body);
        const auto& job = document["jobs"][0];
        JobInfo info;
        info.id = job["id"].GetString();
        info.status = job["status"].GetString();
        if (job.HasMember("completed_lease_id")
            && job["completed_lease_id"].IsString())
            info.lease = job["completed_lease_id"].GetString();
        return info;
    };
    auto receipt = [&](const std::string& jobId, const std::string& leaseId) {
        return client_->get("/v1/jobs/" + jobId + "/receipt?lease_id=" + leaseId);
    };

    // Normal success: accepted / succeeded.
    {
        startRunner("decision-ok", "{\"fields\":{\"n\":1},\"warnings\":[]}");
        const std::string flowId = submit(1);
        ASSERT_TRUE(waitFor([this, &flowId] {
            return flowStatus(flowId) == "succeeded";
        }, 3000)) << flowStatus(flowId);
        const auto job = findJob(flowId);
        const std::string jobId = job.id;
        const std::string leaseId = job.lease;
        const auto lookup = receipt(jobId, leaseId);
        ASSERT_EQ(200, lookup.status);
        EXPECT_STREQ("accepted",
                     agent::parseJsonObject(lookup.body)["decision"].GetString());
        EXPECT_EQ("accepted", runner_->completionOutcome(jobId));
        runner_->stop();
        runner_.reset();
    }

    // Permanent failure: failed / failed.
    {
        startRunner("decision-fail", "{\"fields\":{\"n\":1}}");
        const std::string flowId = submit(1);
        ASSERT_TRUE(waitFor([this, &flowId] {
            return flowStatus(flowId) == "failed";
        }, 3000)) << flowStatus(flowId);
        const auto job = findJob(flowId);
        const std::string jobId = job.id;
        const std::string leaseId = job.lease;
        const auto lookup = receipt(jobId, leaseId);
        ASSERT_EQ(200, lookup.status);
        EXPECT_STREQ("failed",
                     agent::parseJsonObject(lookup.body)["decision"].GetString());
        EXPECT_EQ("failed", runner_->completionOutcome(jobId));
        runner_->stop();
        runner_.reset();
    }

    // Retry then failure: retry_scheduled / queued, first receipt preserved.
    {
        startRunner("decision-retry", "{\"fields\":{\"n\":1}}");
        const std::string flowId = submit(2);
        std::string jobId;
        std::string firstLease;
        ASSERT_TRUE(waitFor([&] {
            const auto detail = client_->get("/v1/flows/" + flowId);
            if (!detail.ok)
                return false;
            const auto document = agent::parseJsonObject(detail.body);
            const auto& job = document["jobs"][0];
            const std::string lease = job["completed_lease_id"].IsString()
                ? job["completed_lease_id"].GetString() : "";
            if (lease.empty())
                return false;
            const std::string status = job["status"].GetString();
            if (status != "queued")
                return false;
            jobId = job["id"].GetString();
            firstLease = lease;
            return runner_->completionOutcome(jobId) == "retry_scheduled";
        }, 3000));
        ASSERT_FALSE(jobId.empty());
        const auto firstReceipt = receipt(jobId, firstLease);
        ASSERT_EQ(200, firstReceipt.status);
        EXPECT_STREQ("retry_scheduled",
                     agent::parseJsonObject(firstReceipt.body)["decision"].GetString());
        EXPECT_EQ("retry_scheduled", runner_->completionOutcome(jobId));

        ASSERT_TRUE(waitFor([this, &flowId] {
            return flowStatus(flowId) == "failed";
        }, 5000)) << flowStatus(flowId);
        const auto job = findJob(flowId);
        const std::string secondLease = job.lease;
        EXPECT_NE(firstLease, secondLease);
        const auto firstAgain = receipt(jobId, firstLease);
        ASSERT_EQ(200, firstAgain.status);
        EXPECT_STREQ("retry_scheduled",
                     agent::parseJsonObject(firstAgain.body)["decision"].GetString());
        ASSERT_EQ(200, receipt(jobId, secondLease).status);
        EXPECT_STREQ("failed",
                     agent::parseJsonObject(receipt(jobId, secondLease).body)["decision"].GetString());
        EXPECT_EQ("failed", runner_->completionOutcome(jobId));
    }
}

} // namespace