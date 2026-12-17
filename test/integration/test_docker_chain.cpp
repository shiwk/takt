#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <utility>
#include <string>
#include <thread>
#include <unistd.h>

#include "capsule/process_agent_runtime.hpp"
#include "capsule/sandbox.hpp"
#include "takt/agent/json.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#include "takt/runner/runner.hpp"

namespace {

using namespace takt;

bool dockerChainEnabled()
{
    return std::getenv("TAKT_TEST_DOCKER")
        && std::string(std::getenv("TAKT_TEST_DOCKER")) == "1"
        && std::getenv("TAKT_TEST_DOCKER_SHARED_DIR")
        && std::getenv("TAKT_TEST_DOCKER_IMAGE");
}

std::string image()
{
    return std::getenv("TAKT_TEST_DOCKER_IMAGE");
}

TEST(DockerChainTest, TwoContainersReadTheirOwnMaterializedInputs)
{
    if (!dockerChainEnabled())
        GTEST_SKIP() << "set TAKT_TEST_DOCKER=1, TAKT_TEST_DOCKER_IMAGE and "
                        "TAKT_TEST_DOCKER_SHARED_DIR (visible to the daemon)";

    const std::string sharedRoot = std::getenv("TAKT_TEST_DOCKER_SHARED_DIR");
    const std::string runDir = sharedRoot + "/chain-"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(runDir);
    std::filesystem::create_directories(runDir + "/prompts");
    const std::string promptDir = runDir + "/prompts";

    controller::Controller::Config config;
    config.port = 0;
    config.maxConcurrency = 4;
    config.leaseSeconds = 10;
    config.tickMs = 20;
    config.artifactDir = runDir + "/artifacts";
    controller::Controller controller(config);
    controller.start();
    http::HttpClient client("127.0.0.1", controller.port());

    capsule::sdk::ContainerSpec container;
    container.image = image();
    container.command = {"python3", "-c",
        "import json,sys; t=json.load(sys.stdin); "
        "p=t['prompt_ref']; a=t['inputs']['input']; "
        "read=lambda u: open(u[7:] if u.startswith('file://') else u).read(); "
        "x=read(p); assert read(a)==x; print(x, end='')"};
    container.mounts.push_back(
        {promptDir + "/takt-attempts/{attempt_id}", "/takt-input", true});
    container.env_allowlist = {"PATH"};
    container.timeout_seconds = 30;
    const capsule::sdk::ProcessSpec processSpec =
        capsule::sdk::dockerProcessSpec(container);

    runner::Runner::Config runnerConfig;
    runnerConfig.id = "docker-chain-runner";
    runnerConfig.host = "127.0.0.1";
    runnerConfig.port = controller.port();
    runnerConfig.slots = 2;
    runnerConfig.leaseSeconds = 10;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runnerConfig.promptHostDir = promptDir;
    runnerConfig.promptContainerDir = "/takt-input";
    runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                 "sandbox:read-only", "network:none"};

    auto artifacts = std::make_shared<runner::ControllerArtifactStore>(
        "127.0.0.1", controller.port());
    auto runtime = std::make_shared<runner::CapsuleRuntime>(
        std::make_shared<capsule::sdk::ProcessAgentRuntime>(processSpec),
        artifacts);
    runner::Runner runner(runnerConfig, runtime);
    runner.start();

    auto submit = [&](const std::string& tag) {
        const std::string key = "inputs/prompt-" + tag + ".md";
        const std::string prompt = "PROMPT-" + tag;
        const auto put = client.request("PUT", "/v1/artifacts/" + key, prompt);
        EXPECT_TRUE(put.ok) << put.error;

        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "capsule";
        worker.model = "model";
        worker.promptRef = "artifact://" + key;
        worker.policy.sandbox = "read-only";
        worker.policy.network = "none";

        agent::FlowNode node;
        node.id = "report-" + tag;
        node.agentId = "worker";
        node.inputUri = "artifact://" + key;

        agent::FlowSpec spec;
        spec.name = "docker-" + tag;
        spec.nodes = {node};

        const auto submitted = client.post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(worker) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        return agent::parseJsonObject(submitted.body)["id"].GetString();
    };

    const std::string alpha = submit("alpha");
    const std::string beta = submit("beta");

    auto waitSucceeded = [&](const std::string& flowId) {
        const auto deadline = std::chrono::steady_clock::now()
            + std::chrono::seconds(40);
        while (std::chrono::steady_clock::now() < deadline) {
            const auto response = client.get("/v1/flows/" + flowId);
            if (response.ok) {
                const auto document = agent::parseJsonObject(response.body);
                const std::string status =
                    document["flow"]["status"].GetString();
                if (status == "succeeded")
                    return true;
                if (status == "failed" || status == "canceled")
                    return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };

    ASSERT_TRUE(waitSucceeded(alpha)) << client.get("/v1/flows/" + alpha).body;
    ASSERT_TRUE(waitSucceeded(beta)) << client.get("/v1/flows/" + beta).body;

    for (const auto& entry : {std::make_pair(alpha, "alpha"),
                              std::make_pair(beta, "beta")}) {
        const auto response = client.get("/v1/flows/" + entry.first);
        ASSERT_TRUE(response.ok) << response.error;
        const auto document = agent::parseJsonObject(response.body);
        const std::string resultUri =
            document["jobs"][0]["result_uri"].GetString();
        ASSERT_EQ(0u, resultUri.rfind("artifact://", 0)) << resultUri;
        const std::string artifactKey = resultUri.substr(11);
        const auto artifact = client.get("/v1/artifacts/" + artifactKey);
        ASSERT_TRUE(artifact.ok) << artifact.error;
        EXPECT_EQ("PROMPT-" + std::string(entry.second), artifact.body);
    }

    runner.stop();
    controller.stop();
    std::filesystem::remove_all(runDir);
}

} // namespace
