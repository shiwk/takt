#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <fstream>
#include <iterator>

#include "takt/client.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/http/sha256.hpp"
#include "takt/runner/runner.hpp"

namespace {

using namespace takt;

// Extracts a small JSON document, publishes it as the node's result and then
// verifies that the validation node can read exactly those bytes through the
// named input resolved by the controller.
class TwoStageRuntime final : public runner::Runtime {
public:
    explicit TwoStageRuntime(std::uint16_t port) : port_(port) {}

    runner::RuntimeResult run(const agent::TaskEnvelope& job,
                             const runner::Runtime::AbortFn& aborted) override
    {
        if (aborted && aborted())
            return {false, {}, "aborted"};

        const std::string extracted = "{\"fields\":[\"revenue\"]}";
        const std::string validatedJson = "{\"valid\":true}";

        http::HttpClient client("127.0.0.1", port_);
        if (job.nodeId == "extract") {
            if (job.inputHashes.find("source") == job.inputHashes.end())
                return {false, {}, "source input hash was not resolved"};
            const std::string key = job.flowId + "/" + job.jobId + "/result";
            const auto put = client.request(
                "PUT", "/v1/artifacts/" + key, extracted);
            if (!put.ok)
                return {false, {}, "extract upload failed: " + put.error};
            return {true, "artifact://" + key, takt::http::sha256Hex(extracted),
                    static_cast<std::int64_t>(extracted.size()), {}};
        }

        if (job.nodeId == "validate") {
            const auto input = job.inputs.find("fields");
            if (input == job.inputs.end())
                return {false, {}, "named input 'fields' was not resolved"};

            std::string body;
            if (input->second.rfind("file://", 0) == 0) {
                std::ifstream in(input->second.substr(7), std::ios::binary);
                if (!in)
                    return {false, {}, "cannot read materialized input"};
                body.assign((std::istreambuf_iterator<char>(in)),
                            std::istreambuf_iterator<char>());
            } else {
                const std::string key = sdk::Client::artifactKey(input->second);
                if (key.empty())
                    return {false, {}, "input is not an artifact uri"};
                const auto stored = client.get("/v1/artifacts/" + key);
                if (!stored.ok)
                    return {false, {}, "cannot read predecessor output"};
                body = stored.body;
            }
            if (body != extracted)
                return {false, {}, "predecessor output bytes do not match"};
            validated_.store(true);

            const std::string outputKey = job.flowId + "/" + job.jobId + "/result";
            const auto put = client.request(
                "PUT", "/v1/artifacts/" + outputKey, validatedJson);
            if (!put.ok)
                return {false, {}, "validate upload failed: " + put.error};
            return {true, "artifact://" + outputKey,
                    takt::http::sha256Hex(validatedJson),
                    static_cast<std::int64_t>(validatedJson.size()), {}};
        }

        return {false, {}, "unexpected node"};
    }

    bool validated() const { return validated_.load(); }

private:
    std::uint16_t port_;
    std::atomic<bool> validated_{false};
};

class SdkDagTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        artifactDir_ = "/tmp/takt_sdk_dag_" + std::to_string(static_cast<long long>(getpid()));
        std::filesystem::remove_all(artifactDir_);

        controller::Controller::Config config;
        config.port = 0;
        config.maxConcurrency = 4;
        config.leaseSeconds = 5;
        config.tickMs = 20;
        config.maxAttempts = 2;
        config.retryBackoffMs = 10;
        config.artifactDir = artifactDir_;

        controller_ = std::make_unique<controller::Controller>(config);
        controller_->start();

        runtime_ = std::make_shared<TwoStageRuntime>(controller_->port());

        runner::Runner::Config runnerConfig;
        runnerConfig.id = "sdk-dag-runner";
        runnerConfig.host = "127.0.0.1";
        runnerConfig.port = controller_->port();
        runnerConfig.slots = 2;
        runnerConfig.leaseSeconds = 5;
        runnerConfig.pollMs = 10;
        runnerConfig.runtime = "fake";
        runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                     "sandbox:read-only", "network:none"};
        runner_ = std::make_unique<runner::Runner>(runnerConfig, runtime_);
        runner_->start();
    }

    void TearDown() override
    {
        if (runner_) {
            runner_->stop();
            runner_.reset();
        }
        if (controller_)
            controller_->stop();
        std::filesystem::remove_all(artifactDir_);
    }

    std::unique_ptr<controller::Controller> controller_;
    std::unique_ptr<runner::Runner> runner_;
    std::shared_ptr<TwoStageRuntime> runtime_;
    std::string artifactDir_;
};

TEST_F(SdkDagTest, ASecondNodeReadsTheFirstNodesAdoptedOutput)
{
    sdk::ClientConfig config;
    config.host = "127.0.0.1";
    config.port = controller_->port();
    config.runtime = "fake";
    config.agentId = "unused-for-dag";
    config.pollMs = 10;
    config.flowTimeoutSeconds = 15;
    sdk::Client client(config);
    const sdk::HttpResult uploaded =
        client.putArtifact("inputs/document-a", "{\"document\":\"a\"}");
    ASSERT_TRUE(uploaded.ok) << uploaded.error;

    sdk::FlowSpec spec;
    spec.name = "document-validation";

    sdk::FlowNodeSpec extract;
    extract.id = "extract";
    extract.agentId = "field-extractor";
    extract.inputs["source"] = sdk::FlowInputSpec{
        "artifact://inputs/document-a", "", ""};
    extract.outputs = {"fields"};

    sdk::FlowNodeSpec validate;
    validate.id = "validate";
    validate.agentId = "field-validator";
    validate.dependsOn = {"extract"};
    validate.inputs["fields"] = sdk::FlowInputSpec{"", "extract", "fields"};
    validate.outputs = {"validation"};
    validate.requires = {"task-envelope.v1"};
    spec.nodes = {extract, validate};
    spec.outputs["final"] = sdk::FlowOutputSpec{"validate", "validation"};

    const sdk::FlowResult submitted = client.submitFlow(spec, "offline-dag");
    ASSERT_TRUE(submitted.ok) << submitted.error;

    const sdk::FlowResult finished = client.wait(submitted.flowId);
    ASSERT_TRUE(finished.ok) << finished.error;
    ASSERT_TRUE(runtime_->validated());
    ASSERT_EQ(1u, finished.outputs.size());
    const std::string& finalUri = finished.outputs.at("final");
    EXPECT_EQ(0u, finalUri.rfind("artifact://" + submitted.flowId + "/", 0));
    EXPECT_EQ("/result", finalUri.substr(finalUri.size() - 7));
}

} // namespace