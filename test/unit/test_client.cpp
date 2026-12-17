#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <string>
#include <thread>

#include "takt/client.hpp"
#include "takt/http/http.hpp"

namespace {

using takt::http::HttpServer;
using takt::http::Request;
using takt::http::Response;

takt::sdk::ClientConfig configFor(std::uint16_t port)
{
    takt::sdk::ClientConfig config;
    config.host = "127.0.0.1";
    config.port = port;
    config.agentId = "report-writer";
    config.runtime = "capsule";
    config.model = "model-x";
    config.sandbox = "read-only";
    config.network = "none";
    config.tools = "Read,Write";
    config.maxTurns = 2;
    config.wallSeconds = 30;
    config.pollMs = 1;
    config.flowTimeoutSeconds = 2;
    return config;
}

TEST(TaktClientTest, BuildsFlowWithPromptAndPolicy)
{
    const std::string body = takt::sdk::Client::buildFlow(
        "sector-report", "artifact://inputs/energy.md",
        configFor(18080), "round/sector");

    EXPECT_NE(std::string::npos, body.find("\"idempotency_key\":\"round/sector\""));
    EXPECT_NE(std::string::npos, body.find("\"name\":\"sector-report\""));
    EXPECT_NE(std::string::npos, body.find("\"agent_id\":\"report-writer\""));
    EXPECT_NE(std::string::npos, body.find("\"prompt_ref\":\"artifact://inputs/energy.md\""));
    EXPECT_NE(std::string::npos, body.find("\"max_turns\":2"));
    EXPECT_NE(std::string::npos, body.find("\"wall_seconds\":30"));
    EXPECT_NE(std::string::npos, body.find("\"tools\":[\"Read\",\"Write\"]"));
}

TEST(TaktClientTest, SubmitsWaitsAndTransfersArtifacts)
{
    std::atomic<int> polls{0};
    std::mutex artifactsMutex;
    std::map<std::string, std::string> artifacts;

    HttpServer server(
        "127.0.0.1", 0,
        [&polls, &artifactsMutex, &artifacts](const Request& request) {
            if (request.target == "/v1/flows" && request.method == "POST") {
                return Response{201, "{\"id\":\"flow-1\"}",
                                "application/json", true};
            }
            if (request.target == "/v1/flows/flow-1" && request.method == "GET") {
                if (++polls == 1)
                    return Response{200, "{\"flow\":{\"status\":\"queued\"},\"jobs\":[]}",
                                    "application/json", true};
                return Response{
                    200,
                    "{\"flow\":{\"status\":\"succeeded\"},\"jobs\":["
                    "{\"status\":\"succeeded\","
                    "\"result_uri\":\"artifact://jobs/job-1/result.json\"}]}",
                    "application/json",
                    true};
            }
            if (request.target.rfind("/v1/artifacts/", 0) == 0) {
                const std::string key = request.target.substr(14);
                if (request.method == "PUT") {
                    std::lock_guard<std::mutex> lock(artifactsMutex);
                    artifacts[key] = request.body;
                    return Response{200, "{\"uri\":\"artifact://" + key + "\"}",
                                    "application/json", true};
                }
                std::lock_guard<std::mutex> lock(artifactsMutex);
                const auto it = artifacts.find(key);
                if (it == artifacts.end())
                    return Response{404, "{}", "application/json", true};
                return Response{200, it->second, "application/octet-stream", true};
            }
            return Response{404, "{}", "application/json", true};
        });
    server.start();

    takt::sdk::Client client(configFor(server.port()));
    const takt::sdk::HttpResult uploaded =
        client.putArtifact("inputs/energy.md", "PROMPT");
    ASSERT_TRUE(uploaded.ok) << uploaded.error;

    const takt::sdk::FlowResult submitted =
        client.submit("sector-report", "artifact://inputs/energy.md");
    ASSERT_TRUE(submitted.ok) << submitted.error;
    EXPECT_EQ("flow-1", submitted.flowId);

    const takt::sdk::FlowResult finished = client.wait(submitted.flowId);
    ASSERT_TRUE(finished.ok) << finished.error;
    EXPECT_EQ("succeeded", finished.status);
    EXPECT_EQ("artifact://jobs/job-1/result.json", finished.resultUri);

    const std::string key =
        takt::sdk::Client::artifactKey(finished.resultUri);
    EXPECT_EQ("jobs/job-1/result.json", key);
    const takt::sdk::HttpResult stored =
        client.putArtifact(key, "{\"output\":\"report\"}");
    ASSERT_TRUE(stored.ok) << stored.error;
    const takt::sdk::HttpResult artifact = client.getArtifact(key);
    ASSERT_TRUE(artifact.ok) << artifact.error;
    EXPECT_EQ("report", takt::sdk::Client::extractOutput(artifact.body));

    server.stop();
}

TEST(TaktClientTest, ReportsFailedFlowError)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{
                200,
                "{\"flow\":{\"status\":\"failed\"},\"jobs\":["
                "{\"status\":\"failed\",\"error\":\"wall clock exceeded\"}]}",
                "application/json",
                true};
        });
    server.start();

    takt::sdk::Client client(configFor(server.port()));
    const takt::sdk::FlowResult result = client.wait("flow-1");
    EXPECT_FALSE(result.ok);
    EXPECT_EQ("failed", result.status);
    EXPECT_EQ("wall clock exceeded", result.error);
    server.stop();
}

TEST(TaktClientTest, ArtifactUploadRejectsHttpErrors)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{503, "{\"error\":\"artifact storage is disabled\"}",
                            "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    const takt::sdk::HttpResult result =
        client.putArtifact("inputs/prompt.md", "PROMPT");
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(503, result.status);
    server.stop();
}

TEST(TaktClientTest, RequestTimeoutBoundsSlowResponse)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2500));
            return Response{200, "{}", "application/json", true};
        });
    server.start();
    takt::sdk::ClientConfig config = configFor(server.port());
    config.requestTimeoutSeconds = 1;
    takt::sdk::Client client(config);
    const auto started = std::chrono::steady_clock::now();
    const auto result = client.get("/v1/health");
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);
    EXPECT_FALSE(result.ok);
    EXPECT_LT(elapsed.count(), 2000);
    server.stop();
}

TEST(TaktClientTest, WaitHonorsOverallDeadline)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{200, "{\"flow\":{\"status\":\"queued\"},\"jobs\":[]}",
                            "application/json", true};
        });
    server.start();
    takt::sdk::ClientConfig config = configFor(server.port());
    config.flowTimeoutSeconds = 1;
    config.pollMs = 2500;
    takt::sdk::Client client(config);
    const auto started = std::chrono::steady_clock::now();
    const auto result = client.wait("flow-1");
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);
    EXPECT_FALSE(result.ok);
    EXPECT_EQ("flow timeout", result.error);
    EXPECT_LT(elapsed.count(), 1800);
    server.stop();
}

TEST(TaktClientTest, ExtractsOutputAndArtifactKey)
{
    EXPECT_EQ("jobs/job-1/result.json",
              takt::sdk::Client::artifactKey(
                  "artifact://jobs/job-1/result.json"));
    EXPECT_EQ("", takt::sdk::Client::artifactKey(
                      "capsule://jobs/job-1/result.json"));
    EXPECT_EQ("markdown",
              takt::sdk::Client::extractOutput(
                  "{\"output\":\"markdown\",\"summary\":\"ok\"}"));
    EXPECT_EQ("", takt::sdk::Client::extractOutput("not-json"));
}

} // namespace
TEST(TaktClientTest, BuildsADagWithNamedInputsAndOutputs)
{
    takt::sdk::FlowSpec spec;
    spec.name = "document-validation";

    takt::sdk::FlowNodeSpec extract;
    extract.id = "extract";
    extract.agentId = "field-extractor";
    extract.inputs["source"] = takt::sdk::FlowInputSpec{
        "artifact://inputs/document-a", "", ""};
    extract.outputs = {"fields"};

    takt::sdk::FlowNodeSpec validate;
    validate.id = "validate";
    validate.agentId = "field-validator";
    validate.dependsOn = {"extract"};
    validate.inputs["fields"] = takt::sdk::FlowInputSpec{
        "", "extract", "fields"};
    validate.outputs = {"validation"};
    validate.requires = {"task-envelope.v1"};
    spec.nodes = {extract, validate};
    spec.outputs["final"] = takt::sdk::FlowOutputSpec{"validate", "validation"};

    const std::string body = takt::sdk::Client::buildFlow(
        spec, configFor(18080), "dag/key");

    EXPECT_NE(std::string::npos, body.find("\"idempotency_key\":\"dag/key\""));
    EXPECT_NE(std::string::npos,
              body.find("\"inputs\":{\"source\":{\"uri\":\"artifact://inputs/document-a\"}}"));
    EXPECT_NE(std::string::npos,
              body.find("\"inputs\":{\"fields\":{\"from_node\":\"extract\","
                        "\"output\":\"fields\"}}"));
    EXPECT_NE(std::string::npos,
              body.find("\"outputs\":{\"final\":{\"from_node\":\"validate\","
                        "\"output\":\"validation\"}}"));
    EXPECT_NE(std::string::npos,
              body.find("\"requires\":[\"task-envelope.v1\"]"));
    EXPECT_NE(std::string::npos, body.find("\"agent_id\":\"field-extractor\""));
    EXPECT_NE(std::string::npos, body.find("\"agent_id\":\"field-validator\""));
}

TEST(TaktClientTest, WaitResolvesNamedFlowOutputsRegardlessOfJobOrder)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{
                200,
                "{\"flow\":{\"status\":\"succeeded\",\"spec\":{"
                "\"outputs\":{\"final\":{\"from_node\":\"validate\","
                "\"output\":\"validation\"}}}},"
                "\"jobs\":["
                "{\"node_id\":\"validate\",\"status\":\"succeeded\","
                "\"result_uri\":\"artifact://jobs/validate/result\","
                "\"outputs\":{\"validation\":\"artifact://jobs/validate/result\"}},"
                "{\"node_id\":\"extract\",\"status\":\"succeeded\","
                "\"result_uri\":\"artifact://jobs/extract/result\","
                "\"outputs\":{\"fields\":\"artifact://jobs/extract/result\"}}]}",
                "application/json",
                true};
        });
    server.start();

    takt::sdk::Client client(configFor(server.port()));
    const takt::sdk::FlowResult result = client.wait("flow-1");
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(1u, result.outputs.size());
    EXPECT_EQ("artifact://jobs/validate/result", result.outputs.at("final"));
    // The legacy shortcut still points at a real adopted result.
    EXPECT_EQ("artifact://jobs/validate/result", result.resultUri);
    server.stop();
}

TEST(TaktClientTest, WaitReadsALegacyFlowWithoutNamedOutputs)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{
                200,
                "{\"flow\":{\"status\":\"succeeded\",\"spec\":{}},"
                "\"jobs\":["
                "{\"status\":\"succeeded\","
                "\"result_uri\":\"artifact://jobs/legacy/result\"}]}",
                "application/json",
                true};
        });
    server.start();

    takt::sdk::Client client(configFor(server.port()));
    const takt::sdk::FlowResult result = client.wait("flow-legacy");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_TRUE(result.outputs.empty());
    EXPECT_EQ("artifact://jobs/legacy/result", result.resultUri);
    server.stop();
}

TEST(TaktClientTest, WaitRejectsCorruptArtifactStatus)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request&) {
            return Response{
                200,
                "{\"flow\":{\"status\":\"succeeded\",\"spec\":{}},"
                "\"jobs\":[{\"status\":\"succeeded\",\"node_id\":\"root\","
                "\"result_uri\":\"artifact://jobs/root/result\","
                "\"artifact_status\":\"corrupt\"}]}",
                "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    const takt::sdk::FlowResult result = client.wait("flow-corrupt");
    EXPECT_FALSE(result.ok);
    EXPECT_EQ("artifact_status: corrupt", result.error);
    server.stop();
}

TEST(TaktClientTest, LooksUpAFlowByBusinessKey)
{
    HttpServer server(
        "127.0.0.1", 0,
        [](const Request& request) {
            if (request.target == "/v1/flows?key=round%2Fsector")
                return Response{200, "{\"id\":\"flow-9\",\"status\":\"running\"}",
                                "application/json", true};
            return Response{404, "{}", "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    const auto found = client.lookup("round/sector");
    ASSERT_TRUE(found.ok) << found.error;
    EXPECT_EQ("flow-9", found.flowId);
    EXPECT_EQ("running", found.status);
    const auto missing = client.lookup("missing");
    EXPECT_FALSE(missing.ok);
    server.stop();
}

TEST(TaktClientTest, DoesNotAdoptOldFlowAfterUnconfirmedSubmit)
{
    std::atomic<int> posts{0};
    std::atomic<int> lookups{0};
    HttpServer server(
        "127.0.0.1", 0,
        [&posts, &lookups](const Request& request) {
            if (request.method == "POST" && request.target == "/v1/flows") {
                posts.fetch_add(1);
                return Response{503, "{}", "application/json", true};
            }
            if (request.method == "GET"
                && request.target.find("/v1/flows?key=") == 0) {
                lookups.fetch_add(1);
                return Response{200, "{\"id\":\"flow-found\",\"status\":\"queued\"}",
                                "application/json", true};
            }
            return Response{404, "{}", "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    const auto result = client.submit(
        "report", "artifact://inputs/prompt.md", "round/key");
    EXPECT_FALSE(result.ok);
    EXPECT_EQ(2, posts.load());
    EXPECT_EQ(0, lookups.load());
    server.stop();
}

TEST(TaktClientTest, SubmitFlowAlsoPreservesUnconfirmedState)
{
    std::atomic<int> posts{0};
    HttpServer server(
        "127.0.0.1", 0,
        [&posts](const Request& request) {
            if (request.method == "POST" && request.target == "/v1/flows") {
                if (posts.fetch_add(1) == 0)
                    return Response{503, "{}", "application/json", true};
                return Response{201, "{\"id\":\"flow-dag\"}",
                                "application/json", true};
            }
            return Response{404, "{}", "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    takt::sdk::FlowSpec spec;
    spec.name = "dag";
    takt::sdk::FlowNodeSpec node;
    node.id = "root";
    node.agentId = "worker";
    spec.nodes = {node};
    const auto result = client.submitFlow(spec, "dag/key");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ("flow-dag", result.flowId);
    EXPECT_EQ(2, posts.load());
    server.stop();
}

TEST(TaktClientTest, PreservesAConflictWithoutLookingUpAnotherRequest)
{
    std::atomic<int> lookupCalls{0};
    HttpServer server(
        "127.0.0.1", 0,
        [&lookupCalls](const Request& request) {
            if (request.method == "POST" && request.target == "/v1/flows")
                return Response{409, "{\"error\":\"idempotency key was already used with a different request\"}",
                                "application/json", true};
            lookupCalls.fetch_add(1);
            return Response{200, "{\"id\":\"wrong-flow\",\"status\":\"queued\"}",
                            "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    const auto result = client.submit(
        "report", "artifact://inputs/prompt.md", "round/key");
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("HTTP 409"));
    EXPECT_EQ(0, lookupCalls.load());
    server.stop();
}

TEST(TaktClientTest, RetriesTheSameRequestAfterAnUncertainSubmit)
{
    std::atomic<int> posts{0};
    std::atomic<int> lookups{0};
    HttpServer server(
        "127.0.0.1", 0,
        [&posts, &lookups](const Request& request) {
            if (request.method == "POST" && request.target == "/v1/flows") {
                if (posts.fetch_add(1) == 0)
                    return Response{503, "{}", "application/json", true};
                return Response{201, "{\"id\":\"flow-retry\"}",
                                "application/json", true};
            }
            if (request.method == "GET"
                && request.target.find("/v1/flows?key=") == 0) {
                lookups.fetch_add(1);
                return Response{200, "{\"id\":\"flow-lookup\",\"status\":\"queued\"}",
                                "application/json", true};
            }
            return Response{404, "{}", "application/json", true};
        });
    server.start();
    takt::sdk::Client client(configFor(server.port()));
    const auto result = client.submit(
        "report", "artifact://inputs/prompt.md", "round/key");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ("flow-retry", result.flowId);
    EXPECT_EQ(2, posts.load());
    EXPECT_EQ(0, lookups.load());
    server.stop();
}
