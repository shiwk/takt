#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>

#include "takt/agent/json.hpp"
#include "takt/client.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#ifdef TAKT_HAS_SQLITE
#include "takt/agent/sqlite_store.hpp"
#include <sqlite3.h>
#endif
#ifdef TAKT_HAS_CAPSULE
#include "capsule/agent.hpp"
#include "capsule/process_agent_runtime.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#include "takt/runner/runner.hpp"
#endif

namespace {

using namespace takt;

agent::SubmitRequest oneNodeRequest(const std::string& name, int maxAttempts = 1,
                                    const std::string& model = "sim-model")
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = model;
    agent::FlowNode node;
    node.id = "job";
    node.agentId = "worker";
    node.maxAttempts = maxAttempts;
    agent::FlowSpec spec;
    spec.name = name;
    spec.nodes = {node};
    agent::SubmitRequest request;
    request.flow = spec;
    request.agents = {worker};
    return request;
}

sdk::UsageInput usageInput(const std::string& source, const std::string& eventId,
                           const std::string& unit, const std::string& measure,
                           bool hasTotal, std::int64_t total,
                           const std::string& model = "sim-model")
{
    sdk::UsageInput input;
    input.source = source;
    input.eventId = eventId;
    input.unit = unit;
    input.measure = measure;
    input.hasTotal = hasTotal;
    input.total = total;
    input.model = model;
    return input;
}

struct AttemptIds {
    std::string flowId;
    std::string jobId;
    std::string leaseId;
};

class UsageHttpTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        std::filesystem::remove_all(artifactDir_);
        controller::Controller::Config config;
        config.port = 0;
        config.maxConcurrency = 8;
        config.leaseSeconds = 10;
        config.tickMs = 0;
        config.retryBackoffMs = 10;
        config.artifactDir = artifactDir_;
        controller_ = std::make_unique<controller::Controller>(config);
        controller_->start();
        client_ = std::make_unique<http::HttpClient>("127.0.0.1", controller_->port());
        sdkConfig_.host = "127.0.0.1";
        sdkConfig_.port = controller_->port();
        sdkConfig_.pollMs = 1;
        sdkConfig_.flowTimeoutSeconds = 3;
    }

    void TearDown() override
    {
        if (controller_)
            controller_->stop();
        std::filesystem::remove_all(artifactDir_);
    }

    AttemptIds submitAndLease(const std::string& name, int maxAttempts = 1,
                              int slots = 1, const std::string& runnerId = "r1")
    {
        const auto request = oneNodeRequest(name, maxAttempts);
        std::string body = "{\"flow\":" + agent::toJson(request.flow)
            + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}";
        const auto submitted = client_->post("/v1/flows", body);
        EXPECT_EQ(201, submitted.status) << submitted.body;
        const auto flowDoc = agent::parseJsonObject(submitted.body);
        AttemptIds ids;
        ids.flowId = flowDoc["id"].GetString();
        const auto registered = client_->post(
            "/v1/runners/register",
            "{\"id\":\"" + runnerId + "\",\"slots\":" + std::to_string(slots)
                + ",\"runtime\":\"fake\",\"protocol_version\":1,"
                  "\"capabilities\":[\"task-envelope.v1\"]}");
        EXPECT_TRUE(registered.ok) << registered.error;
        const auto leased = client_->post(
            "/v1/runners/" + runnerId + "/lease",
            "{\"slots\":" + std::to_string(slots) + "}");
        EXPECT_EQ(200, leased.status) << leased.body;
        const auto leaseDoc = agent::parseJsonObject(leased.body);
        EXPECT_GT(leaseDoc["jobs"].Size(), 0u) << leased.body;
        ids.jobId = leaseDoc["jobs"][0]["id"].GetString();
        ids.leaseId = leaseDoc["jobs"][0]["lease_id"].GetString();
        return ids;
    }

    std::string artifactDir_ =
        "/tmp/takt_usage_http_" + std::to_string(static_cast<long long>(getpid()));
    std::unique_ptr<controller::Controller> controller_;
    std::unique_ptr<http::HttpClient> client_;
    sdk::ClientConfig sdkConfig_;
};

TEST_F(UsageHttpTest, DeduplicatesConflictsAndPreservesOriginalUsage)
{
    const auto ids = submitAndLease("dedup");
    sdk::Client sdk(sdkConfig_);

    auto first = usageInput("offline-sim", "U1", "tokens", "measured", true, 600);
    first.details["input_tokens"] = 400;
    first.details["output_tokens"] = 200;
    ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r1", first).ok);
    EXPECT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r1", first).ok);

    auto summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok) << summary.error << summary.body;
    EXPECT_EQ(1, summary.attemptCount);
    EXPECT_EQ(1, summary.reportedAttempts);
    EXPECT_EQ(0, summary.conflictCount);
    EXPECT_TRUE(summary.hasKnownTotal);
    EXPECT_EQ(600, summary.knownTotal);
    ASSERT_EQ(1u, summary.attempts.size());
    EXPECT_EQ("offline-sim", summary.attempts[0].source);
    EXPECT_EQ("U1", summary.attempts[0].eventId);
    EXPECT_EQ("measured", summary.attempts[0].measure);
    EXPECT_EQ(600, summary.attempts[0].total);
    EXPECT_EQ("unknown", summary.currency);

    // Same event id, different value: conflict, original preserved.
    auto changed = first;
    changed.total = 601;
    const auto conflict1 = sdk.reportUsage(ids.jobId, ids.leaseId, "r1", changed);
    EXPECT_EQ(409, conflict1.status) << conflict1.body;
    summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(1, summary.conflictCount);
    EXPECT_TRUE(summary.needsReview);
    EXPECT_EQ(600, summary.knownTotal);
    EXPECT_EQ(600, summary.attempts[0].total);
    EXPECT_EQ(1, summary.attempts[0].conflictCount);

    // Same attempt, different event id: does not add; conflict visible.
    auto secondEvent = usageInput("offline-sim", "U1-other", "tokens", "measured",
                                  true, 600);
    const auto conflict2 = sdk.reportUsage(ids.jobId, ids.leaseId, "r1", secondEvent);
    EXPECT_EQ(409, conflict2.status) << conflict2.body;
    summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(2, summary.conflictCount);
    EXPECT_EQ(600, summary.knownTotal);

    // Wrong executor and unknown attempt are rejected without recording.
    EXPECT_EQ(409, sdk.reportUsage(ids.jobId, ids.leaseId, "r2", first).status);
    EXPECT_EQ(404, sdk.reportUsage("job-missing", ids.leaseId, "r1", first).status);
    summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(600, summary.knownTotal);
    EXPECT_EQ(2, summary.conflictCount);
    EXPECT_EQ(1, summary.reportedAttempts);
}

TEST_F(UsageHttpTest, RejectsMalformedUsageWithoutChangingEffectiveRecord)
{
    const auto ids = submitAndLease("malformed");
    sdk::Client sdk(sdkConfig_);
    const auto good = usageInput("offline-sim", "U1", "tokens", "measured", true, 10);
    ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r1", good).ok);

    auto postRaw = [&](const std::string& usageJson) {
        return client_->post(
            "/v1/jobs/" + ids.jobId + "/usage",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + ids.leaseId
                + "\",\"usage\":" + usageJson + "}");
    };
    const std::vector<std::string> bad = {
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":12,\"source\":\"s2\"}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":-1}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":\"12\"}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":1.5}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":1000000000000001}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":12,\"details\":{\"x\":-1}}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":12,\"details\":{\"x\":\"1\"}}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"unknown\",\"total\":12}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"bogus\",\"total\":12}",
        "{\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":12}",
        "{\"source\":\"s\",\"event_id\":\"U2\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":12,\"extra\":1}",
    };
    for (const auto& badUsage : bad) {
        const auto response = postRaw(badUsage);
        EXPECT_EQ(400, response.status) << badUsage << " -> " << response.body;
    }
    const auto summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(10, summary.knownTotal);
    EXPECT_EQ(0, summary.conflictCount);
    EXPECT_EQ(1, summary.reportedAttempts);
}

TEST_F(UsageHttpTest, GroupsModelsUnitsAndMeasuresWithoutFakeGrandTotal)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model-a";
    agent::FlowSpec spec;
    spec.name = "grouping";
    for (int i = 0; i < 4; ++i) {
        agent::FlowNode node;
        node.id = "job-" + std::to_string(i);
        node.agentId = "worker";
        node.maxAttempts = 1;
        spec.nodes.push_back(node);
    }
    agent::SubmitRequest request;
    request.flow = spec;
    request.agents = {worker};
    std::string body = "{\"flow\":" + agent::toJson(request.flow)
        + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}";
    const auto submitted = client_->post("/v1/flows", body);
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(client_->post(
        "/v1/runners/register",
        "{\"id\":\"rg\",\"slots\":8,\"runtime\":\"fake\",\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\"]}").ok);
    const auto leased = client_->post("/v1/runners/rg/lease", "{\"slots\":8}");
    ASSERT_EQ(200, leased.status) << leased.body;
    const auto leaseDoc = agent::parseJsonObject(leased.body);
    ASSERT_EQ(4u, leaseDoc["jobs"].Size());
    std::map<std::string, std::pair<std::string, std::string>> ids;
    for (const auto& job : leaseDoc["jobs"].GetArray())
        ids[job["node_id"].GetString()] = {job["id"].GetString(),
                                           job["lease_id"].GetString()};
    sdk::Client sdk(sdkConfig_);
    ASSERT_TRUE(sdk.reportUsage(ids["job-0"].first, ids["job-0"].second, "rg",
        usageInput("sim", "E0", "tokens", "measured", true, 100, "model-a")).ok);
    ASSERT_TRUE(sdk.reportUsage(ids["job-1"].first, ids["job-1"].second, "rg",
        usageInput("sim", "E1", "tokens", "estimated", true, 200, "model-a")).ok);
    ASSERT_TRUE(sdk.reportUsage(ids["job-2"].first, ids["job-2"].second, "rg",
        usageInput("sim", "E2", "chars", "partial", true, 300, "model-b")).ok);
    ASSERT_TRUE(sdk.reportUsage(ids["job-3"].first, ids["job-3"].second, "rg",
        usageInput("sim", "E3", "tokens", "unknown", false, 0, "model-a")).ok);
    const auto result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok) << result.error << result.body;
    EXPECT_EQ(4, result.attemptCount);
    EXPECT_EQ(4, result.reportedAttempts);
    EXPECT_EQ(1, result.measuredAttempts);
    EXPECT_EQ(1, result.estimatedAttempts);
    EXPECT_EQ(1, result.partialAttempts);
    EXPECT_EQ(1, result.unknownMeasureAttempts);
    EXPECT_FALSE(result.comparable);
    EXPECT_FALSE(result.hasKnownTotal);
    EXPECT_FALSE(result.complete);
    EXPECT_EQ(3u, result.totals.size());
}

TEST_F(UsageHttpTest, ZeroIsValidAndUnknownIsExplicit)
{
    const auto zeroIds = submitAndLease("zero");
    sdk::Client sdk(sdkConfig_);
    ASSERT_TRUE(sdk.reportUsage(zeroIds.jobId, zeroIds.leaseId, "r1",
        usageInput("sim", "Z1", "tokens", "measured", true, 0)).ok);
    auto result = sdk.flowUsage(zeroIds.flowId);
    ASSERT_TRUE(result.ok) << result.body;
    EXPECT_TRUE(result.hasKnownTotal);
    EXPECT_EQ(0, result.knownTotal);
    EXPECT_EQ(0, result.missingAttempts);
    EXPECT_TRUE(result.complete);

    const auto unknownIds = submitAndLease("unknown", 1, 1, "r2");
    ASSERT_TRUE(sdk.reportUsage(unknownIds.jobId, unknownIds.leaseId, "r2",
        usageInput("sim", "X1", "tokens", "unknown", false, 0)).ok);
    result = sdk.flowUsage(unknownIds.flowId);
    ASSERT_TRUE(result.ok) << result.body;
    EXPECT_EQ(1, result.unknownMeasureAttempts);
    EXPECT_FALSE(result.hasKnownTotal);
    EXPECT_FALSE(result.complete);
    EXPECT_EQ("incomplete", result.statusLabel);
    ASSERT_EQ(1u, result.attempts.size());
    EXPECT_EQ("unknown", result.attempts[0].usageStatus);
}

TEST_F(UsageHttpTest, CompletionReplayDoesNotChangeUsageOrEvents)
{
    const auto ids = submitAndLease("replay");
    sdk::Client sdk(sdkConfig_);
    ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r1",
        usageInput("sim", "R1", "tokens", "measured", true, 25)).ok);
    const std::string body =
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + ids.leaseId
        + "\",\"success\":true,\"result_uri\":\"capsule://ok\"}";
    const auto completed = client_->post("/v1/jobs/" + ids.jobId + "/complete", body);
    ASSERT_EQ(200, completed.status) << completed.body;
    const auto eventsBefore = client_->get("/v1/flows/" + ids.flowId + "/events");
    ASSERT_TRUE(eventsBefore.ok);
    const auto usageBefore = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(usageBefore.ok);
    const auto replay = client_->post("/v1/jobs/" + ids.jobId + "/complete", body);
    ASSERT_EQ(200, replay.status) << replay.body;
    EXPECT_STREQ("accepted",
                 agent::parseJsonObject(replay.body)["decision"].GetString());
    const auto eventsAfter = client_->get("/v1/flows/" + ids.flowId + "/events");
    ASSERT_TRUE(eventsAfter.ok);
    EXPECT_EQ(eventsBefore.body, eventsAfter.body);
    const auto usageAfter = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(usageAfter.ok);
    EXPECT_EQ(usageBefore.body, usageAfter.body);
    EXPECT_EQ(1, usageAfter.attemptCount);
    EXPECT_EQ(25, usageAfter.knownTotal);
}

TEST_F(UsageHttpTest, FailedAttemptWithoutUsageKeepsDenominator)
{
    const auto ids = submitAndLease("failed-no-usage");
    const auto completed = client_->post(
        "/v1/jobs/" + ids.jobId + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + ids.leaseId
        + "\",\"success\":false,\"error\":\"no output\"}");
    ASSERT_EQ(200, completed.status) << completed.body;
    sdk::Client sdk(sdkConfig_);
    const auto usage = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(usage.ok) << usage.body;
    EXPECT_EQ(1, usage.attemptCount);
    EXPECT_TRUE(usage.denominatorComplete);
    EXPECT_EQ(0, usage.reportedAttempts);
    EXPECT_EQ(1, usage.missingAttempts);
    EXPECT_FALSE(usage.complete);
    ASSERT_EQ(1u, usage.attempts.size());
    EXPECT_EQ("failed", usage.attempts[0].decision);
    EXPECT_EQ("missing", usage.attempts[0].usageStatus);
}

TEST_F(UsageHttpTest, SourceEventCannotBeAttributedToDifferentAttemptOrFlow)
{
    const auto first = submitAndLease("attribution", 2);
    sdk::Client sdk(sdkConfig_);
    const std::string failBody =
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + first.leaseId
        + "\",\"success\":false,\"error\":\"retry\"}";
    ASSERT_EQ(200, client_->post("/v1/jobs/" + first.jobId + "/complete",
                                 failBody).status);
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    const auto secondLeaseResp = client_->post(
        "/v1/runners/r1/lease", "{\"slots\":1}");
    ASSERT_EQ(200, secondLeaseResp.status) << secondLeaseResp.body;
    ASSERT_EQ(1u, agent::parseJsonObject(secondLeaseResp.body)["jobs"].Size());
    const std::string secondLease =
        agent::parseJsonObject(secondLeaseResp.body)["jobs"][0]["lease_id"].GetString();
    EXPECT_NE(first.leaseId, secondLease);

    const auto event = usageInput("brain.fixture", "same", "tokens", "measured",
                                  true, 600);
    ASSERT_TRUE(sdk.reportUsage(first.jobId, first.leaseId, "r1", event).ok);
    const auto second = sdk.reportUsage(first.jobId, secondLease, "r1", event);
    EXPECT_EQ(409, second.status) << second.body;
    EXPECT_NE(std::string::npos, second.body.find("event_already_attributed"));
    auto summary = sdk.flowUsage(first.flowId);
    ASSERT_TRUE(summary.ok) << summary.body;
    EXPECT_EQ(2, summary.attemptCount);
    EXPECT_EQ(1, summary.reportedAttempts);
    EXPECT_EQ(1, summary.missingAttempts);
    EXPECT_EQ(600, summary.knownTotal);
    EXPECT_EQ(1, summary.conflictCount);
    EXPECT_TRUE(summary.needsReview);
    EXPECT_NE(std::string::npos,
              summary.body.find("\"reason\":\"event_already_attributed\""));

    // Another flow's attempt must not be able to claim the same source event
    // and its summary must not leak the first flow's identifiers.
    const auto other = submitAndLease("attribution-other", 1, 1, "r2");
    const auto cross = sdk.reportUsage(other.jobId, other.leaseId, "r2", event);
    EXPECT_EQ(409, cross.status) << cross.body;
    EXPECT_NE(std::string::npos, cross.body.find("event_already_attributed"));
    const auto otherSummary = sdk.flowUsage(other.flowId);
    ASSERT_TRUE(otherSummary.ok) << otherSummary.body;
    EXPECT_EQ(0, otherSummary.reportedAttempts);
    EXPECT_FALSE(otherSummary.hasKnownTotal);
    EXPECT_EQ(1, otherSummary.conflictCount);
    EXPECT_EQ(std::string::npos, otherSummary.body.find(first.flowId));
    EXPECT_EQ(std::string::npos, otherSummary.body.find(first.jobId));
    EXPECT_EQ(std::string::npos, otherSummary.body.find(first.leaseId));
    EXPECT_EQ(std::string::npos, otherSummary.body.find(secondLease));
    EXPECT_EQ(600, sdk.flowUsage(first.flowId).knownTotal);
}

TEST_F(UsageHttpTest, ConcurrentSameEventOnlyCountsOnce)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "sim-model";
    agent::FlowSpec spec;
    spec.name = "concurrent-attribution";
    for (int i = 0; i < 2; ++i) {
        agent::FlowNode node;
        node.id = "job-" + std::to_string(i);
        node.agentId = "worker";
        node.maxAttempts = 1;
        spec.nodes.push_back(node);
    }
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(client_->post(
        "/v1/runners/register",
        "{\"id\":\"rc\",\"slots\":2,\"runtime\":\"fake\",\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\"]}").ok);
    const auto leased = client_->post("/v1/runners/rc/lease", "{\"slots\":2}");
    ASSERT_EQ(200, leased.status) << leased.body;
    const auto leaseDoc = agent::parseJsonObject(leased.body);
    ASSERT_EQ(2u, leaseDoc["jobs"].Size());
    const std::string jobA = leaseDoc["jobs"][0]["id"].GetString();
    const std::string leaseA = leaseDoc["jobs"][0]["lease_id"].GetString();
    const std::string jobB = leaseDoc["jobs"][1]["id"].GetString();
    const std::string leaseB = leaseDoc["jobs"][1]["lease_id"].GetString();
    const auto event = usageInput("shared-source", "evt-1", "tokens", "measured",
                                  true, 600);
    http::HttpClient clientA("127.0.0.1", controller_->port());
    http::HttpClient clientB("127.0.0.1", controller_->port());
    const std::string bodyA =
        "{\"runner_id\":\"rc\",\"lease_id\":\"" + leaseA
        + "\",\"usage\":" + agent::usageDataToJson([&]() {
            agent::UsageData data;
            data.present = true; data.source = event.source;
            data.eventId = event.eventId; data.model = event.model;
            data.unit = event.unit; data.measure = event.measure;
            data.hasTotal = true; data.total = event.total;
            return data;
        }()) + "}";
    const std::string bodyB =
        "{\"runner_id\":\"rc\",\"lease_id\":\"" + leaseB
        + "\",\"usage\":" + agent::usageDataToJson([&]() {
            agent::UsageData data;
            data.present = true; data.source = event.source;
            data.eventId = event.eventId; data.model = event.model;
            data.unit = event.unit; data.measure = event.measure;
            data.hasTotal = true; data.total = event.total;
            return data;
        }()) + "}";
    http::HttpClient::Result resultA;
    http::HttpClient::Result resultB;
    std::thread threadA([&] {
        resultA = clientA.post("/v1/jobs/" + jobA + "/usage", bodyA);
    });
    std::thread threadB([&] {
        resultB = clientB.post("/v1/jobs/" + jobB + "/usage", bodyB);
    });
    threadA.join();
    threadB.join();
    const int okCount = (resultA.status == 200 ? 1 : 0)
        + (resultB.status == 200 ? 1 : 0);
    const int conflictCount = (resultA.status == 409 ? 1 : 0)
        + (resultB.status == 409 ? 1 : 0);
    EXPECT_EQ(1, okCount) << resultA.body << " / " << resultB.body;
    EXPECT_EQ(1, conflictCount) << resultA.body << " / " << resultB.body;
    sdk::Client sdk(sdkConfig_);
    const auto summary = sdk.flowUsage(flowId);
    ASSERT_TRUE(summary.ok) << summary.body;
    EXPECT_EQ(2, summary.attemptCount);
    EXPECT_EQ(1, summary.reportedAttempts);
    EXPECT_EQ(600, summary.knownTotal);
    EXPECT_EQ(1, summary.conflictCount);
}

TEST_F(UsageHttpTest, CurrenciesAreGroupedSeparatelyAndSdkMatchesHttp)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "sim-model";
    agent::FlowSpec spec;
    spec.name = "currency";
    for (int i = 0; i < 3; ++i) {
        agent::FlowNode node;
        node.id = "job-" + std::to_string(i);
        node.agentId = "worker";
        node.maxAttempts = 1;
        spec.nodes.push_back(node);
    }
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status);
    const std::string flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(client_->post(
        "/v1/runners/register",
        "{\"id\":\"rcur\",\"slots\":3,\"runtime\":\"fake\",\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\"]}").ok);
    const auto leased = client_->post("/v1/runners/rcur/lease", "{\"slots\":3}");
    ASSERT_EQ(200, leased.status);
    const auto leaseDoc = agent::parseJsonObject(leased.body);
    ASSERT_EQ(3u, leaseDoc["jobs"].Size());
    std::map<std::string, std::pair<std::string, std::string>> jobs;
    for (const auto& job : leaseDoc["jobs"].GetArray())
        jobs[job["node_id"].GetString()] = {job["id"].GetString(),
                                            job["lease_id"].GetString()};
    sdk::Client sdk(sdkConfig_);
    struct Case { const char* node; const char* id; const char* currency;
                  std::int64_t total; };
    const std::vector<Case> cases = {
        {"job-0", "C1", "USD", 100},
        {"job-1", "C2", "CNY", 999},
        {"job-2", "C3", "USD", 100},
    };
    for (const auto& item : cases) {
        auto usage = usageInput("sim", item.id, "cents", "measured", true,
                                item.total, "sim-model");
        usage.currency = item.currency;
        ASSERT_TRUE(sdk.reportUsage(jobs[item.node].first,
                                    jobs[item.node].second, "rcur", usage).ok);
    }
    const auto result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok) << result.body;
    EXPECT_FALSE(result.comparable);
    EXPECT_FALSE(result.hasKnownTotal);
    EXPECT_EQ("mixed", result.currency);
    ASSERT_EQ(2u, result.totals.size());
    std::map<std::string, std::pair<std::int64_t, int>> byCurrency;
    for (const auto& group : result.totals) {
        EXPECT_EQ("sim-model", group.model);
        EXPECT_EQ("cents", group.unit);
        EXPECT_EQ("measured", group.measure);
        byCurrency[group.currency] = {group.total, group.attempts};
    }
    ASSERT_EQ(2u, byCurrency.size());
    EXPECT_EQ((std::make_pair<std::int64_t, int>(200, 2)), byCurrency["USD"]);
    EXPECT_EQ((std::make_pair<std::int64_t, int>(999, 1)), byCurrency["CNY"]);
    const auto raw = client_->get("/v1/flows/" + flowId + "/usage");
    ASSERT_EQ(200, raw.status);
    EXPECT_TRUE(result.body == raw.body);
    EXPECT_NE(std::string::npos, raw.body.find("\"currency\":\"USD\""));
    EXPECT_NE(std::string::npos, raw.body.find("\"currency\":\"CNY\""));
}

TEST_F(UsageHttpTest, EffectiveUsageModelBoundaryReplayAndConflict)
{
    const std::string hash =
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    auto makeFlow = [&](const std::string& name, std::size_t modelLen,
                        AttemptIds& ids, std::string& artifactKey,
                        std::string& receiptBody) {
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = std::string(modelLen, 'a');
        agent::FlowNode node;
        node.id = "job";
        node.agentId = "worker";
        node.maxAttempts = 1;
        agent::FlowSpec spec;
        spec.name = name;
        spec.nodes = {node};
        const auto submitted = client_->post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(worker) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        ids.flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
        const std::string runnerId = "r-" + name;
        EXPECT_TRUE(client_->post(
            "/v1/runners/register",
            "{\"id\":\"" + runnerId + "\",\"slots\":1,\"runtime\":\"fake\","
            "\"protocol_version\":1,\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client_->post("/v1/runners/" + runnerId + "/lease",
                                          "{\"slots\":1}");
        EXPECT_EQ(200, leased.status);
        const auto leaseDoc = agent::parseJsonObject(leased.body);
        EXPECT_EQ(1u, leaseDoc["jobs"].Size());
        ids.jobId = leaseDoc["jobs"][0]["id"].GetString();
        ids.leaseId = leaseDoc["jobs"][0]["lease_id"].GetString();
        artifactKey = "jobs/" + ids.jobId + "/" + ids.leaseId + "/result";
        EXPECT_TRUE(client_->request("PUT", "/v1/artifacts/" + artifactKey, "abc").ok);
        const auto completed = client_->post(
            "/v1/jobs/" + ids.jobId + "/complete",
            "{\"runner_id\":\"" + runnerId + "\",\"lease_id\":\"" + ids.leaseId
                + "\",\"success\":true,\"result_uri\":\"artifact://" + artifactKey
                + "\",\"result_sha256\":\"" + hash + "\",\"result_size\":3}");
        EXPECT_EQ(200, completed.status) << completed.body;
        const auto receipt = client_->get(
            "/v1/jobs/" + ids.jobId + "/receipt?lease_id=" + ids.leaseId);
        EXPECT_EQ(200, receipt.status);
        receiptBody = receipt.body;
    };

    sdk::Client sdk(sdkConfig_);
    // 257-byte dispatch model + omitted model must be rejected after fallback.
    {
        AttemptIds ids;
        std::string key;
        std::string receipt;
        makeFlow("model-257", 257, ids, key, receipt);
        auto omitted = usageInput("brain.fixture", "E-local", "tokens",
                                  "measured", true, 600);
        omitted.model.clear();
        omitted.occurredAtMs = 3201;
        const auto rejected = sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-257",
                                              omitted);
        EXPECT_EQ(400, rejected.status) << rejected.body;
        auto summary = sdk.flowUsage(ids.flowId);
        ASSERT_TRUE(summary.ok);
        EXPECT_EQ(0, summary.reportedAttempts);
        EXPECT_EQ(1, summary.missingAttempts);
        EXPECT_EQ(0, summary.conflictCount);
        EXPECT_FALSE(summary.hasKnownTotal);

        // A compliant explicit model can still report the same event.
        auto explicitGood = omitted;
        explicitGood.model = "known";
        explicitGood.total = 901;
        ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-257",
                                    explicitGood).ok);
        summary = sdk.flowUsage(ids.flowId);
        ASSERT_TRUE(summary.ok);
        EXPECT_EQ(901, summary.knownTotal);
        EXPECT_EQ(0, summary.conflictCount);
        EXPECT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-257",
                                    explicitGood).ok);
        auto changed = explicitGood;
        changed.total = 902;
        EXPECT_EQ(409, sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-257",
                                       changed).status);
        summary = sdk.flowUsage(ids.flowId);
        ASSERT_TRUE(summary.ok);
        EXPECT_EQ(901, summary.knownTotal);
        EXPECT_EQ(1, summary.conflictCount);
        EXPECT_EQ(1, summary.reportedAttempts);
        const auto receiptAfter = client_->get(
            "/v1/jobs/" + ids.jobId + "/receipt?lease_id=" + ids.leaseId);
        EXPECT_EQ(receipt, receiptAfter.body);
        const auto artifact = client_->get("/v1/artifacts/" + key);
        ASSERT_EQ(200, artifact.status);
        EXPECT_EQ("abc", artifact.body);
    }
    // 256-byte dispatch model clips exactly at the allowed boundary.
    {
        AttemptIds ids;
        std::string key;
        std::string receipt;
        makeFlow("model-256", 256, ids, key, receipt);
        auto omitted = usageInput("brain.fixture", "E-256", "tokens",
                                  "measured", true, 600);
        omitted.model.clear();
        ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-256",
                                    omitted).ok);
        ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-256",
                                    omitted).ok);
        auto changed = omitted;
        changed.model = "known";
        changed.total = 901;
        EXPECT_EQ(409, sdk.reportUsage(ids.jobId, ids.leaseId, "r-model-256",
                                       changed).status);
        const auto summary = sdk.flowUsage(ids.flowId);
        ASSERT_TRUE(summary.ok);
        EXPECT_EQ(600, summary.knownTotal);
        EXPECT_EQ(1, summary.conflictCount);
        EXPECT_EQ(1, summary.reportedAttempts);
        EXPECT_EQ(receipt, client_->get(
            "/v1/jobs/" + ids.jobId + "/receipt?lease_id=" + ids.leaseId).body);
        EXPECT_EQ("abc", client_->get("/v1/artifacts/" + key).body);
    }
}

TEST_F(UsageHttpTest, ControlCharactersInUsageFieldsAreRejected)
{
    const auto ids = submitAndLease("control-chars");
    sdk::Client sdk(sdkConfig_);
    auto rawPost = [&](const std::string& usageJson) {
        return client_->post(
            "/v1/jobs/" + ids.jobId + "/usage",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + ids.leaseId
                + "\",\"usage\":" + usageJson + "}");
    };
    // NUL in a detail key must be rejected, not truncated into a different key.
    const auto nullDetail = rawPost(
        "{\"source\":\"brain.fixture\",\"event_id\":\"E1\",\"unit\":\"tokens\","
        "\"measure\":\"measured\",\"model\":\"known\",\"total\":600,"
        "\"details\":{\"input\":2,\"input\\u0000extra\":4}}");
    EXPECT_EQ(400, nullDetail.status) << nullDetail.body;
    auto sdkControlled = usageInput("brain.fixture", "E1", "tokens",
                                    "measured", true, 600, "known");
    sdkControlled.details["input"] = 2;
    sdkControlled.details[std::string("input\0extra", 11)] = 4;
    const auto senderRejected = sdk.reportUsage(ids.jobId, ids.leaseId, "r1",
                                                sdkControlled);
    EXPECT_EQ(400, senderRejected.status);
    EXPECT_NE(std::string::npos, senderRejected.error.find("control"));
    // NUL in event id variants must not collapse or be truncated.
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"brain.fixture\",\"event_id\":\"x\\u0000a\","
        "\"unit\":\"tokens\",\"measure\":\"measured\",\"model\":\"known\",\"total\":10}").status);
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"brain.fixture\",\"event_id\":\"x\\u0000b\","
        "\"unit\":\"tokens\",\"measure\":\"measured\",\"model\":\"known\",\"total\":10}").status);
    // U+001F in source/event fields must not collide in concatenated keys.
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"s\",\"event_id\":\"a\\u001fb\",\"unit\":\"tokens\","
        "\"measure\":\"measured\",\"model\":\"known\",\"total\":10}").status);
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"s\\u001fa\",\"event_id\":\"b\",\"unit\":\"tokens\","
        "\"measure\":\"measured\",\"model\":\"known\",\"total\":10}").status);
    auto summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(0, summary.reportedAttempts);
    EXPECT_EQ(1, summary.missingAttempts);
    EXPECT_EQ(0, summary.conflictCount);
    // A compliant report for the same attempt still works afterwards.
    ASSERT_TRUE(sdk.reportUsage(ids.jobId, ids.leaseId, "r1",
        usageInput("brain.fixture", "ok", "tokens", "measured", true, 77,
                   "known")).ok);
    summary = sdk.flowUsage(ids.flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(77, summary.knownTotal);
    EXPECT_TRUE(summary.complete);
}

#ifdef TAKT_HAS_SQLITE
TEST(UsageSqliteTest, PersistsAttemptsUsageAcrossRestartAndKeepsOutputs)
{
    const std::string root = "/tmp/takt_usage_sqlite_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/state.sqlite";
    const std::string artifactDir = root + "/artifacts";
    std::string flowId;
    std::string jobId;
    std::string leaseId;
    {
        controller::Controller::Config config;
        config.port = 0;
        config.leaseSeconds = 10;
        config.tickMs = 0;
        config.artifactDir = artifactDir;
        auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
        ASSERT_TRUE(store->ok());
        controller::Controller controller(
            config, std::make_shared<agent::SystemClock>(), store);
        controller.start();
        http::HttpClient client("127.0.0.1", controller.port());
        const auto request = oneNodeRequest("restart");
        const auto submitted = client.post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(request.flow)
                + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}");
        ASSERT_EQ(201, submitted.status) << submitted.body;
        flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
        ASSERT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\",\"protocol_version\":1,"
            "\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client.post("/v1/runners/r1/lease", "{\"slots\":1}");
        ASSERT_EQ(200, leased.status);
        const auto leaseDoc = agent::parseJsonObject(leased.body);
        jobId = leaseDoc["jobs"][0]["id"].GetString();
        leaseId = leaseDoc["jobs"][0]["lease_id"].GetString();
        const std::string key = "jobs/" + jobId + "/" + leaseId + "/result";
        ASSERT_TRUE(client.request("PUT", "/v1/artifacts/" + key, "abc").ok);
        const auto completed = client.post(
            "/v1/jobs/" + jobId + "/complete",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + leaseId
                + "\",\"success\":true,\"result_uri\":\"artifact://" + key
                + "\",\"result_sha256\":"
                  "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
                  "\"result_size\":3}");
        ASSERT_EQ(200, completed.status) << completed.body;
    }
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = 0;
    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 10;
    config.tickMs = 0;
    config.artifactDir = artifactDir;
    auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
    controller::Controller controller(
        config, std::make_shared<agent::SystemClock>(), store);
    controller.start();
    sdkConfig.port = controller.port();
    sdk::Client sdk(sdkConfig);
    auto result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok) << result.error << result.body;
    EXPECT_EQ(1, result.attemptCount);
    EXPECT_EQ(1, result.missingAttempts);
    EXPECT_FALSE(result.complete);
    EXPECT_EQ("accepted", result.attempts[0].decision);
    const auto before = sdk.getArtifact("jobs/" + jobId + "/" + leaseId + "/result");
    ASSERT_TRUE(before.ok);
    const auto late = usageInput("late-sim", "L1", "tokens", "measured", true, 500);
    ASSERT_TRUE(sdk.reportUsage(jobId, leaseId, "r1", late).ok);
    result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok);
    EXPECT_TRUE(result.hasKnownTotal);
    EXPECT_EQ(500, result.knownTotal);
    EXPECT_TRUE(result.complete);
    const auto after = sdk.getArtifact("jobs/" + jobId + "/" + leaseId + "/result");
    ASSERT_TRUE(after.ok);
    EXPECT_EQ(before.body, after.body);
    EXPECT_EQ(3u, after.body.size());
    const auto receipt = sdk.get("/v1/jobs/" + jobId + "/receipt?lease_id=" + leaseId);
    ASSERT_TRUE(receipt.ok);
    EXPECT_EQ("accepted", std::string(
        agent::parseJsonObject(receipt.body)["decision"].GetString()));
    controller.stop();

    // Restart again and replay a late duplicate: stored record remains.
    auto store2 = std::make_shared<agent::SqliteStateStore>(dbPath);
    controller::Controller controller2(
        config, std::make_shared<agent::SystemClock>(), store2);
    controller2.start();
    sdkConfig.port = controller2.port();
    sdk::Client sdk2(sdkConfig);
    ASSERT_TRUE(sdk2.reportUsage(jobId, leaseId, "r1", late).ok);
    result = sdk2.flowUsage(flowId);
    ASSERT_TRUE(result.ok) << result.body;
    EXPECT_EQ(500, result.knownTotal);
    EXPECT_EQ(0, result.conflictCount);
    controller2.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageSqliteTest, SourceEventOwnerPersistsAcrossRestart)
{
    const std::string root = "/tmp/takt_usage_event_restart_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/state.sqlite";
    auto clock = std::make_shared<agent::ManualClock>(1700000000000LL);
    controller::Controller::Config config;
    config.port = 0;
    config.tickMs = 0;
    config.leaseSeconds = 1;
    config.maxAttempts = 2;
    config.retryBackoffMs = 0;
    config.artifactDir = root + "/artifacts";
    std::string flowId;
    std::string jobId;
    std::string firstLease;
    {
        auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
        controller::Controller controller(config, clock, store);
        controller.start();
        http::HttpClient client("127.0.0.1", controller.port());
        const auto request = oneNodeRequest("event-restart", 2);
        const auto submitted = client.post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(request.flow)
                + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}");
        ASSERT_EQ(201, submitted.status);
        flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
        ASSERT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\",\"protocol_version\":1,"
            "\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client.post("/v1/runners/r1/lease", "{\"slots\":1}");
        ASSERT_EQ(200, leased.status);
        const auto leaseDoc = agent::parseJsonObject(leased.body);
        jobId = leaseDoc["jobs"][0]["id"].GetString();
        firstLease = leaseDoc["jobs"][0]["lease_id"].GetString();
        const auto failed = client.post(
            "/v1/jobs/" + jobId + "/complete",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + firstLease
            + "\",\"success\":false,\"error\":\"retry\"}");
        ASSERT_EQ(200, failed.status) << failed.body;
        sdk::ClientConfig sdkConfig;
        sdkConfig.host = "127.0.0.1";
        sdkConfig.port = controller.port();
        sdk::Client sdk(sdkConfig);
        const auto event = usageInput("brain.fixture", "same", "tokens",
                                      "measured", true, 600);
        ASSERT_TRUE(sdk.reportUsage(jobId, firstLease, "r1", event).ok);
        clock->advance(100);
        controller.stop();
    }
    std::string secondLease;
    {
        auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
        controller::Controller controller(config, clock, store);
        controller.start();
        http::HttpClient client("127.0.0.1", controller.port());
        ASSERT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\",\"protocol_version\":1,"
            "\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client.post("/v1/runners/r1/lease", "{\"slots\":1}");
        ASSERT_EQ(200, leased.status) << leased.body;
        ASSERT_EQ(1u, agent::parseJsonObject(leased.body)["jobs"].Size());
        secondLease = agent::parseJsonObject(leased.body)["jobs"][0]["lease_id"].GetString();
        sdk::ClientConfig sdkConfig;
        sdkConfig.host = "127.0.0.1";
        sdkConfig.port = controller.port();
        sdk::Client sdk(sdkConfig);
        const auto event = usageInput("brain.fixture", "same", "tokens",
                                      "measured", true, 600);
        EXPECT_EQ(409, sdk.reportUsage(jobId, secondLease, "r1", event).status);
        auto summary = sdk.flowUsage(flowId);
        ASSERT_TRUE(summary.ok) << summary.body;
        EXPECT_EQ(600, summary.knownTotal);
        EXPECT_EQ(1, summary.conflictCount);
        EXPECT_EQ(1, summary.reportedAttempts);
        EXPECT_EQ(1, summary.missingAttempts);
        clock->advance(100);
        controller.stop();
    }
    {
        auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
        controller::Controller controller(config, clock, store);
        controller.start();
        sdk::ClientConfig sdkConfig;
        sdkConfig.host = "127.0.0.1";
        sdkConfig.port = controller.port();
        sdk::Client sdk(sdkConfig);
        const auto summary = sdk.flowUsage(flowId);
        ASSERT_TRUE(summary.ok) << summary.body;
        EXPECT_EQ(600, summary.knownTotal);
        EXPECT_EQ(1, summary.conflictCount);
        EXPECT_EQ(2, summary.attemptCount);
        EXPECT_NE(std::string::npos,
                  summary.body.find("event_already_attributed"));
        const auto event = usageInput("brain.fixture", "same", "tokens",
                                      "measured", true, 600);
        EXPECT_EQ(409, sdk.reportUsage(jobId, secondLease, "r1", event).status);
        controller.stop();
    }
    std::filesystem::remove_all(root);
}

TEST(UsageSqliteTest, DuplicateDeliveryDoesNotGrowStorage)
{
    const std::string root = "/tmp/takt_usage_growth_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/state.sqlite";
    controller::Controller::Config config;
    config.port = 0;
    config.tickMs = 0;
    config.artifactDir = root + "/artifacts";
    auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
    controller::Controller controller(
        config, std::make_shared<agent::SystemClock>(), store);
    controller.start();
    http::HttpClient client("127.0.0.1", controller.port());
    const auto request = oneNodeRequest("growth");
    const auto submitted = client.post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(request.flow)
            + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}");
    ASSERT_EQ(201, submitted.status);
    const std::string flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(client.post(
        "/v1/runners/register",
        "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\",\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\"]}").ok);
    ASSERT_EQ(200, client.post("/v1/runners/r1/lease", "{\"slots\":1}").status);
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdk::Client sdk(sdkConfig);
    auto usage = sdk.flowUsage(flowId);
    ASSERT_TRUE(usage.ok) << usage.body;
    ASSERT_EQ(1u, usage.attempts.size());
    const std::string jobId = usage.attempts[0].jobId;
    const std::string leaseId = usage.attempts[0].leaseId;
    auto input = usageInput("sim", "G1", "tokens", "measured", true, 100);
    ASSERT_TRUE(sdk.reportUsage(jobId, leaseId, "r1", input).ok);
    auto totalBytes = [&]() -> std::uintmax_t {
        std::uintmax_t bytes = 0;
        for (const std::string& suffix : {"", "-wal", "-shm"}) {
            std::error_code error;
            const auto size = std::filesystem::file_size(dbPath + suffix, error);
            if (!error)
                bytes += size;
        }
        return bytes;
    };
    const auto baseline = totalBytes();
    for (int i = 0; i < 100; ++i) {
        const auto response = sdk.reportUsage(jobId, leaseId, "r1", input);
        ASSERT_TRUE(response.ok) << response.body;
    }
    EXPECT_EQ(baseline, totalBytes());
    // A repeated conflicting report is also deduplicated rather than stored
    // as a new row on every delivery.
    auto conflict = input;
    conflict.total = 101;
    ASSERT_EQ(409, sdk.reportUsage(jobId, leaseId, "r1", conflict).status);
    const auto afterFirstConflict = totalBytes();
    for (int i = 0; i < 100; ++i)
        EXPECT_EQ(409, sdk.reportUsage(jobId, leaseId, "r1", conflict).status);
    EXPECT_EQ(afterFirstConflict, totalBytes());
    controller.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageSqliteTest, EffectiveUsageValidityAndUnreadableRecordsPersistAcrossRestart)
{
    const std::string root = "/tmp/takt_usage_f7_sqlite_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/state.sqlite";
    const std::string artifactDir = root + "/artifacts";
    const std::string hash =
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    controller::Controller::Config config;
    config.port = 0;
    config.tickMs = 0;
    config.leaseSeconds = 10;
    config.artifactDir = artifactDir;
    auto startController = [&]() {
        auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
        auto controller = std::make_unique<controller::Controller>(
            config, std::make_shared<agent::SystemClock>(), store);
        controller->start();
        return controller;
    };
    struct Completed {
        std::string flowId;
        std::string jobId;
        std::string leaseId;
        std::string runnerId;
        std::string artifactKey;
        std::string receipt;
    };
    auto createCompleted = [&](std::uint16_t port, const std::string& name,
                               std::size_t modelLen) {
        http::HttpClient client("127.0.0.1", port);
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = std::string(modelLen, 'a');
        agent::FlowNode node;
        node.id = "job";
        node.agentId = "worker";
        node.maxAttempts = 1;
        agent::FlowSpec spec;
        spec.name = name;
        spec.nodes = {node};
        const auto submitted = client.post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(worker) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        Completed completed;
        completed.flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
        completed.runnerId = "r-" + name;
        EXPECT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"" + completed.runnerId + "\",\"slots\":1,\"runtime\":\"fake\","
            "\"protocol_version\":1,\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client.post(
            "/v1/runners/" + completed.runnerId + "/lease", "{\"slots\":1}");
        EXPECT_EQ(200, leased.status);
        const auto leaseDoc = agent::parseJsonObject(leased.body);
        EXPECT_EQ(1u, leaseDoc["jobs"].Size());
        completed.jobId = leaseDoc["jobs"][0]["id"].GetString();
        completed.leaseId = leaseDoc["jobs"][0]["lease_id"].GetString();
        completed.artifactKey =
            "jobs/" + completed.jobId + "/" + completed.leaseId + "/result";
        EXPECT_TRUE(client.request("PUT", "/v1/artifacts/" + completed.artifactKey,
                                   "abc").ok);
        const auto done = client.post(
            "/v1/jobs/" + completed.jobId + "/complete",
            "{\"runner_id\":\"" + completed.runnerId + "\",\"lease_id\":\""
                + completed.leaseId + "\",\"success\":true,\"result_uri\":"
                  "\"artifact://" + completed.artifactKey
                + "\",\"result_sha256\":\"" + hash + "\",\"result_size\":3}");
        EXPECT_EQ(200, done.status) << done.body;
        const auto receipt = client.get("/v1/jobs/" + completed.jobId
            + "/receipt?lease_id=" + completed.leaseId);
        EXPECT_EQ(200, receipt.status);
        completed.receipt = receipt.body;
        return completed;
    };
    auto sdkFor = [&](std::uint16_t port) {
        sdk::ClientConfig sdkConfig;
        sdkConfig.host = "127.0.0.1";
        sdkConfig.port = port;
        return sdk::Client(sdkConfig);
    };

    Completed flow257;
    Completed flow256;
    Completed unreadable;
    {
        auto controller = startController();
        auto sdk = sdkFor(controller->port());
        flow257 = createCompleted(controller->port(), "sqlite-257", 257);
        flow256 = createCompleted(controller->port(), "sqlite-256", 256);
        unreadable = createCompleted(controller->port(), "sqlite-corrupt", 16);
        auto omitted = usageInput("brain.fixture", "E-local", "tokens",
                                  "measured", true, 600);
        omitted.model.clear();
        omitted.occurredAtMs = 3201;
        EXPECT_EQ(400, sdk.reportUsage(flow257.jobId, flow257.leaseId,
                                       flow257.runnerId, omitted).status);
        auto summary = sdk.flowUsage(flow257.flowId);
        ASSERT_TRUE(summary.ok);
        EXPECT_EQ(0, summary.reportedAttempts);
        EXPECT_EQ(1, summary.missingAttempts);
        auto explicitGood = omitted;
        explicitGood.model = "known";
        explicitGood.total = 901;
        ASSERT_TRUE(sdk.reportUsage(flow257.jobId, flow257.leaseId,
                                    flow257.runnerId, explicitGood).ok);
        auto omitted256 = usageInput("brain.fixture", "E-256", "tokens",
                                     "measured", true, 600);
        omitted256.model.clear();
        ASSERT_TRUE(sdk.reportUsage(flow256.jobId, flow256.leaseId,
                                    flow256.runnerId, omitted256).ok);
        controller->stop();
    }
    {
        auto controller = startController();
        auto sdk = sdkFor(controller->port());
        auto summary257 = sdk.flowUsage(flow257.flowId);
        ASSERT_TRUE(summary257.ok);
        EXPECT_EQ(901, summary257.knownTotal);
        EXPECT_TRUE(summary257.complete);
        auto summary256 = sdk.flowUsage(flow256.flowId);
        ASSERT_TRUE(summary256.ok);
        EXPECT_EQ(600, summary256.knownTotal);
        EXPECT_TRUE(summary256.complete);
        auto replay256 = usageInput("brain.fixture", "E-256", "tokens",
                                    "measured", true, 600);
        replay256.model.clear();
        ASSERT_TRUE(sdk.reportUsage(flow256.jobId, flow256.leaseId,
                                    flow256.runnerId, replay256).ok);
        auto changed = usageInput("brain.fixture", "E-256", "tokens",
                                  "measured", true, 901);
        changed.model = "known";
        EXPECT_EQ(409, sdk.reportUsage(flow256.jobId, flow256.leaseId,
                                       flow256.runnerId, changed).status);
        summary256 = sdk.flowUsage(flow256.flowId);
        EXPECT_EQ(600, summary256.knownTotal);
        EXPECT_EQ(1, summary256.conflictCount);
        auto changed257 = usageInput("brain.fixture", "E-local", "tokens",
                                     "measured", true, 902);
        changed257.model = "known";
        EXPECT_EQ(409, sdk.reportUsage(flow257.jobId, flow257.leaseId,
                                       flow257.runnerId, changed257).status);
        summary257 = sdk.flowUsage(flow257.flowId);
        EXPECT_EQ(901, summary257.knownTotal);
        EXPECT_EQ(1, summary257.conflictCount);
        http::HttpClient client("127.0.0.1", controller->port());
        EXPECT_EQ(flow257.receipt, client.get(
            "/v1/jobs/" + flow257.jobId + "/receipt?lease_id="
            + flow257.leaseId).body);
        EXPECT_EQ("abc", client.get(
            "/v1/artifacts/" + flow257.artifactKey).body);
        controller->stop();
    }
    // Write an unreadable legacy usage row (a 257-byte model was accepted by
    // the old SQLite path, then fails validation on read).
    const std::string corruptJson =
        "{\"source\":\"brain.fixture\",\"event_id\":\"E-old\",\"model\":\""
        + std::string(257, 'a')
        + "\",\"unit\":\"tokens\",\"measure\":\"measured\",\"total\":600,"
          "\"details\":{},\"occurred_at_ms\":3201,\"received_at_ms\":1}";
    {
        sqlite3* db = nullptr;
        ASSERT_EQ(SQLITE_OK, sqlite3_open(dbPath.c_str(), &db));
        sqlite3_stmt* stmt = nullptr;
        ASSERT_EQ(SQLITE_OK, sqlite3_prepare_v2(db,
            "INSERT INTO usage_record(job_id, lease_id, usage_json) VALUES(?, ?, ?)",
            -1, &stmt, nullptr));
        sqlite3_bind_text(stmt, 1, unreadable.jobId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, unreadable.leaseId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 3, corruptJson.c_str(), -1, SQLITE_TRANSIENT);
        ASSERT_EQ(SQLITE_DONE, sqlite3_step(stmt));
        sqlite3_finalize(stmt);
        // Also insert the corresponding legacy event ownership row.
        ASSERT_EQ(SQLITE_OK, sqlite3_prepare_v2(db,
            "INSERT INTO usage_event(source, event_id, job_id, lease_id) VALUES(?, ?, ?, ?)",
            -1, &stmt, nullptr));
        sqlite3_bind_text(stmt, 1, "brain.fixture", -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, "E-old", -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 3, unreadable.jobId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 4, unreadable.leaseId.c_str(), -1, SQLITE_TRANSIENT);
        ASSERT_EQ(SQLITE_DONE, sqlite3_step(stmt));
        sqlite3_finalize(stmt);
        sqlite3_close(db);
    }
    auto readStoredUsage = [&]() {
        sqlite3* db = nullptr;
        sqlite3_open(dbPath.c_str(), &db);
        sqlite3_stmt* stmt = nullptr;
        sqlite3_prepare_v2(db,
            "SELECT usage_json FROM usage_record WHERE job_id=? AND lease_id=?",
            -1, &stmt, nullptr);
        sqlite3_bind_text(stmt, 1, unreadable.jobId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, unreadable.leaseId.c_str(), -1, SQLITE_TRANSIENT);
        std::string stored;
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const unsigned char* text = sqlite3_column_text(stmt, 0);
            if (text)
                stored = reinterpret_cast<const char*>(text);
        }
        sqlite3_finalize(stmt);
        sqlite3_close(db);
        return stored;
    };
    for (int restart = 0; restart < 2; ++restart) {
        auto controller = startController();
        auto sdk = sdkFor(controller->port());
        auto summary = sdk.flowUsage(unreadable.flowId);
        ASSERT_TRUE(summary.ok) << summary.body;
        EXPECT_EQ(1, summary.unreadableAttempts);
        EXPECT_EQ(0, summary.reportedAttempts);
        EXPECT_EQ(0, summary.missingAttempts);
        EXPECT_TRUE(summary.needsReview);
        EXPECT_FALSE(summary.complete);
        EXPECT_EQ("needs_review", summary.usageStatus);
        ASSERT_EQ(1u, summary.attempts.size());
        EXPECT_EQ("unreadable", summary.attempts[0].usageStatus);
        auto attempt = usageInput("brain.fixture", "E-new", "tokens",
                                  "measured", true, 700);
        attempt.model = "known";
        const auto blocked = sdk.reportUsage(unreadable.jobId,
                                             unreadable.leaseId,
                                             unreadable.runnerId, attempt);
        EXPECT_EQ(409, blocked.status) << blocked.body;
        EXPECT_NE(std::string::npos,
                  blocked.body.find("existing_usage_unreadable"));
        EXPECT_EQ(corruptJson, readStoredUsage());
        http::HttpClient client("127.0.0.1", controller->port());
        EXPECT_EQ(unreadable.receipt, client.get(
            "/v1/jobs/" + unreadable.jobId + "/receipt?lease_id="
            + unreadable.leaseId).body);
        EXPECT_EQ("abc", client.get(
            "/v1/artifacts/" + unreadable.artifactKey).body);
        controller->stop();
    }
    {
        // Other business traffic still succeeds while the corrupt record is
        // kept for review.
        auto controller = startController();
        auto sdk = sdkFor(controller->port());
        auto healthy = createCompleted(controller->port(), "healthy", 8);
        auto healthyUsage = usageInput("brain.fixture", "H-1", "tokens",
                                       "measured", true, 123);
        healthyUsage.model = "known";
        ASSERT_TRUE(sdk.reportUsage(healthy.jobId, healthy.leaseId,
                                    healthy.runnerId, healthyUsage).ok);
        const auto healthySummary = sdk.flowUsage(healthy.flowId);
        ASSERT_TRUE(healthySummary.ok);
        EXPECT_EQ(123, healthySummary.knownTotal);
        EXPECT_TRUE(healthySummary.complete);
        controller->stop();
    }
    std::filesystem::remove_all(root);
}

TEST(UsageSqliteTest, ControlCharactersRejectedInSqliteToo)
{
    const std::string root = "/tmp/takt_usage_controls_sqlite_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/state.sqlite";
    controller::Controller::Config config;
    config.port = 0;
    config.tickMs = 0;
    config.leaseSeconds = 10;
    config.artifactDir = root + "/artifacts";
    auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
    controller::Controller controller(
        config, std::make_shared<agent::SystemClock>(), store);
    controller.start();
    http::HttpClient client("127.0.0.1", controller.port());
    const auto request = oneNodeRequest("controls-sqlite");
    const auto submitted = client.post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(request.flow)
            + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}");
    ASSERT_EQ(201, submitted.status);
    const std::string flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(client.post(
        "/v1/runners/register",
        "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\",\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\"]}").ok);
    ASSERT_EQ(200, client.post("/v1/runners/r1/lease", "{\"slots\":1}").status);
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdk::Client sdk(sdkConfig);
    auto summary = sdk.flowUsage(flowId);
    ASSERT_TRUE(summary.ok);
    ASSERT_EQ(1u, summary.attempts.size());
    const std::string jobId = summary.attempts[0].jobId;
    const std::string leaseId = summary.attempts[0].leaseId;
    auto rawPost = [&](const std::string& usageJson) {
        return client.post(
            "/v1/jobs/" + jobId + "/usage",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + leaseId
                + "\",\"usage\":" + usageJson + "}");
    };
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"brain.fixture\",\"event_id\":\"E1\",\"unit\":\"tokens\","
        "\"measure\":\"measured\",\"model\":\"known\",\"total\":600,"
        "\"details\":{\"input\":2,\"input\\u0000extra\":4}}").status);
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"s\",\"event_id\":\"a\\u001fb\",\"unit\":\"tokens\","
        "\"measure\":\"measured\",\"model\":\"known\",\"total\":10}").status);
    EXPECT_EQ(400, rawPost(
        "{\"source\":\"s\\u001fa\",\"event_id\":\"b\",\"unit\":\"tokens\","
        "\"measure\":\"measured\",\"model\":\"known\",\"total\":10}").status);
    summary = sdk.flowUsage(flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(0, summary.reportedAttempts);
    EXPECT_EQ(1, summary.missingAttempts);
    EXPECT_EQ(0, summary.conflictCount);
    auto valid = usageInput("brain.fixture", "ok", "tokens", "measured", true,
                            88, "known");
    ASSERT_TRUE(sdk.reportUsage(jobId, leaseId, "r1", valid).ok);
    controller.stop();
    auto store2 = std::make_shared<agent::SqliteStateStore>(dbPath);
    controller::Controller controller2(
        config, std::make_shared<agent::SystemClock>(), store2);
    controller2.start();
    sdkConfig.port = controller2.port();
    sdk::Client sdk2(sdkConfig);
    summary = sdk2.flowUsage(flowId);
    ASSERT_TRUE(summary.ok);
    EXPECT_EQ(88, summary.knownTotal);
    EXPECT_TRUE(summary.complete);
    EXPECT_EQ(0, summary.conflictCount);
    controller2.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageSqliteTest, OldDatabaseOpensAndMarksHistoricalDenominatorGap)
{
    const std::string root = "/tmp/takt_usage_legacy_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/legacy.sqlite";
    const std::string flowId = "flow-legacy";
    const std::string jobId = "job-legacy";
    agent::FlowNode oldNode;
    oldNode.id = "job";
    oldNode.agentId = "worker";
    oldNode.maxAttempts = 1;
    agent::FlowSpec oldSpec;
    oldSpec.name = "old";
    oldSpec.nodes = {oldNode};
    agent::Flow oldFlow;
    oldFlow.id = flowId;
    oldFlow.spec = oldSpec;
    oldFlow.status = agent::FlowStatus::Succeeded;
    oldFlow.createdAtMs = 1;
    oldFlow.updatedAtMs = 2;
    agent::Job oldJob;
    oldJob.id = jobId;
    oldJob.flowId = flowId;
    oldJob.nodeId = "job";
    oldJob.agentSpecId = "worker";
    oldJob.runtime = "fake";
    oldJob.model = "old-model";
    oldJob.status = agent::JobStatus::Succeeded;
    oldJob.attempts = 2;
    oldJob.maxAttempts = 2;
    oldJob.createdAtMs = 1;
    oldJob.updatedAtMs = 2;
    oldJob.startedAtMs = 1;
    oldJob.finishedAtMs = 2;
    oldJob.completedLeaseId = "old-lease-2";
    oldJob.idempotencyKey = flowId + "/job";
    const std::string flowJson = agent::toJson(oldFlow);
    const std::string jobJson = agent::toJson(oldJob);
    {
        sqlite3* db = nullptr;
        ASSERT_EQ(SQLITE_OK, sqlite3_open(dbPath.c_str(), &db));
        ASSERT_EQ(SQLITE_OK, sqlite3_exec(db,
            "CREATE TABLE flow (flow_id TEXT PRIMARY KEY, flow_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT '');"
            "CREATE TABLE flow_idempotency (key TEXT PRIMARY KEY, flow_id TEXT NOT NULL, digest TEXT NOT NULL DEFAULT '');"
            "CREATE TABLE job (job_id TEXT PRIMARY KEY, flow_id TEXT NOT NULL, job_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT '', available_at_ms INTEGER NOT NULL DEFAULT 0);"
            "CREATE TABLE event (seq INTEGER PRIMARY KEY AUTOINCREMENT, flow_id TEXT NOT NULL, event_json TEXT NOT NULL);"
            "CREATE TABLE runner (runner_id TEXT PRIMARY KEY, runner_json TEXT NOT NULL);"
            "CREATE TABLE attempt_receipt (job_id TEXT NOT NULL, lease_id TEXT NOT NULL, job_json TEXT NOT NULL, PRIMARY KEY(job_id, lease_id));"
            "CREATE TABLE pending_flow (flow_id TEXT PRIMARY KEY);",
            nullptr, nullptr, nullptr));
        std::string sql = "INSERT INTO flow(flow_id,flow_json,status) VALUES('" + flowId
            + "','" + flowJson + "','succeeded');";
        ASSERT_EQ(SQLITE_OK, sqlite3_exec(db, sql.c_str(), nullptr, nullptr, nullptr));
        sql = "INSERT INTO job(job_id,flow_id,job_json,status,available_at_ms) VALUES('"
            + jobId + "','" + flowId + "','" + jobJson + "','succeeded',0);";
        ASSERT_EQ(SQLITE_OK, sqlite3_exec(db, sql.c_str(), nullptr, nullptr, nullptr));
        sqlite3_close(db);
    }
    controller::Controller::Config config;
    config.port = 0;
    config.tickMs = 0;
    auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
    ASSERT_TRUE(store->ok());
    controller::Controller controller(
        config, std::make_shared<agent::SystemClock>(), store);
    controller.start();
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdk::Client sdk(sdkConfig);
    const auto result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok) << result.error << result.body;
    EXPECT_EQ(0, result.attemptCount);
    EXPECT_FALSE(result.denominatorComplete);
    EXPECT_EQ(2, result.historicalUnrecordedAttempts);
    EXPECT_FALSE(result.complete);
    controller.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageSqliteTest, AttemptStatesExpireAndCancelAndStayQueryable)
{
    const std::string root = "/tmp/takt_usage_states_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string dbPath = root + "/state.sqlite";
    auto clock = std::make_shared<agent::ManualClock>(1700000000000LL);
    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 1;
    config.tickMs = 0;
    config.maxAttempts = 2;
    config.retryBackoffMs = 0;
    auto store = std::make_shared<agent::SqliteStateStore>(dbPath);
    controller::Controller controller(config, clock, store);
    controller.start();
    http::HttpClient client("127.0.0.1", controller.port());
    const auto request = oneNodeRequest("states", 2);
    const auto submitted = client.post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(request.flow)
            + ",\"agents\":[" + agent::toJson(request.agents[0]) + "]}");
    ASSERT_EQ(201, submitted.status);
    const std::string flowId = agent::parseJsonObject(submitted.body)["id"].GetString();
    ASSERT_TRUE(client.post(
        "/v1/runners/register",
        "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\",\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\"]}").ok);
    ASSERT_EQ(200, client.post("/v1/runners/r1/lease", "{\"slots\":1}").status);
    clock->advance(2000);
    controller.scheduler().tick();
    const auto second = client.post("/v1/runners/r1/lease", "{\"slots\":1}");
    ASSERT_EQ(200, second.status);
    ASSERT_EQ(1u, agent::parseJsonObject(second.body)["jobs"].Size());
    const std::string secondLease =
        agent::parseJsonObject(second.body)["jobs"][0]["lease_id"].GetString();
    ASSERT_FALSE(secondLease.empty());
    ASSERT_EQ(200, client.post("/v1/flows/" + flowId + "/cancel", "{}").status);

    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdk::Client sdk(sdkConfig);
    auto result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok) << result.body;
    EXPECT_EQ(2, result.attemptCount);
    EXPECT_TRUE(result.denominatorComplete);
    ASSERT_EQ(2u, result.attempts.size());
    EXPECT_EQ("expired", result.attempts[0].state);
    EXPECT_EQ("canceled", result.attempts[1].state);
    EXPECT_EQ(2, result.missingAttempts);
    EXPECT_FALSE(result.complete);

    // Late usage for an old expired lease is accepted without changing state.
    const std::string jobId = agent::parseJsonObject(second.body)["jobs"][0]["id"].GetString();
    const std::string firstLease = result.attempts[0].leaseId;
    const auto late = usageInput("late-sim", "OLD1", "tokens", "measured", true, 77);
    ASSERT_TRUE(sdk.reportUsage(jobId, firstLease, "r1", late).ok);
    result = sdk.flowUsage(flowId);
    ASSERT_TRUE(result.ok);
    EXPECT_EQ(1, result.reportedAttempts);
    EXPECT_EQ(77, result.knownTotal);
    EXPECT_EQ("expired", result.attempts[0].state);
    EXPECT_EQ("canceled", result.attempts[1].state);
    controller.stop();
    std::filesystem::remove_all(root);
}
#endif

#ifdef TAKT_HAS_CAPSULE
class StrictUsageRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = "{\"fields\":{\"n\":1},\"warnings\":[\"w\"]}";
        result.usage.present = true;
        result.usage.source = "offline-runtime";
        result.usage.event_id = "S1";
        result.usage.model = "capsule-sim";
        result.usage.unit = "tokens";
        result.usage.measure = "measured";
        result.usage.has_total = true;
        result.usage.total = 42;
        return result;
    }
};

class ScriptedCapsuleRuntime final : public capsule::sdk::AgentRuntime {
public:
    enum class Mode { Success, FailOnce, NoUsage, InvalidUsage, ControlUsage };
    explicit ScriptedCapsuleRuntime(Mode mode) : mode_(mode) {}

    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask& task,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        rapidjson::Document envelope;
        envelope.Parse(task.input_json.c_str());
        const int attempt = envelope.HasMember("attempt")
            ? envelope["attempt"].GetInt() : 1;
        result.output_json = mode_ == Mode::NoUsage
            ? "{\"output\":\"ok\",\"usage\":{\"source\":\"self\","
              "\"event_id\":\"FORGED\",\"unit\":\"tokens\","
              "\"measure\":\"measured\",\"total\":9999}}"
            : "{\"output\":\"ok\"}";
        if (mode_ == Mode::FailOnce && attempt == 1) {
            result.ok = false;
            result.error = "first attempt failed";
        } else {
            result.ok = true;
        }
        if (mode_ == Mode::InvalidUsage) {
            result.usage.present = true;
            result.usage.source = "offline-runtime";
            result.usage.event_id = "bad-1";
            result.usage.model = "capsule-sim";
            result.usage.unit = "tokens";
            result.usage.measure = "measured";
            result.usage.has_total = true;
            result.usage.total = -5;
        } else if (mode_ == Mode::ControlUsage) {
            result.usage.present = true;
            result.usage.source = "offline-runtime";
            result.usage.event_id = "control-1";
            result.usage.model = "capsule-sim";
            result.usage.unit = "tokens";
            result.usage.measure = "measured";
            result.usage.has_total = true;
            result.usage.total = 42;
            result.usage.details[std::string("a\0b", 3)] = 1;
        } else if (mode_ != Mode::NoUsage) {
            result.usage.present = true;
            result.usage.source = "offline-runtime";
            result.usage.event_id = "evt-" + std::to_string(attempt);
            result.usage.model = "capsule-sim";
            result.usage.unit = "tokens";
            result.usage.measure = "measured";
            result.usage.has_total = true;
            result.usage.total = attempt == 1 && mode_ == Mode::FailOnce ? 600 : 900;
            result.usage.details["input_tokens"] =
                attempt == 1 && mode_ == Mode::FailOnce ? 400 : 600;
            result.usage.details["output_tokens"] = 200;
        }
        return result;
    }
private:
    Mode mode_;
};

TEST(UsageCapsuleTest, RunnerPersistsTrustedUsageIndependentFromCompletion)
{
    const std::string root = "/tmp/takt_usage_capsule_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root + "/prompts");
    controller::Controller::Config config;
    config.port = 0;
    config.maxConcurrency = 2;
    config.leaseSeconds = 5;
    config.tickMs = 10;
    config.retryBackoffMs = 10;
    config.artifactDir = root + "/artifacts";
    controller::Controller controller(config);
    controller.start();

    runner::Runner::Config runnerConfig;
    runnerConfig.id = "capsule-r1";
    runnerConfig.host = "127.0.0.1";
    runnerConfig.port = controller.port();
    runnerConfig.slots = 2;
    runnerConfig.leaseSeconds = 2;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runnerConfig.promptHostDir = root + "/prompts";
    runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                 "sandbox:read-only", "network:none"};
    auto capsuleRuntime = std::make_shared<runner::CapsuleRuntime>(
        std::make_shared<ScriptedCapsuleRuntime>(
            ScriptedCapsuleRuntime::Mode::FailOnce),
        std::make_shared<runner::ControllerArtifactStore>(
            "127.0.0.1", controller.port()));
    runner::Runner runner(runnerConfig, capsuleRuntime);
    runner.start();

    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdkConfig.runtime = "capsule";
    sdkConfig.pollMs = 10;
    sdkConfig.flowTimeoutSeconds = 10;
    sdk::Client sdk(sdkConfig);
    sdk::FlowSpec spec;
    spec.name = "capsule-usage";
    sdk::FlowNodeSpec node;
    node.id = "job";
    node.agentId = "worker";
    spec.nodes = {node};
    const auto submitted = sdk.submitFlow(spec, "capsule-usage-key");
    ASSERT_TRUE(submitted.ok) << submitted.error;
    const auto finished = sdk.wait(submitted.flowId);
    ASSERT_TRUE(finished.ok) << finished.error;

    const auto usage = sdk.flowUsage(submitted.flowId);
    ASSERT_TRUE(usage.ok) << usage.body;
    EXPECT_EQ(2, usage.attemptCount);
    EXPECT_TRUE(usage.denominatorComplete);
    ASSERT_EQ(2u, usage.attempts.size());
    EXPECT_EQ("retry_scheduled", usage.attempts[0].decision);
    EXPECT_EQ(600, usage.attempts[0].total);
    EXPECT_EQ("offline-runtime", usage.attempts[0].source);
    EXPECT_EQ("accepted", usage.attempts[1].decision);
    EXPECT_EQ(900, usage.attempts[1].total);
    EXPECT_TRUE(usage.hasKnownTotal);
    EXPECT_EQ(1500, usage.knownTotal);
    EXPECT_TRUE(usage.complete);
    EXPECT_EQ("complete", usage.statusLabel);
    EXPECT_EQ(1, usage.totals.size());
    EXPECT_EQ("capsule-sim", usage.totals[0].model);
    EXPECT_EQ("tokens", usage.totals[0].unit);

    const auto resultArtifact = sdk.getArtifact(
        sdk::Client::artifactKey(finished.resultUri));
    ASSERT_TRUE(resultArtifact.ok);
    EXPECT_NE(std::string::npos, resultArtifact.body.find("\"output\":\"ok\""));
    runner.stop();
    controller.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageCapsuleTest, NoUsageAndDisabledReportingKeepDenominator)
{
    for (bool reporting : {true, false}) {
        const std::string root = "/tmp/takt_usage_disabled_"
            + std::to_string(static_cast<long long>(getpid())) + "_"
            + (reporting ? "no-usage" : "disabled");
        std::filesystem::remove_all(root);
        std::filesystem::create_directories(root + "/prompts");
        controller::Controller::Config config;
        config.port = 0;
        config.leaseSeconds = 5;
        config.tickMs = 10;
        config.artifactDir = root + "/artifacts";
        controller::Controller controller(config);
        controller.start();
        runner::Runner::Config runnerConfig;
        runnerConfig.id = "r-" + std::string(reporting ? "no-usage" : "disabled");
        runnerConfig.host = "127.0.0.1";
        runnerConfig.port = controller.port();
        runnerConfig.slots = 1;
        runnerConfig.leaseSeconds = 2;
        runnerConfig.pollMs = 10;
        runnerConfig.runtime = "capsule";
        runnerConfig.promptHostDir = root + "/prompts";
        runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                     "sandbox:read-only", "network:none"};
        runnerConfig.reportUsage = reporting;
        auto capsuleRuntime = std::make_shared<runner::CapsuleRuntime>(
            std::make_shared<ScriptedCapsuleRuntime>(
                reporting ? ScriptedCapsuleRuntime::Mode::NoUsage
                          : ScriptedCapsuleRuntime::Mode::Success),
            std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller.port()));
        runner::Runner runner(runnerConfig, capsuleRuntime);
        runner.start();
        sdk::ClientConfig sdkConfig;
        sdkConfig.host = "127.0.0.1";
        sdkConfig.port = controller.port();
        sdkConfig.runtime = "capsule";
        sdkConfig.pollMs = 10;
        sdkConfig.flowTimeoutSeconds = 10;
        sdk::Client sdk(sdkConfig);
        sdk::FlowSpec spec;
        spec.name = "usage-off";
        sdk::FlowNodeSpec node;
        node.id = "job";
        node.agentId = "worker";
        spec.nodes = {node};
        const auto submitted = sdk.submitFlow(spec, "usage-off-key");
        ASSERT_TRUE(submitted.ok) << submitted.error;
        ASSERT_TRUE(sdk.wait(submitted.flowId).ok);
        const auto usage = sdk.flowUsage(submitted.flowId);
        ASSERT_TRUE(usage.ok) << usage.body;
        EXPECT_EQ(1, usage.attemptCount);
        EXPECT_TRUE(usage.denominatorComplete);
        EXPECT_EQ(0, usage.reportedAttempts);
        EXPECT_EQ(1, usage.missingAttempts);
        EXPECT_FALSE(usage.hasKnownTotal);
        EXPECT_FALSE(usage.complete);
        EXPECT_EQ("incomplete", usage.statusLabel);
        runner.stop();
        controller.stop();
        std::filesystem::remove_all(root);
    }
}
TEST(UsageCapsuleTest, BadUsageReportDoesNotFailBusinessDecision)
{
    const std::string root = "/tmp/takt_usage_badreport_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root + "/prompts");
    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 5;
    config.tickMs = 10;
    config.artifactDir = root + "/artifacts";
    controller::Controller controller(config);
    controller.start();
    runner::Runner::Config runnerConfig;
    runnerConfig.id = "bad-usage-runner";
    runnerConfig.host = "127.0.0.1";
    runnerConfig.port = controller.port();
    runnerConfig.slots = 1;
    runnerConfig.leaseSeconds = 2;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runnerConfig.promptHostDir = root + "/prompts";
    runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                 "sandbox:read-only", "network:none"};
    runner::Runner runner(runnerConfig,
        std::make_shared<runner::CapsuleRuntime>(
            std::make_shared<ScriptedCapsuleRuntime>(
                ScriptedCapsuleRuntime::Mode::InvalidUsage),
            std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller.port())));
    runner.start();
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdkConfig.runtime = "capsule";
    sdkConfig.pollMs = 10;
    sdkConfig.flowTimeoutSeconds = 10;
    sdk::Client sdk(sdkConfig);
    sdk::FlowSpec spec;
    spec.name = "bad-usage";
    sdk::FlowNodeSpec node;
    node.id = "job";
    node.agentId = "worker";
    spec.nodes = {node};
    const auto submitted = sdk.submitFlow(spec, "bad-usage-key");
    ASSERT_TRUE(submitted.ok) << submitted.error;
    const auto finished = sdk.wait(submitted.flowId);
    ASSERT_TRUE(finished.ok) << finished.error;
    const auto usage = sdk.flowUsage(submitted.flowId);
    ASSERT_TRUE(usage.ok) << usage.body;
    EXPECT_EQ(1, usage.attemptCount);
    EXPECT_EQ(0, usage.reportedAttempts);
    EXPECT_EQ(1, usage.missingAttempts);
    EXPECT_EQ("accepted", usage.attempts[0].decision);
    EXPECT_EQ("unavailable", usage.usageStatus);
    EXPECT_FALSE(usage.complete);
    runner.stop();
    controller.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageCapsuleTest, RunnerSenderRejectsControlCharactersWithoutTruncation)
{
    const std::string root = "/tmp/takt_usage_control_sender_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root + "/prompts");
    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 5;
    config.tickMs = 10;
    config.artifactDir = root + "/artifacts";
    controller::Controller controller(config);
    controller.start();
    runner::Runner::Config runnerConfig;
    runnerConfig.id = "control-sender";
    runnerConfig.host = "127.0.0.1";
    runnerConfig.port = controller.port();
    runnerConfig.slots = 1;
    runnerConfig.leaseSeconds = 2;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runnerConfig.promptHostDir = root + "/prompts";
    runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                 "sandbox:read-only", "network:none"};
    runner::Runner runner(runnerConfig,
        std::make_shared<runner::CapsuleRuntime>(
            std::make_shared<ScriptedCapsuleRuntime>(
                ScriptedCapsuleRuntime::Mode::ControlUsage),
            std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller.port())));
    runner.start();
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdkConfig.runtime = "capsule";
    sdkConfig.pollMs = 10;
    sdkConfig.flowTimeoutSeconds = 10;
    sdk::Client sdk(sdkConfig);
    sdk::FlowSpec spec;
    spec.name = "control-sender";
    sdk::FlowNodeSpec node;
    node.id = "job";
    node.agentId = "worker";
    spec.nodes = {node};
    const auto submitted = sdk.submitFlow(spec, "control-sender-key");
    ASSERT_TRUE(submitted.ok) << submitted.error;
    ASSERT_TRUE(sdk.wait(submitted.flowId).ok);
    const auto usage = sdk.flowUsage(submitted.flowId);
    ASSERT_TRUE(usage.ok) << usage.body;
    EXPECT_EQ(1, usage.attemptCount);
    EXPECT_EQ(0, usage.reportedAttempts);
    EXPECT_EQ(1, usage.missingAttempts);
    EXPECT_FALSE(usage.complete);
    runner.stop();
    controller.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageCapsuleTest, StrictNamedOutputAndUsageStayIndependent)
{
    const std::string root = "/tmp/takt_usage_strict_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root + "/prompts");
    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 5;
    config.tickMs = 10;
    config.artifactDir = root + "/artifacts";
    controller::Controller controller(config);
    controller.start();
    auto runtime = std::make_shared<StrictUsageRuntime>();
    runner::Runner::Config runnerConfig;
    runnerConfig.id = "strict-r";
    runnerConfig.host = "127.0.0.1";
    runnerConfig.port = controller.port();
    runnerConfig.slots = 1;
    runnerConfig.leaseSeconds = 2;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runnerConfig.promptHostDir = root + "/prompts";
    runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                 "sandbox:read-only", "network:none"};
    runner::Runner runner(runnerConfig,
        std::make_shared<runner::CapsuleRuntime>(runtime,
            std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller.port())));
    runner.start();
    sdk::ClientConfig sdkConfig;
    sdkConfig.host = "127.0.0.1";
    sdkConfig.port = controller.port();
    sdkConfig.runtime = "capsule";
    sdkConfig.pollMs = 10;
    sdkConfig.flowTimeoutSeconds = 10;
    sdk::Client sdk(sdkConfig);
    sdk::FlowSpec spec;
    spec.name = "strict-usage";
    sdk::FlowNodeSpec node;
    node.id = "job";
    node.agentId = "worker";
    node.outputs = {"fields", "warnings"};
    node.requires = {"named-outputs.v1"};
    spec.nodes = {node};
    spec.outputs["fields"] = sdk::FlowOutputSpec{"job", "fields"};
    const auto submitted = sdk.submitFlow(spec, "strict-usage-key");
    ASSERT_TRUE(submitted.ok) << submitted.error;
    const auto finished = sdk.wait(submitted.flowId);
    ASSERT_TRUE(finished.ok) << finished.error;
    const auto fields = sdk.getArtifact(
        sdk::Client::artifactKey(finished.outputs.at("fields")));
    ASSERT_TRUE(fields.ok);
    EXPECT_EQ("{\"n\":1}", fields.body);
    const auto usage = sdk.flowUsage(submitted.flowId);
    ASSERT_TRUE(usage.ok);
    EXPECT_TRUE(usage.complete);
    EXPECT_EQ(42, usage.knownTotal);
    EXPECT_EQ("accepted", usage.attempts[0].decision);
    runner.stop();
    controller.stop();
    std::filesystem::remove_all(root);
}

TEST(UsageCapsuleTest, ProcessOutputCannotSelfReportUsage)
{
    capsule::sdk::ProcessSpec process;
    process.executable = "/bin/sh";
    process.args = {
        "-c",
        "printf '%s' '{\"output\":\"ok\",\"usage\":{\"source\":\"body\","
        "\"event_id\":\"F1\",\"unit\":\"tokens\",\"measure\":\"measured\","
        "\"total\":9999}}'"
    };
    process.timeout_seconds = 5;
    capsule::sdk::ProcessAgentRuntime runtime(process);
    capsule::sdk::AgentSpec spec;
    spec.id = "agent";
    capsule::sdk::AgentTask task;
    task.input_json = "{}";
    capsule::sdk::ToolRegistry tools;
    capsule::sdk::Budget budget;
    capsule::sdk::TraceContext trace;
    capsule::sdk::AgentContext context{tools, budget, trace, []() { return false; }};
    const auto result = runtime.run(spec, task, context);
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_NE(std::string::npos, result.output_json.find("9999"));
    EXPECT_FALSE(result.usage.present);
}

#endif

} // namespace
