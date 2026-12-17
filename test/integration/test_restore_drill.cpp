#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <unistd.h>

#include "takt/agent/json.hpp"
#include "takt/agent/sqlite_store.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"

namespace {

using namespace takt;

TEST(RestoreDrillTest, RestoresStateAndArtifactsInAnEmptyRoot)
{
    const std::string root = "/tmp/takt_restore_drill_"
        + std::to_string(static_cast<long long>(getpid()));
    const std::string live = root + "/live";
    const std::string restored = root + "/restored";
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(live);
    std::filesystem::create_directories(restored);

    std::string flowId;
    std::string jobId;
    std::string leaseId;
    {
        controller::Controller::Config config;
        config.port = 0;
        config.leaseSeconds = 5;
        config.tickMs = 20;
        config.artifactDir = live + "/artifacts";
        auto store = std::make_shared<agent::SqliteStateStore>(live + "/state.sqlite");
        controller::Controller controller(
            config, std::make_shared<agent::SystemClock>(), store);
        controller.start();
        http::HttpClient client("127.0.0.1", controller.port());

        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = "model";
        agent::FlowNode node;
        node.id = "root";
        node.agentId = "worker";
        node.outputs = {"report"};
        agent::FlowSpec spec;
        spec.name = "restore";
        spec.nodes = {node};
        const auto submitted = client.post(
            "/v1/flows",
            "{\"idempotency_key\":\"restore/key\",\"flow\":"
                + agent::toJson(spec) + ",\"agents\":["
                + agent::toJson(worker) + "]}");
        ASSERT_EQ(201, submitted.status) << submitted.body;
        flowId = agent::parseJsonObject(submitted.body)["id"].GetString();

        ASSERT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"r1\",\"slots\":1,\"runtime\":\"fake\","
            "\"protocol_version\":1,\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client.post("/v1/runners/r1/lease", "{\"slots\":1}");
        ASSERT_EQ(200, leased.status) << leased.body;
        const auto leasedDoc = agent::parseJsonObject(leased.body);
        const auto& jobs = leasedDoc["jobs"];
        ASSERT_EQ(1u, jobs.Size());
        jobId = jobs[0]["id"].GetString();
        leaseId = jobs[0]["lease_id"].GetString();

        const std::string key = "jobs/" + jobId + "/report";
        ASSERT_TRUE(client.request("PUT", "/v1/artifacts/" + key, "abc").ok);
        const auto completed = client.post(
            "/v1/jobs/" + jobId + "/complete",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + leaseId
                + "\",\"success\":true,\"outputs\":{\"report\":{\"uri\":"
                  "\"artifact://" + key + "\",\"sha256\":"
                  "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
                  "\"size\":3}}}");
        ASSERT_EQ(200, completed.status) << completed.body;
        controller.stop();
    }

    std::filesystem::copy_file(live + "/state.sqlite", restored + "/state.sqlite");
    std::filesystem::copy(live + "/artifacts", restored + "/artifacts",
                          std::filesystem::copy_options::recursive);

    // Simulate a later write on the live instance after the rollback snapshot.
    {
        controller::Controller::Config config;
        config.port = 0;
        config.leaseSeconds = 5;
        config.tickMs = 0;
        config.artifactDir = live + "/artifacts";
        auto store = std::make_shared<agent::SqliteStateStore>(live + "/state.sqlite");
        controller::Controller controller(
            config, std::make_shared<agent::SystemClock>(), store);
        controller.start();
        http::HttpClient client("127.0.0.1", controller.port());
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = "model";
        agent::FlowNode node;
        node.id = "root";
        node.agentId = "worker";
        agent::FlowSpec spec;
        spec.name = "after-snapshot";
        spec.nodes = {node};
        const auto later = client.post(
            "/v1/flows",
            "{\"idempotency_key\":\"restore/later\",\"flow\":"
                + agent::toJson(spec) + ",\"agents\":["
                + agent::toJson(worker) + "]}");
        ASSERT_EQ(201, later.status) << later.body;
        controller.stop();
    }
    std::filesystem::remove_all(live);

    controller::Controller::Config config;
    config.port = 0;
    config.leaseSeconds = 5;
    config.tickMs = 0;
    config.artifactDir = restored + "/artifacts";
    auto store = std::make_shared<agent::SqliteStateStore>(restored + "/state.sqlite");
    controller::Controller controller(
        config, std::make_shared<agent::SystemClock>(), store);
    controller.start();
    http::HttpClient client("127.0.0.1", controller.port());

    const auto looked = client.get("/v1/flows?key=restore%2Fkey");
    ASSERT_EQ(200, looked.status) << looked.body;
    EXPECT_STREQ(flowId.c_str(),
                 agent::parseJsonObject(looked.body)["id"].GetString());

    const auto flow = client.get("/v1/flows/" + flowId);
    ASSERT_EQ(200, flow.status);
    const auto flowDoc = agent::parseJsonObject(flow.body);
    EXPECT_STREQ("succeeded", flowDoc["flow"]["status"].GetString());
    EXPECT_STREQ("available",
                 flowDoc["jobs"][0]["artifact_status"].GetString());

    const auto receipt = client.get(
        "/v1/jobs/" + jobId + "/receipt?lease_id=" + leaseId);
    ASSERT_EQ(200, receipt.status) << receipt.body;
    EXPECT_STREQ("accepted",
                 agent::parseJsonObject(receipt.body)["decision"].GetString());

    const auto artifact = client.get("/v1/artifacts/jobs/" + jobId + "/report");
    ASSERT_EQ(200, artifact.status) << artifact.body;
    EXPECT_EQ("abc", artifact.body);

    // The rollback snapshot does not contain writes made after the snapshot.
    const auto later = client.get("/v1/flows?key=restore%2Flater");
    EXPECT_EQ(404, later.status);

    controller.stop();
    std::filesystem::remove_all(root);
}


TEST(RestoreDrillTest, CorruptUpstreamBlocksDependentClaimAcrossRestart)
{
    const std::string root = "/tmp/takt_corrupt_claim_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    const std::string statePath = root + "/state.sqlite";
    const std::string artifactDir = root + "/artifacts";

    std::string flowId;
    std::string rootJobId;
    std::string artifactKey;
    auto startController = [&]() {
        controller::Controller::Config config;
        config.port = 0;
        config.leaseSeconds = 5;
        config.tickMs = 10;
        config.artifactDir = artifactDir;
        auto store = std::make_shared<agent::SqliteStateStore>(statePath);
        return std::make_unique<controller::Controller>(
            config, std::make_shared<agent::SystemClock>(), store);
    };

    auto first = startController();
    first->start();
    {
        http::HttpClient client("127.0.0.1", first->port());
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = "model";

        agent::FlowNode rootNode;
        rootNode.id = "root";
        rootNode.agentId = "worker";
        rootNode.outputs = {"report"};
        agent::FlowNode child;
        child.id = "child";
        child.agentId = "worker";
        child.dependsOn = {"root"};
        child.inputs["report"] = agent::FlowInputRef{"", "root", "report"};

        agent::FlowSpec spec;
        spec.name = "corrupt-upstream";
        spec.nodes = {rootNode, child};
        const auto submitted = client.post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(worker) + "]}");
        ASSERT_EQ(201, submitted.status) << submitted.body;
        flowId = agent::parseJsonObject(submitted.body)["id"].GetString();

        ASSERT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"r1\",\"slots\":4,\"runtime\":\"fake\","
            "\"protocol_version\":1,\"capabilities\":[\"task-envelope.v1\"]}").ok);
        const auto leased = client.post("/v1/runners/r1/lease", "{\"slots\":1}");
        ASSERT_EQ(200, leased.status) << leased.body;
        const auto leasedDoc = agent::parseJsonObject(leased.body);
        ASSERT_EQ(1u, leasedDoc["jobs"].Size());
        rootJobId = leasedDoc["jobs"][0]["id"].GetString();
        const std::string rootLease = leasedDoc["jobs"][0]["lease_id"].GetString();
        artifactKey = "jobs/" + rootJobId + "/report";
        ASSERT_TRUE(client.request("PUT", "/v1/artifacts/" + artifactKey, "abc").ok);
        const auto completed = client.post(
            "/v1/jobs/" + rootJobId + "/complete",
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + rootLease
                + "\",\"success\":true,\"outputs\":{\"report\":{\"uri\":"
                  "\"artifact://" + artifactKey + "\",\"sha256\":"
                  "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
                  "\"size\":3}}}");
        ASSERT_EQ(200, completed.status) << completed.body;

        auto rootStatus = [&](const std::string& body) {
            const auto document = agent::parseJsonObject(body);
            for (const auto& job : document["jobs"].GetArray()) {
                if (std::string(job["node_id"].GetString()) == "root")
                    return std::string(job["artifact_status"].GetString());
            }
            return std::string("absent");
        };
        auto detail = client.get("/v1/flows/" + flowId);
        ASSERT_EQ(200, detail.status) << detail.body;
        EXPECT_EQ("available", rootStatus(detail.body));

        // Same-length tamper: detail/download/claim must agree.
        {
            std::ofstream file(artifactDir + "/" + artifactKey,
                               std::ios::binary | std::ios::trunc);
            file << "xyz";
        }
        detail = client.get("/v1/flows/" + flowId);
        ASSERT_EQ(200, detail.status);
        EXPECT_EQ("corrupt", rootStatus(detail.body));
        const auto blocked = client.get("/v1/artifacts/" + artifactKey);
        EXPECT_EQ(409, blocked.status) << blocked.body;
        const auto none = client.post("/v1/runners/r1/lease", "{\"slots\":4}");
        ASSERT_EQ(200, none.status);
        EXPECT_EQ(0u, agent::parseJsonObject(none.body)["jobs"].Size());
    }
    first->stop();
    first.reset();

    // Restart from SQLite while still corrupt.
    auto second = startController();
    second->start();
    {
        http::HttpClient client("127.0.0.1", second->port());
        ASSERT_TRUE(client.post(
            "/v1/runners/register",
            "{\"id\":\"r1\",\"slots\":4,\"runtime\":\"fake\","
            "\"protocol_version\":1,\"capabilities\":[\"task-envelope.v1\"]}").ok);
        auto detail = client.get("/v1/flows/" + flowId);
        ASSERT_EQ(200, detail.status);
        std::string rootStatus = "absent";
        const auto detailDoc = agent::parseJsonObject(detail.body);
        for (const auto& job : detailDoc["jobs"].GetArray()) {
            if (std::string(job["node_id"].GetString()) == "root")
                rootStatus = job["artifact_status"].GetString();
        }
        EXPECT_EQ("corrupt", rootStatus);
        const auto blocked = client.get("/v1/artifacts/" + artifactKey);
        EXPECT_EQ(409, blocked.status) << blocked.body;
        const auto none = client.post("/v1/runners/r1/lease", "{\"slots\":4}");
        ASSERT_EQ(200, none.status);
        EXPECT_EQ(0u, agent::parseJsonObject(none.body)["jobs"].Size());

        // Restoring the original bytes makes the dependency claimable again.
        {
            std::ofstream file(artifactDir + "/" + artifactKey,
                               std::ios::binary | std::ios::trunc);
            file << "abc";
        }
        const auto claimed = client.post("/v1/runners/r1/lease", "{\"slots\":4}");
        ASSERT_EQ(200, claimed.status) << claimed.body;
        const auto claimedDoc = agent::parseJsonObject(claimed.body);
        ASSERT_EQ(1u, claimedDoc["jobs"].Size()) << claimed.body;
        EXPECT_STREQ("child", claimedDoc["jobs"][0]["node_id"].GetString());
        EXPECT_EQ("artifact://" + artifactKey,
                  std::string(claimedDoc["jobs"][0]["inputs"]["report"].GetString()));
    }
    second->stop();
    std::filesystem::remove_all(root);
}

} // namespace
