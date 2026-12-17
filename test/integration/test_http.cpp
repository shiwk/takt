#include <gtest/gtest.h>

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/write.hpp>
#include <rapidjson/document.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unistd.h>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/http/sha256.hpp"

namespace {

using namespace takt;

class HttpTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        controller::Controller::Config config;
        config.port = 0;
        config.maxConcurrency = 4;
        config.leaseSeconds = 10;
        config.tickMs = 0;
        config.maxAttempts = 2;
        config.retryBackoffMs = 10;
        artifactDir_ = "/tmp/takt_http_artifacts_"
            + std::to_string(static_cast<long long>(getpid()));
        config.artifactDir = artifactDir_;
        std::filesystem::remove_all(artifactDir_);

        clock_ = std::make_shared<agent::ManualClock>(1700000000000LL);
        controller_ = std::make_unique<controller::Controller>(config, clock_);
        controller_->start();
        client_ = std::make_unique<http::HttpClient>("127.0.0.1", controller_->port());
    }

    void TearDown() override
    {
        if (controller_)
            controller_->stop();
        std::filesystem::remove_all(artifactDir_);
    }

    std::string flowBody() const
    {
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = "model";

        agent::FlowNode root;
        root.id = "root";
        root.agentId = "worker";
        root.inputUri = "fake://ok";

        agent::FlowNode child;
        child.id = "child";
        child.agentId = "worker";
        child.dependsOn = {"root"};
        child.inputUri = "fake://ok";

        agent::FlowSpec spec;
        spec.name = "http-flow";
        spec.nodes = {root, child};

        return "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}";
    }

    std::string submitFlow()
    {
        const auto result = client_->post("/v1/flows", flowBody());
        EXPECT_TRUE(result.ok) << result.error;
        EXPECT_EQ(201, result.status) << result.body;
        if (!result.ok || result.status != 201)
            return {};

        const auto document = agent::parseJsonObject(result.body);
        const auto it = document.FindMember("id");
        if (it == document.MemberEnd() || !it->value.IsString())
            return {};
        return it->value.GetString();
    }

    struct LeasedJob {
        std::string id;
        std::string leaseId;
    };

    std::optional<LeasedJob> leaseJob(const std::string& runnerId)
    {
        const auto result = client_->post(
            "/v1/runners/" + runnerId + "/lease", "{\"slots\":1}");
        EXPECT_TRUE(result.ok) << result.error;
        EXPECT_EQ(200, result.status) << result.body;
        if (!result.ok || result.status != 200)
            return std::nullopt;

        const auto document = agent::parseJsonObject(result.body);
        const auto jobs = document.FindMember("jobs");
        if (jobs == document.MemberEnd() || !jobs->value.IsArray() || jobs->value.Empty())
            return std::nullopt;
        LeasedJob leased;
        leased.id = jobs->value[0]["id"].GetString();
        leased.leaseId = jobs->value[0]["lease_id"].GetString();
        return leased;
    }

    void registerRunner(const std::string& runnerId)
    {
        const auto result = client_->post(
            "/v1/runners/register",
            "{\"id\":\"" + runnerId + "\",\"slots\":1,\"runtime\":\"fake\"}");
        EXPECT_TRUE(result.ok) << result.error;
        EXPECT_EQ(200, result.status) << result.body;
    }

    std::string artifactDir_;
    std::shared_ptr<agent::ManualClock> clock_;
    std::unique_ptr<controller::Controller> controller_;
    std::unique_ptr<http::HttpClient> client_;
};

} // namespace

TEST_F(HttpTest, HealthEndpointResponds)
{
    const auto result = client_->get("/v1/health");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(200, result.status);
    const auto document = agent::parseJsonObject(result.body);
    EXPECT_STREQ("ok", document["status"].GetString());
}

TEST_F(HttpTest, ArtifactUploadAndDownload)
{
    const auto upload = client_->request(
        "PUT", "/v1/artifacts/inputs/energy.md", "prompt-body");
    ASSERT_TRUE(upload.ok) << upload.error;
    EXPECT_EQ(200, upload.status);
    EXPECT_NE(std::string::npos, upload.body.find("artifact://inputs/energy.md"));
    EXPECT_NE(std::string::npos, upload.body.find("\"size\":11"));

    const auto same = client_->request(
        "PUT", "/v1/artifacts/inputs/energy.md", "prompt-body");
    EXPECT_EQ(200, same.status);

    const auto conflict = client_->request(
        "PUT", "/v1/artifacts/inputs/energy.md", "different-body");
    EXPECT_EQ(409, conflict.status);

    const auto download = client_->get("/v1/artifacts/inputs/energy.md");
    ASSERT_TRUE(download.ok) << download.error;
    EXPECT_EQ(200, download.status);
    EXPECT_EQ("prompt-body", download.body);

    const auto missing = client_->get("/v1/artifacts/inputs/missing.md");
    EXPECT_EQ(404, missing.status);

    const auto escape = client_->get("/v1/artifacts/../secret");
    EXPECT_EQ(400, escape.status);
}

TEST(Sha256Test, MatchesKnownVectors)
{
    EXPECT_EQ("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
              http::sha256Hex(""));
    EXPECT_EQ("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
              http::sha256Hex("abc"));
    EXPECT_EQ("248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
              http::sha256Hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"));
}

TEST_F(HttpTest, CompletionVerifiesReportedArtifactIntegrity)
{
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());

    const auto upload = client_->request(
        "PUT", "/v1/artifacts/jobs/result-a", "abc");
    ASSERT_TRUE(upload.ok) << upload.error;

    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());

    const auto mismatched = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,"
              "\"result_uri\":\"artifact://jobs/result-a\","
              "\"result_sha256\":\"00\",\"result_size\":3}");
    EXPECT_EQ(409, mismatched.status) << mismatched.body;

    const auto accepted = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,"
              "\"result_uri\":\"artifact://jobs/result-a\","
              "\"result_sha256\":"
              "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
              "\"result_size\":3}");
    ASSERT_TRUE(accepted.ok) << accepted.error;
    EXPECT_EQ(200, accepted.status) << accepted.body;
}

TEST_F(HttpTest, PrunesOnlyUnreferencedArtifacts)
{
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/jobs/keep", "keep").ok);
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/jobs/drop", "drop").ok);

    agent::Job job;
    job.id = "job-keep";
    job.flowId = "flow-keep";
    job.resultUri = "artifact://jobs/keep";
    controller_->store().createJob(job);

    {
        std::ofstream temporary(artifactDir_ + "/staged.tmp.123");
        temporary << "partial";
    }

    EXPECT_GE(controller_->pruneArtifacts(std::chrono::seconds(0)), 2u);
    EXPECT_TRUE(client_->get("/v1/artifacts/jobs/keep").ok);
    EXPECT_EQ(404, client_->get("/v1/artifacts/jobs/drop").status);
    EXPECT_FALSE(std::filesystem::exists(artifactDir_ + "/staged.tmp.123"));
}

TEST_F(HttpTest, SlowPartialRequestDoesNotBlockOtherClients)
{
    namespace asio = boost::asio;
    using tcp = asio::ip::tcp;

    asio::io_context io;
    tcp::resolver resolver(io);
    tcp::socket slow(io);
    asio::connect(slow, resolver.resolve("127.0.0.1", std::to_string(controller_->port())));

    const std::string partial =
        "POST /v1/flows HTTP/1.1\r\n"
        "Host: 127.0.0.1\r\n"
        "Content-Length: 100\r\n\r\n"
        "{";
    asio::write(slow, asio::buffer(partial));

    const auto result = client_->get("/v1/health");
    EXPECT_TRUE(result.ok) << result.error;
    EXPECT_EQ(200, result.status);

    boost::system::error_code ignored;
    slow.close(ignored);
}

TEST_F(HttpTest, SubmitLeaseCompleteAndReadEvents)
{
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());

    auto flowResult = client_->get("/v1/flows/" + flowId);
    ASSERT_TRUE(flowResult.ok) << flowResult.error;
    ASSERT_EQ(200, flowResult.status);
    auto flowDocument = agent::parseJsonObject(flowResult.body);
    EXPECT_STREQ("queued", flowDocument["flow"]["status"].GetString());
    ASSERT_EQ(2u, flowDocument["jobs"].Size());

    registerRunner("r1");
    const auto firstJob = leaseJob("r1");
    ASSERT_TRUE(firstJob.has_value()) << flowResult.body;

    const auto heartbeat = client_->post(
        "/v1/jobs/" + firstJob->id + "/heartbeat",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + firstJob->leaseId + "\"}");
    ASSERT_TRUE(heartbeat.ok) << heartbeat.error;
    EXPECT_EQ(200, heartbeat.status) << heartbeat.body;

    const auto completed = client_->post(
        "/v1/jobs/" + firstJob->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + firstJob->leaseId + "\",\"success\":true,"
        "\"result_uri\":\"artifact://result\",\"error\":\"\"}");
    ASSERT_TRUE(completed.ok) << completed.error;
    EXPECT_EQ(200, completed.status) << completed.body;
    EXPECT_TRUE(agent::parseJsonObject(completed.body)["accepted"].GetBool());

    // The dependent becomes claimable only after the root succeeds.
    const auto secondJob = leaseJob("r1");
    ASSERT_TRUE(secondJob.has_value());
    EXPECT_NE(firstJob->id, secondJob->id);

    const auto secondCompleted = client_->post(
        "/v1/jobs/" + secondJob->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + secondJob->leaseId + "\",\"success\":true,"
        "\"result_uri\":\"artifact://result\",\"error\":\"\"}");
    ASSERT_TRUE(secondCompleted.ok) << secondCompleted.error;
    EXPECT_EQ(200, secondCompleted.status) << secondCompleted.body;

    flowResult = client_->get("/v1/flows/" + flowId);
    ASSERT_TRUE(flowResult.ok) << flowResult.error;
    flowDocument = agent::parseJsonObject(flowResult.body);
    EXPECT_STREQ("succeeded", flowDocument["flow"]["status"].GetString());

    const auto eventsResult = client_->get("/v1/flows/" + flowId + "/events");
    ASSERT_TRUE(eventsResult.ok) << eventsResult.error;
    EXPECT_EQ(200, eventsResult.status);
    const auto eventsDocument = agent::parseJsonObject(eventsResult.body);
    const auto events = eventsDocument.FindMember("events");
    ASSERT_TRUE(events != eventsDocument.MemberEnd());
    ASSERT_TRUE(events->value.IsArray());
    EXPECT_GE(events->value.Size(), 5u);

    bool sawStarted = false;
    bool sawSucceeded = false;
    std::uint64_t lastSeq = 0;
    for (const auto& event : events->value.GetArray()) {
        const std::string type = event["type"].GetString();
        if (type == "job.started")
            sawStarted = true;
        if (type == "job.succeeded")
            sawSucceeded = true;
        lastSeq = event["seq"].GetUint64();
    }
    EXPECT_TRUE(sawStarted);
    EXPECT_TRUE(sawSucceeded);

    const auto afterResult = client_->get(
        "/v1/flows/" + flowId + "/events?after=" + std::to_string(lastSeq));
    ASSERT_TRUE(afterResult.ok) << afterResult.error;
    const auto afterDocument = agent::parseJsonObject(afterResult.body);
    EXPECT_TRUE(afterDocument["events"].Empty());
}

TEST_F(HttpTest, StaleRunnerCannotCompleteAReclaimedJob)
{
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());
    registerRunner("r1");

    const auto jobId = leaseJob("r1");
    ASSERT_TRUE(jobId.has_value());

    // The controller clock is manual; moving past the lease and ticking is
    // equivalent to the controller's timer firing.
    clock_->advance(11000);
    controller_->scheduler().tick();

    const auto stale = client_->post(
        "/v1/jobs/" + jobId->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + jobId->leaseId + "\",\"success\":true,"
        "\"result_uri\":\"artifact://stale\",\"error\":\"\"}");
    ASSERT_TRUE(stale.ok) << stale.error;
    EXPECT_EQ(409, stale.status) << stale.body;
}

TEST_F(HttpTest, MalformedRequestsAreRejected)
{
    auto result = client_->post("/v1/flows", "{not json");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(400, result.status);

    result = client_->post(
        "/v1/flows",
        "{\"flow\":{\"name\":\"bad\",\"nodes\":[{\"id\":\"a\",\"agent_id\":\"missing\"}]},"
        "\"agents\":[]}");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(400, result.status);

    result = client_->get("/v1/flows/does-not-exist");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(404, result.status);

    result = client_->get("/v1/nope");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(404, result.status);

    result = client_->post("/v1/runners/register", "{\"slots\":1}");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(400, result.status);
}

TEST_F(HttpTest, CancelIsIdempotentlyRejectedAfterTheFlowEnds)
{
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());

    auto result = client_->post("/v1/flows/" + flowId + "/cancel", "{}");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(200, result.status) << result.body;

    const auto flow = controller_->scheduler().getFlow(flowId);
    ASSERT_TRUE(flow.has_value());
    EXPECT_EQ(agent::FlowStatus::Canceled, flow->status);

    result = client_->post("/v1/flows/" + flowId + "/cancel", "{}");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(409, result.status) << result.body;
}

TEST_F(HttpTest, RunnerRegistrationRecordsProtocolAndCapabilities)
{
    const auto registered = client_->post(
        "/v1/runners/register",
        "{\"id\":\"r-v1\",\"slots\":1,\"runtime\":\"fake\","
        "\"protocol_version\":1,"
        "\"capabilities\":[\"task-envelope.v1\",\"docker\"]}");
    ASSERT_TRUE(registered.ok) << registered.error;
    EXPECT_EQ(200, registered.status) << registered.body;

    const auto listed = client_->get("/v1/runners");
    ASSERT_TRUE(listed.ok) << listed.error;
    const auto document = agent::parseJsonObject(listed.body);
    const auto& runners = document["runners"];
    ASSERT_EQ(1u, runners.Size());
    EXPECT_EQ(1, runners[0]["protocol_version"].GetInt());
    ASSERT_EQ(2u, runners[0]["capabilities"].Size());
    EXPECT_STREQ("task-envelope.v1", runners[0]["capabilities"][0].GetString());
    EXPECT_STREQ("docker", runners[0]["capabilities"][1].GetString());
}

TEST_F(HttpTest, ListsRunnersAndAgents)
{
    registerRunner("r1");
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());

    auto result = client_->get("/v1/runners");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(200, result.status);
    auto document = agent::parseJsonObject(result.body);
    ASSERT_TRUE(document.HasMember("runners"));
    ASSERT_TRUE(document["runners"].IsArray());
    EXPECT_EQ(1u, document["runners"].Size());

    result = client_->get("/v1/agents");
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(200, result.status);
    document = agent::parseJsonObject(result.body);
    ASSERT_TRUE(document.HasMember("agents"));
    ASSERT_TRUE(document["agents"].IsArray());
    EXPECT_EQ(1u, document["agents"].Size());
}
TEST_F(HttpTest, CompletionRejectsAnotherJobsArtifact)
{
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());
    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());

    ASSERT_TRUE(client_->request(
        "PUT", "/v1/artifacts/jobs/job-other/result", "abc").ok);
    const auto foreign = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,"
              "\"result_uri\":\"artifact://jobs/job-other/result\","
              "\"result_sha256\":"
              "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
              "\"result_size\":3}");
    EXPECT_EQ(409, foreign.status) << foreign.body;
    EXPECT_NE(std::string::npos, foreign.body.find("belong"));
}

TEST_F(HttpTest, RejectsAStaticInputArtifactThatDoesNotExist)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";

    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.inputs["source"] = agent::FlowInputRef{
        "artifact://inputs/missing", "", "", ""};

    agent::FlowSpec spec;
    spec.name = "missing-input";
    spec.nodes = {node};

    const auto result = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    EXPECT_EQ(400, result.status) << result.body;
}

TEST_F(HttpTest, ReportsAdoptedArtifactsMissingFromStorage)
{
    agent::Job job;
    job.id = "job-adopted";
    job.flowId = "flow-adopted";
    job.resultUri = "artifact://jobs/missing/result";
    job.outputs["final"] = "artifact://jobs/missing/result";
    job.outputHashes["final"] = "00";
    controller_->store().createJob(job);

    const auto issues = controller_->verifyAdoptedArtifacts();
    ASSERT_EQ(1u, issues.size());
    EXPECT_NE(std::string::npos, issues[0].find("missing adopted artifact"));
}

TEST_F(HttpTest, LeaseReportsJobsWaitingForRunnerCapabilities)
{
    registerRunner("plain");
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";

    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.requiredCapabilities = {"gpu"};
    agent::FlowSpec spec;
    spec.name = "gpu-flow";
    spec.nodes = {node};

    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;

    const auto lease = client_->post(
        "/v1/runners/plain/lease", "{\"slots\":1}");
    ASSERT_TRUE(lease.ok) << lease.error;
    const auto document = agent::parseJsonObject(lease.body);
    EXPECT_TRUE(document["jobs"].Empty());
    ASSERT_EQ(1u, document["waiting"].Size());
    EXPECT_STREQ("missing capability gpu",
                 document["waiting"][0]["reason"].GetString());
}

TEST_F(HttpTest, AcceptsNamedOutputArtifactsInCompletion)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";
    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.outputs = {"fields"};
    agent::FlowSpec spec;
    spec.name = "named";
    spec.nodes = {node};

    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());

    const std::string key = "jobs/" + job->id + "/result-fields";
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/" + key, "abc").ok);
    const auto completed = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,"
              "\"outputs\":{\"fields\":{\"uri\":\"artifact://" + key
            + "\",\"sha256\":"
              "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
              "\"size\":3}}}");
    ASSERT_TRUE(completed.ok) << completed.error;
    EXPECT_EQ(200, completed.status) << completed.body;

    const auto flow = client_->get("/v1/flows/" + flowId);
    ASSERT_TRUE(flow.ok) << flow.error;
    const auto document = agent::parseJsonObject(flow.body);
    ASSERT_EQ(1u, document["jobs"].Size());
    const auto& outputs = document["jobs"][0]["outputs"];
    ASSERT_TRUE(outputs.IsObject());
    EXPECT_STREQ(("artifact://" + key).c_str(),
                 outputs["fields"].GetString());
}

TEST_F(HttpTest, ReportsCorruptAdoptedArtifactsByOutputName)
{
    ASSERT_TRUE(client_->request(
        "PUT", "/v1/artifacts/jobs/job-corrupt/result", "abc").ok);
    agent::Job job;
    job.id = "job-corrupt";
    job.flowId = "flow-corrupt";
    job.resultUri = "artifact://jobs/job-corrupt/result";
    job.outputs["report"] = "artifact://jobs/job-corrupt/result";
    job.outputHashes["report"] =
        "0000000000000000000000000000000000000000000000000000000000000000";
    controller_->store().createJob(job);

    const auto issues = controller_->verifyAdoptedArtifacts();
    ASSERT_EQ(1u, issues.size());
    EXPECT_NE(std::string::npos, issues[0].find("corrupt adopted artifact"));
    EXPECT_NE(std::string::npos, issues[0].find("output report"));
}

TEST_F(HttpTest, QueriesACompletionReceiptByJobAndLease)
{
    const std::string flowId = submitFlow();
    ASSERT_FALSE(flowId.empty());
    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());

    const auto completed = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,\"result_uri\":\"artifact://result\"}");
    ASSERT_EQ(200, completed.status) << completed.body;

    const auto receipt = client_->get(
        "/v1/jobs/" + job->id + "/receipt?lease_id=" + job->leaseId);
    ASSERT_EQ(200, receipt.status) << receipt.body;
    const auto document = agent::parseJsonObject(receipt.body);
    EXPECT_STREQ("accepted", document["decision"].GetString());
    EXPECT_STREQ("artifact://result", document["result_uri"].GetString());

    const auto missing = client_->get(
        "/v1/jobs/" + job->id + "/receipt?lease_id=lease-other");
    EXPECT_EQ(404, missing.status);
}

TEST_F(HttpTest, FlowQueryReportsArtifactIntegrityStatus)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";
    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.outputs = {"report"};
    agent::FlowSpec spec;
    spec.name = "integrity";
    spec.nodes = {node};

    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());
    const std::string key = "jobs/" + job->id + "/report";
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/" + key, "abc").ok);
    const auto completed = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,\"outputs\":{\"report\":{\"uri\":"
              "\"artifact://" + key + "\",\"sha256\":"
              "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
              "\"size\":3}}}");
    ASSERT_EQ(200, completed.status) << completed.body;

    auto statusOf = [&]() {
        const auto flow = client_->get("/v1/flows/" + flowId);
        EXPECT_TRUE(flow.ok);
        return std::string(
            agent::parseJsonObject(flow.body)["jobs"][0]["artifact_status"]
                .GetString());
    };
    EXPECT_EQ("available", statusOf());

    {
        std::ofstream file(artifactDir_ + "/" + key, std::ios::binary | std::ios::trunc);
        file << "abd";
    }
    EXPECT_EQ("corrupt", statusOf());
    const auto corruptDownload = client_->get("/v1/artifacts/" + key);
    EXPECT_EQ(409, corruptDownload.status) << corruptDownload.body;

    std::filesystem::remove(artifactDir_ + "/" + key);
    EXPECT_EQ("missing", statusOf());
    const auto missingDownload = client_->get("/v1/artifacts/" + key);
    EXPECT_EQ(404, missingDownload.status);
}

TEST_F(HttpTest, LookupByKeyAndFailedAttemptReceipt)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";
    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    agent::FlowSpec spec;
    spec.name = "lookup";
    spec.nodes = {node};

    const auto submitted = client_->post(
        "/v1/flows",
        "{\"idempotency_key\":\"lookup/key\",\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    const auto looked = client_->get("/v1/flows?key=lookup%2Fkey");
    ASSERT_EQ(200, looked.status) << looked.body;
    EXPECT_STREQ(flowId.c_str(),
                 agent::parseJsonObject(looked.body)["id"].GetString());

    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());
    const auto failed = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":false,\"error\":\"boom\"}");
    ASSERT_EQ(200, failed.status) << failed.body;

    const auto receipt = client_->get(
        "/v1/jobs/" + job->id + "/receipt?lease_id=" + job->leaseId);
    ASSERT_EQ(200, receipt.status) << receipt.body;
    EXPECT_STREQ("retry_scheduled",
                 agent::parseJsonObject(receipt.body)["decision"].GetString());
    EXPECT_STREQ("boom", agent::parseJsonObject(receipt.body)["error"].GetString());
}

TEST_F(HttpTest, PreservesMainResultSizeAndDetectsTamper)
{
    agent::AgentSpec worker;
    worker.id = "worker";
    worker.runtime = "fake";
    worker.model = "model";
    agent::FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    agent::FlowSpec spec;
    spec.name = "main-size";
    spec.nodes = {node};
    const auto submitted = client_->post(
        "/v1/flows",
        "{\"flow\":" + agent::toJson(spec)
            + ",\"agents\":[" + agent::toJson(worker) + "]}");
    ASSERT_EQ(201, submitted.status) << submitted.body;
    const std::string flowId =
        agent::parseJsonObject(submitted.body)["id"].GetString();

    registerRunner("r1");
    const auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());
    const std::string key = "jobs/" + job->id + "/" + job->leaseId + "/result";
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/" + key, "abc").ok);
    const auto completed = client_->post(
        "/v1/jobs/" + job->id + "/complete",
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,\"result_uri\":\"artifact://" + key
            + "\",\"result_sha256\":"
              "\"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\","
              "\"result_size\":3}");
    ASSERT_EQ(200, completed.status) << completed.body;

    const auto stored = controller_->store().getJob(job->id);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(3, stored->resultSize);
    EXPECT_EQ("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
              stored->resultSha256);

    auto statusOf = [&]() {
        const auto flow = client_->get("/v1/flows/" + flowId);
        EXPECT_TRUE(flow.ok);
        return std::string(
            agent::parseJsonObject(flow.body)["jobs"][0]["artifact_status"]
                .GetString());
    };
    EXPECT_EQ("available", statusOf());
    {
        std::ofstream file(artifactDir_ + "/" + key,
                           std::ios::binary | std::ios::trunc);
        file << "xyz";
    }
    EXPECT_EQ("corrupt", statusOf());
    const auto blocked = client_->get("/v1/artifacts/" + key);
    EXPECT_EQ(409, blocked.status) << blocked.body;
}

TEST_F(HttpTest, CompletionReplayChecksIdentityAndContentBeforeFiles)
{
    auto submitSingle = [&](bool withOutput) {
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = "model";
        agent::FlowNode node;
        node.id = "root";
        node.agentId = "worker";
        if (withOutput)
            node.outputs = {"report"};
        agent::FlowSpec spec;
        spec.name = withOutput ? "replay-named" : "replay-main";
        spec.nodes = {node};
        const auto submitted = client_->post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(worker) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        return std::string(
            agent::parseJsonObject(submitted.body)["id"].GetString());
    };
    const std::string hash =
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    // Main result: replay uses identity and the original request digest.
    const std::string flowId = submitSingle(false);
    registerRunner("r1");
    auto job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());
    const std::string key = "jobs/" + job->id + "/" + job->leaseId + "/result";
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/" + key, "abc").ok);
    const std::string original =
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
        + "\",\"success\":true,\"result_uri\":\"artifact://" + key
        + "\",\"result_sha256\":\"" + hash + "\",\"result_size\":3}";
    auto complete = [&](const std::string& body) {
        return client_->post("/v1/jobs/" + job->id + "/complete", body);
    };
    ASSERT_EQ(200, complete(original).status);
    EXPECT_EQ(200, complete(original).status);
    std::string changedRunner = original;
    changedRunner.replace(changedRunner.find("\"r1\""), 4, "\"r2\"");
    const auto badRunner = complete(changedRunner);
    EXPECT_EQ(409, badRunner.status) << badRunner.body;
    const std::string noSize =
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
        + "\",\"success\":true,\"result_uri\":\"artifact://" + key
        + "\",\"result_sha256\":\"" + hash + "\"}";
    const auto missingSize = complete(noSize);
    EXPECT_EQ(409, missingSize.status) << missingSize.body;
    {
        std::ofstream file(artifactDir_ + "/" + key,
                           std::ios::binary | std::ios::trunc);
        file << "xyz";
    }
    const auto historical = complete(original);
    ASSERT_EQ(200, historical.status) << historical.body;
    EXPECT_TRUE(agent::parseJsonObject(historical.body)["accepted"].GetBool());
    const auto blocked = client_->get("/v1/artifacts/" + key);
    EXPECT_EQ(409, blocked.status) << blocked.body;
    const auto detail = client_->get("/v1/flows/" + flowId);
    ASSERT_EQ(200, detail.status);
    bool foundCorrupt = false;
    const auto detailDoc = agent::parseJsonObject(detail.body);
    for (const auto& item : detailDoc["jobs"].GetArray()) {
        if (std::string(item["id"].GetString()) == job->id) {
            EXPECT_STREQ("corrupt", item["artifact_status"].GetString());
            foundCorrupt = true;
        }
    }
    EXPECT_TRUE(foundCorrupt);
    const auto receipt = client_->get(
        "/v1/jobs/" + job->id + "/receipt?lease_id=" + job->leaseId);
    ASSERT_EQ(200, receipt.status);
    EXPECT_STREQ("accepted",
                 agent::parseJsonObject(receipt.body)["decision"].GetString());

    // Named output replay: same identity/content rule.
    const std::string namedFlow = submitSingle(true);
    ASSERT_FALSE(namedFlow.empty());
    job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());
    const std::string namedKey =
        "jobs/" + job->id + "/" + job->leaseId + "/report";
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/" + namedKey, "abc").ok);
    const std::string namedBody =
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
        + "\",\"success\":true,\"outputs\":{\"report\":{\"uri\":"
          "\"artifact://" + namedKey + "\",\"sha256\":\"" + hash
        + "\",\"size\":3}}}";
    ASSERT_EQ(200, client_->post("/v1/jobs/" + job->id + "/complete",
                                 namedBody).status);
    {
        std::ofstream file(artifactDir_ + "/" + namedKey,
                           std::ios::binary | std::ios::trunc);
        file << "xyz";
    }
    ASSERT_EQ(200, client_->post("/v1/jobs/" + job->id + "/complete",
                                 namedBody).status);
    EXPECT_EQ(409,
              client_->get("/v1/artifacts/" + namedKey).status);

    // A new completion still verifies the current file.
    const std::string freshFlow = submitSingle(false);
    ASSERT_FALSE(freshFlow.empty());
    job = leaseJob("r1");
    ASSERT_TRUE(job.has_value());
    const std::string freshKey =
        "jobs/" + job->id + "/" + job->leaseId + "/result";
    ASSERT_TRUE(client_->request("PUT", "/v1/artifacts/" + freshKey, "abc").ok);
    {
        std::ofstream file(artifactDir_ + "/" + freshKey,
                           std::ios::binary | std::ios::trunc);
        file << "xyz";
    }
    const std::string freshBody =
        "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
        + "\",\"success\":true,\"result_uri\":\"artifact://" + freshKey
        + "\",\"result_sha256\":\"" + hash + "\",\"result_size\":3}";
    EXPECT_EQ(409,
              client_->post("/v1/jobs/" + job->id + "/complete",
                            freshBody).status);
}

TEST_F(HttpTest, CompleteResponseCarriesPersistentDecisionAndReplay)
{
    auto submit = [&](int maxAttempts) {
        agent::AgentSpec worker;
        worker.id = "worker";
        worker.runtime = "fake";
        worker.model = "model";
        agent::FlowNode node;
        node.id = "root";
        node.agentId = "worker";
        node.maxAttempts = maxAttempts;
        agent::FlowSpec spec;
        spec.name = "decision-http";
        spec.nodes = {node};
        const auto submitted = client_->post(
            "/v1/flows",
            "{\"flow\":" + agent::toJson(spec)
                + ",\"agents\":[" + agent::toJson(worker) + "]}");
        EXPECT_EQ(201, submitted.status) << submitted.body;
        return std::string(
            agent::parseJsonObject(submitted.body)["id"].GetString());
    };
    auto receiptsForLease = [&](const std::string& jobId, const std::string& leaseId) {
        return client_->get("/v1/jobs/" + jobId + "/receipt?lease_id=" + leaseId);
    };
    auto eventCount = [&](const std::string& flowId, const std::string& type) {
        const auto events = client_->get("/v1/flows/" + flowId + "/events");
        EXPECT_TRUE(events.ok);
        int count = 0;
        const auto eventsDoc = agent::parseJsonObject(events.body);
        for (const auto& event : eventsDoc["events"].GetArray()) {
            if (std::string(event["type"].GetString()) == type)
                ++count;
        }
        return count;
    };
    registerRunner("r1");

    // Normal success: accepted / succeeded.
    {
        const std::string flowId = submit(1);
        const auto job = leaseJob("r1");
        ASSERT_TRUE(job.has_value());
        const std::string body =
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":true,\"result_uri\":\"capsule://ok\"}";
        const auto first = client_->post("/v1/jobs/" + job->id + "/complete", body);
        ASSERT_EQ(200, first.status) << first.body;
        auto document = agent::parseJsonObject(first.body);
        EXPECT_TRUE(document["accepted"].GetBool());
        EXPECT_STREQ("accepted", document["decision"].GetString());
        EXPECT_STREQ("succeeded", document["status"].GetString());
        const auto replay = client_->post("/v1/jobs/" + job->id + "/complete", body);
        ASSERT_EQ(200, replay.status) << replay.body;
        document = agent::parseJsonObject(replay.body);
        EXPECT_STREQ("accepted", document["decision"].GetString());
        const auto receipt = receiptsForLease(job->id, job->leaseId);
        ASSERT_EQ(200, receipt.status);
        EXPECT_STREQ("accepted",
                     agent::parseJsonObject(receipt.body)["decision"].GetString());
        EXPECT_EQ(1, eventCount(flowId, "job.succeeded"));
        const auto detail = client_->get("/v1/flows/" + flowId);
        ASSERT_TRUE(detail.ok);
        EXPECT_EQ(1, agent::parseJsonObject(detail.body)["jobs"][0]["attempts"].GetInt());
    }

    // Permanent failure (maxAttempts=1): failed / failed.
    {
        const std::string flowId = submit(1);
        const auto job = leaseJob("r1");
        ASSERT_TRUE(job.has_value());
        const std::string body =
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":false,\"error\":\"missing output\"}";
        const auto first = client_->post("/v1/jobs/" + job->id + "/complete", body);
        ASSERT_EQ(200, first.status) << first.body;
        auto document = agent::parseJsonObject(first.body);
        EXPECT_STREQ("failed", document["decision"].GetString());
        EXPECT_STREQ("failed", document["status"].GetString());
        const auto replay = client_->post("/v1/jobs/" + job->id + "/complete", body);
        ASSERT_EQ(200, replay.status);
        EXPECT_STREQ("failed",
                     agent::parseJsonObject(replay.body)["decision"].GetString());
        const auto receipt = receiptsForLease(job->id, job->leaseId);
        ASSERT_EQ(200, receipt.status);
        EXPECT_STREQ("failed",
                     agent::parseJsonObject(receipt.body)["decision"].GetString());
        EXPECT_EQ(1, eventCount(flowId, "job.failed"));
    }

    // Retry scheduled: retry_scheduled / queued, replay adds nothing.
    {
        const std::string flowId = submit(2);
        const auto job = leaseJob("r1");
        ASSERT_TRUE(job.has_value());
        const std::string body =
            "{\"runner_id\":\"r1\",\"lease_id\":\"" + job->leaseId
            + "\",\"success\":false,\"error\":\"missing output\"}";
        const auto first = client_->post("/v1/jobs/" + job->id + "/complete", body);
        ASSERT_EQ(200, first.status) << first.body;
        auto document = agent::parseJsonObject(first.body);
        EXPECT_STREQ("retry_scheduled", document["decision"].GetString());
        EXPECT_STREQ("queued", document["status"].GetString());
        const auto replay = client_->post("/v1/jobs/" + job->id + "/complete", body);
        ASSERT_EQ(200, replay.status);
        EXPECT_STREQ("retry_scheduled",
                     agent::parseJsonObject(replay.body)["decision"].GetString());
        const auto receipt = receiptsForLease(job->id, job->leaseId);
        ASSERT_EQ(200, receipt.status);
        EXPECT_STREQ("retry_scheduled",
                     agent::parseJsonObject(receipt.body)["decision"].GetString());
        EXPECT_EQ(1, eventCount(flowId, "job.retry_scheduled"));
        const auto detail = client_->get("/v1/flows/" + flowId);
        ASSERT_TRUE(detail.ok);
        EXPECT_EQ(1, agent::parseJsonObject(detail.body)["jobs"][0]["attempts"].GetInt());
    }
}
