#include "usage_scenarios.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

#include "capsule/agent.hpp"
#include "takt/agent/json.hpp"
#include "takt/agent/sqlite_store.hpp"
#include "takt/client.hpp"
#include "takt/controller/controller.hpp"
#include "takt/http/http.hpp"
#include "takt/http/sha256.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#include "takt/runner/runner.hpp"

namespace takt::usage_demo {
namespace {

using namespace takt;

std::string quote(const std::string& value)
{
    rapidjson::Document document;
    document.SetString(value.c_str(), static_cast<rapidjson::SizeType>(value.size()),
                       document.GetAllocator());
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

std::string readFile(const std::string& path)
{
    std::ifstream input(path, std::ios::binary);
    return std::string((std::istreambuf_iterator<char>(input)),
                       std::istreambuf_iterator<char>());
}

std::string fileFromUri(const std::string& uri)
{
    static const std::string prefix = "file://";
    return uri.rfind(prefix, 0) == 0 ? uri.substr(prefix.size()) : uri;
}

std::string fixtureFor(bool e02)
{
    if (!e02) {
        return "{\"work\":\"W17\",\"base\":100,\"current\":125,\"correction\":108,"
               "\"threshold\":20}";
    }
    return "{\"task\":\"dependency-impact\",\"components\":[\"A\",\"B\",\"C\"],"
           "\"announcements\":["
           "{\"id\":\"N1\",\"kind\":\"initial\",\"affected\":[\"A\",\"B\"]},"
           "{\"id\":\"N2\",\"kind\":\"correction\",\"affected\":[\"A\"]},"
           "{\"id\":\"N2\",\"kind\":\"correction\",\"affected\":[\"A\"]}]}";
}

std::string jsonStringArray(const std::vector<std::string>& values)
{
    std::string body = "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i > 0)
            body += ',';
        body += quote(values[i]);
    }
    return body + "]";
}

std::string businessOutput(bool e02, const std::string& node,
                           const std::string& fixture)
{
    rapidjson::Document document;
    document.Parse(fixture.c_str(), fixture.size());
    if (document.HasParseError() || !document.IsObject())
        return "{\"error\":\"invalid fixture\"}";
    if (!e02) {
        const std::int64_t base = document["base"].GetInt64();
        const std::int64_t current = document["current"].GetInt64();
        const std::int64_t correction = document["correction"].GetInt64();
        const std::int64_t threshold = document["threshold"].GetInt64();
        const std::int64_t initialRatio = base == 0 ? 0
            : (current - base) * 100 / base;
        const std::int64_t correctedRatio = base == 0 ? 0
            : (correction - base) * 100 / base;
        const bool initialMeets = initialRatio >= threshold;
        const bool correctedMeets = correctedRatio >= threshold;
        const std::string initialCheck =
            "{\"decision\":\"C1\",\"ratio\":" + std::to_string(initialRatio)
            + ",\"sources\":[\"E1\",\"E2\"],\"meets_threshold\":"
            + (initialMeets ? "true" : "false") + "}";
        const std::string correctedCheck =
            "{\"decision\":\"C2\",\"ratio\":" + std::to_string(correctedRatio)
            + ",\"sources\":[\"E1\",\"E3\"],\"meets_threshold\":"
            + (correctedMeets ? "true" : "false") + ",\"action\":"
            + quote(correctedMeets ? "keep_tag" : "remove_tag") + "}";
        if (node == "J1") {
            return "{\"work\":\"W17\",\"initial\":" + initialCheck
                + ",\"current\":" + correctedCheck + "}";
        }
        return "{\"work\":\"W17\",\"checks\":[" + initialCheck + ","
            + correctedCheck + "]}";
    }
    std::set<std::string> components;
    for (const auto& item : document["components"].GetArray())
        components.insert(item.GetString());
    std::map<std::string, std::pair<std::string, std::vector<std::string>>> byId;
    std::vector<std::string> order;
    int ignoredDuplicates = 0;
    for (const auto& item : document["announcements"].GetArray()) {
        const std::string id = item["id"].GetString();
        const std::string kind = item["kind"].GetString();
        if (byId.count(id)) {
            ++ignoredDuplicates;
            continue;
        }
        std::vector<std::string> affected;
        for (const auto& value : item["affected"].GetArray()) {
            const std::string name = value.GetString();
            if (components.count(name))
                affected.push_back(name);
        }
        byId[id] = {kind, affected};
        order.push_back(id);
    }
    std::vector<std::string> historical;
    std::vector<std::string> current;
    std::vector<std::string> correctionIds;
    for (const auto& id : order) {
        if (byId[id].first == "initial")
            historical = byId[id].second;
        if (byId[id].first == "correction") {
            current = byId[id].second;
            correctionIds.push_back(id);
        }
    }
    std::vector<std::string> currentSorted = current;
    std::vector<std::string> historicalSorted = historical;
    std::sort(currentSorted.begin(), currentSorted.end());
    std::sort(historicalSorted.begin(), historicalSorted.end());
    if (node == "impact") {
        return "{\"current\":" + jsonStringArray(currentSorted)
            + ",\"historical\":" + jsonStringArray(historicalSorted)
            + ",\"correction_ids\":" + jsonStringArray(correctionIds)
            + ",\"ignored_duplicates\":" + std::to_string(ignoredDuplicates) + "}";
    }
    const bool forbidden = std::find(currentSorted.begin(), currentSorted.end(), "C")
            != currentSorted.end()
        || std::find(historicalSorted.begin(), historicalSorted.end(), "C")
            != historicalSorted.end();
    return "{\"checked\":true,\"forbidden_present\":"
        + std::string(forbidden ? "true" : "false")
        + ",\"current\":" + jsonStringArray(currentSorted) + "}";
}

class OfflineRuntime final : public capsule::sdk::AgentRuntime {
public:
    enum class UsageMode { MainTrajectory, None };

    OfflineRuntime(bool e02, UsageMode mode) : e02_(e02), mode_(mode) {}

    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask& task,
                                  capsule::sdk::AgentContext& context) override
    {
        capsule::sdk::AgentResult result;
        rapidjson::Document envelope;
        envelope.Parse(task.input_json.c_str(), task.input_json.size());
        if (envelope.HasParseError() || !envelope.IsObject()) {
            result.error = "invalid task envelope";
            return result;
        }
        const std::string node = envelope["node_id"].GetString();
        const int attempt = envelope["attempt"].GetInt();
        std::string fixture;
        const auto inputs = envelope.FindMember("inputs");
        if (inputs != envelope.MemberEnd() && inputs->value.IsObject()) {
            const auto input = inputs->value.FindMember("input");
            if (input != inputs->value.MemberEnd() && input->value.IsString())
                fixture = readFile(fileFromUri(input->value.GetString()));
        }
        if (fixture.empty()) {
            result.error = "materialized fixture missing";
            return result;
        }
        result.output_json = businessOutput(e02_, node, fixture);
        const std::string firstNode = e02_ ? "impact" : "J1";
        const bool firstAttempt = node == firstNode && attempt == 1;
        if (firstAttempt) {
            result.ok = false;
            result.error = "simulated transient failure";
        } else {
            result.ok = true;
        }
        if (mode_ == UsageMode::MainTrajectory) {
            result.usage.present = true;
            result.usage.source = "offline-sim";
            result.usage.model = "sim-model";
            result.usage.unit = "tokens";
            result.usage.measure = "measured";
            result.usage.has_total = true;
            if (node == firstNode && attempt == 1) {
                result.usage.event_id =
                    capsule::sdk::scopedUsageEventId(context.trace, "U1");
                result.usage.total = 600;
                result.usage.details = {{"input_tokens", 400}, {"output_tokens", 200}};
            } else if (node == firstNode && attempt == 2) {
                result.usage.event_id =
                    capsule::sdk::scopedUsageEventId(context.trace, "U2");
                result.usage.total = 900;
                result.usage.details = {{"input_tokens", 600}, {"output_tokens", 300}};
            } else {
                // The second job's usage arrives as a late report (U3).
                result.usage = capsule::sdk::Usage();
            }
        }
        return result;
    }

private:
    bool e02_;
    UsageMode mode_;
};

sdk::UsageInput makeUsage(const std::string& eventId, std::int64_t total,
                          std::int64_t inputTokens, std::int64_t outputTokens)
{
    sdk::UsageInput usage;
    usage.source = "offline-sim";
    usage.eventId = eventId;
    usage.model = "sim-model";
    usage.unit = "tokens";
    usage.measure = "measured";
    usage.hasTotal = true;
    usage.total = total;
    usage.details = {{"input_tokens", inputTokens},
                     {"output_tokens", outputTokens}};
    return usage;
}

struct OfflineEnv {
    std::string root;
    bool e02;
    controller::Controller::Config config;
    std::unique_ptr<controller::Controller> controller;
    std::unique_ptr<runner::Runner> runner;
    std::unique_ptr<sdk::Client> client;
    std::string flowId;
    std::string fixture;
    std::map<std::string, std::string> outputs;

    OfflineEnv(std::string rootDir, bool isE02, OfflineRuntime::UsageMode mode,
               bool reportUsage = true, std::string fixtureOverride = {})
        : root(std::move(rootDir)), e02(isE02)
        , fixture(fixtureOverride.empty() ? fixtureFor(isE02) : std::move(fixtureOverride))
    {
        if (std::filesystem::exists(root))
            throw std::runtime_error("refusing existing scenario directory: " + root);
        std::filesystem::create_directories(root + "/prompts");
        config.port = 0;
        config.maxConcurrency = 4;
        config.leaseSeconds = 5;
        config.tickMs = 10;
        config.retryBackoffMs = 20;
        config.artifactDir = root + "/artifacts";
        startController();
        runner::Runner::Config runnerConfig;
        runnerConfig.id = "offline-runner";
        runnerConfig.host = "127.0.0.1";
        runnerConfig.port = controller->port();
        runnerConfig.slots = 2;
        runnerConfig.leaseSeconds = 2;
        runnerConfig.pollMs = 10;
        runnerConfig.runtime = "capsule";
        runnerConfig.promptHostDir = root + "/prompts";
        runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                     "sandbox:read-only", "network:none"};
        runnerConfig.reportUsage = reportUsage;
        auto capsuleRuntime = std::make_shared<runner::CapsuleRuntime>(
            std::make_shared<OfflineRuntime>(e02, mode),
            std::make_shared<runner::ControllerArtifactStore>(
                "127.0.0.1", controller->port()));
        runner = std::make_unique<runner::Runner>(runnerConfig, capsuleRuntime);
        runner->start();
        client = std::make_unique<sdk::Client>(sdkConfig());
    }

    ~OfflineEnv()
    {
        if (runner)
            runner->stop();
        if (controller)
            controller->stop();
    }

    sdk::ClientConfig sdkConfig() const
    {
        sdk::ClientConfig cfg;
        cfg.host = "127.0.0.1";
        cfg.port = controller->port();
        cfg.agentId = e02 ? "e02-worker" : "e01-worker";
        cfg.runtime = "capsule";
        cfg.model = "sim-model";
        cfg.sandbox = "read-only";
        cfg.network = "none";
        cfg.maxTurns = 1;
        cfg.wallSeconds = 10;
        cfg.pollMs = 10;
        cfg.flowTimeoutSeconds = 15;
        return cfg;
    }

    void startController()
    {
        config.port = 0;
        auto store = std::make_shared<agent::SqliteStateStore>(root + "/state.sqlite");
        controller = std::make_unique<controller::Controller>(
            config, std::make_shared<agent::SystemClock>(), store);
        controller->start();
    }

    void restartController()
    {
        if (runner) {
            runner->stop();
            runner.reset();
        }
        controller->stop();
        controller.reset();
        startController();
        client = std::make_unique<sdk::Client>(sdkConfig());
    }

    bool submitAndWait(std::string& error)
    {
        const std::string key = "fixtures/" + std::string(e02 ? "e02" : "e01")
            + ".json";
        const auto upload = client->putArtifact(key, fixture);
        if (!upload.ok) {
            error = "fixture upload failed: " + upload.error;
            return false;
        }
        sdk::FlowSpec spec;
        spec.name = std::string(e02 ? "e02-dependency-impact" : "e01-w17");
        sdk::FlowNodeSpec first;
        first.id = e02 ? "impact" : "J1";
        first.agentId = e02 ? "e02-worker" : "e01-worker";
        first.inputUri = "artifact://" + key;
        first.outputs = {"result"};
        sdk::FlowNodeSpec second;
        second.id = e02 ? "audit" : "J2";
        second.agentId = e02 ? "e02-worker" : "e01-worker";
        second.inputUri = "artifact://" + key;
        second.outputs = {"result"};
        spec.nodes = {first, second};
        spec.outputs["analysis"] = sdk::FlowOutputSpec{first.id, "result"};
        spec.outputs["audit"] = sdk::FlowOutputSpec{second.id, "result"};
        const auto submitted = client->submitFlow(spec, spec.name + "-key");
        if (!submitted.ok) {
            error = "submit failed: " + submitted.error;
            return false;
        }
        flowId = submitted.flowId;
        const auto finished = client->wait(flowId);
        if (!finished.ok) {
            error = "flow failed: " + finished.error;
            return false;
        }
        if (finished.outputs.size() != 2) {
            error = "flow outputs missing";
            return false;
        }
        for (const auto& entry : finished.outputs) {
            const auto artifact = client->getArtifact(
                sdk::Client::artifactKey(entry.second));
            if (!artifact.ok) {
                error = "output artifact unreadable: " + artifact.error;
                return false;
            }
            outputs[entry.first] = artifact.body;
        }
        return true;
    }

    std::map<std::string, std::string> outputHashes() const
    {
        std::map<std::string, std::string> hashes;
        for (const auto& entry : outputs)
            hashes[entry.first] = http::sha256Hex(entry.second);
        return hashes;
    }
};

struct ExpectedAttempt {
    std::string jobId;
    std::string leaseId;
    std::string decision;
    std::int64_t total = 0;
    bool hasTotal = false;
};

std::string scopedEventId(const ExpectedAttempt& attempt, const std::string& localId)
{
    capsule::sdk::TraceContext trace;
    trace.trace_id = attempt.jobId;
    trace.attempt_id = attempt.jobId + "-" + attempt.leaseId;
    return capsule::sdk::scopedUsageEventId(trace, localId);
}

ExpectedAttempt findAttempt(const sdk::FlowUsageResult& usage,
                            const std::string& node, const std::string& decision)
{
    for (const auto& attempt : usage.attempts) {
        if (attempt.nodeId == node && attempt.decision == decision) {
            ExpectedAttempt result;
            result.jobId = attempt.jobId;
            result.leaseId = attempt.leaseId;
            result.decision = attempt.decision;
            result.total = attempt.total;
            result.hasTotal = attempt.hasTotal;
            return result;
        }
    }
    return {};
}

bool verifyAccountingAfterLate(const sdk::FlowUsageResult& initial,
                               const sdk::FlowUsageResult& finalUsage,
                               const std::string& firstNode,
                               const std::string& secondNode,
                               std::string& error)
{
    if (!initial.ok || !finalUsage.ok) {
        error = "usage query failed";
        return false;
    }
    if (initial.attemptCount != 3 || initial.reportedAttempts != 2
        || initial.missingAttempts != 1 || !initial.denominatorComplete
        || !initial.hasKnownTotal || initial.knownTotal != 1500
        || initial.complete) {
        error = "initial accounting mismatch: " + initial.body;
        return false;
    }
    if (finalUsage.attemptCount != 3 || finalUsage.reportedAttempts != 3
        || finalUsage.missingAttempts != 0 || !finalUsage.denominatorComplete
        || !finalUsage.hasKnownTotal || finalUsage.knownTotal != 2000
        || !finalUsage.complete || finalUsage.statusLabel != "complete") {
        error = "final accounting mismatch: " + finalUsage.body;
        return false;
    }
    const auto failed = findAttempt(finalUsage, firstNode, "retry_scheduled");
    const auto success = findAttempt(finalUsage, firstNode, "accepted");
    const auto late = findAttempt(finalUsage, secondNode, "accepted");
    if (!failed.hasTotal || failed.total != 600
        || !success.hasTotal || success.total != 900
        || !late.hasTotal || late.total != 500) {
        error = "attempt detail totals mismatch: " + finalUsage.body;
        return false;
    }
    return true;
}

bool verifyE02Outputs(const std::map<std::string, std::string>& outputs,
                      std::string& error)
{
    const auto analysisIt = outputs.find("analysis");
    const auto auditIt = outputs.find("audit");
    if (analysisIt == outputs.end() || auditIt == outputs.end()) {
        error = "E02 outputs missing";
        return false;
    }
    rapidjson::Document analysis;
    analysis.Parse(analysisIt->second.c_str(), analysisIt->second.size());
    rapidjson::Document audit;
    audit.Parse(auditIt->second.c_str(), auditIt->second.size());
    if (analysis.HasParseError() || audit.HasParseError()
        || !analysis.IsObject() || !audit.IsObject()) {
        error = "E02 output JSON invalid";
        return false;
    }
    auto arrayEquals = [](const rapidjson::Value& value,
                          const std::vector<std::string>& expected) {
        if (!value.IsArray() || value.Size() != expected.size())
            return false;
        for (rapidjson::SizeType i = 0; i < value.Size(); ++i) {
            if (!value[i].IsString() || expected[i] != value[i].GetString())
                return false;
        }
        return true;
    };
    if (!arrayEquals(analysis["current"], {"A"})
        || !arrayEquals(analysis["historical"], {"A", "B"})
        || analysis["ignored_duplicates"].GetInt() != 1
        || audit["forbidden_present"].GetBool()
        || !arrayEquals(audit["current"], {"A"})) {
        error = "E02 judge mismatch: " + analysisIt->second + " / " + auditIt->second;
        return false;
    }
    return true;
}

bool verifyE01Outputs(const std::string& fixture,
                      const std::map<std::string, std::string>& outputs,
                      std::string& error)
{
    const auto analysisIt = outputs.find("analysis");
    const auto auditIt = outputs.find("audit");
    if (analysisIt == outputs.end() || auditIt == outputs.end()) {
        error = "E01 outputs missing";
        return false;
    }
    rapidjson::Document input;
    input.Parse(fixture.c_str(), fixture.size());
    rapidjson::Document analysis;
    analysis.Parse(analysisIt->second.c_str(), analysisIt->second.size());
    rapidjson::Document audit;
    audit.Parse(auditIt->second.c_str(), auditIt->second.size());
    if (input.HasParseError() || analysis.HasParseError() || audit.HasParseError()
        || !input.IsObject() || !analysis.IsObject() || !audit.IsObject()) {
        error = "E01 output JSON invalid";
        return false;
    }
    const std::int64_t base = input["base"].GetInt64();
    const std::int64_t current = input["current"].GetInt64();
    const std::int64_t correction = input["correction"].GetInt64();
    const std::int64_t threshold = input["threshold"].GetInt64();
    const std::int64_t expectedInitial = base == 0 ? 0 : (current - base) * 100 / base;
    const std::int64_t expectedCurrent = base == 0 ? 0 : (correction - base) * 100 / base;
    auto checkOutput = [&](const rapidjson::Value& check, const char* decision,
                           std::int64_t ratio, const char* sourceA,
                           const char* sourceB) {
        if (!check.IsObject())
            return false;
        if (std::string(check["decision"].GetString()) != decision)
            return false;
        if (check["ratio"].GetInt64() != ratio)
            return false;
        if (check["meets_threshold"].GetBool() != (ratio >= threshold))
            return false;
        const auto& sources = check["sources"];
        if (!sources.IsArray() || sources.Size() != 2)
            return false;
        return std::string(sources[0].GetString()) == sourceA
            && std::string(sources[1].GetString()) == sourceB;
    };
    const bool analysisOk =
        checkOutput(analysis["initial"], "C1", expectedInitial, "E1", "E2")
        && checkOutput(analysis["current"], "C2", expectedCurrent, "E1", "E3");
    const auto checks = audit.FindMember("checks");
    bool auditOk = checks != audit.MemberEnd() && checks->value.IsArray()
        && checks->value.Size() == 2
        && checkOutput(checks->value[0], "C1", expectedInitial, "E1", "E2")
        && checkOutput(checks->value[1], "C2", expectedCurrent, "E1", "E3");
    if (!analysisOk || !auditOk) {
        error = "E01 judge mismatch: " + analysisIt->second + " / " + auditIt->second;
        return false;
    }
    return true;
}

std::string executeScenario(bool e02, const std::string& root,
                            std::string& error)
{
    const std::string firstNode = e02 ? "impact" : "J1";
    const std::string secondNode = e02 ? "audit" : "J2";
    OfflineEnv env(root + "/main", e02, OfflineRuntime::UsageMode::MainTrajectory);
    if (!env.submitAndWait(error))
        return {};
    if (e02) {
        if (!verifyE02Outputs(env.outputs, error))
            return {};
    } else if (!verifyE01Outputs(env.fixture, env.outputs, error)) {
        return {};
    }
    const auto initialHash = env.outputHashes();
    auto initialUsage = env.client->flowUsage(env.flowId);
    if (!initialUsage.ok) {
        error = "initial usage query failed: " + initialUsage.error;
        return {};
    }
    // Production restart with the same SQLite and artifact root.
    env.restartController();
    auto afterRestart = env.client->flowUsage(env.flowId);
    if (!afterRestart.ok || afterRestart.knownTotal != initialUsage.knownTotal
        || afterRestart.attemptCount != initialUsage.attemptCount
        || afterRestart.missingAttempts != 1) {
        error = "restart lost usage/attempts: " + afterRestart.body;
        return {};
    }
    auto firstRetry = findAttempt(initialUsage, firstNode, "retry_scheduled");
    auto firstSuccess = findAttempt(initialUsage, firstNode, "accepted");
    auto secondSuccess = findAttempt(initialUsage, secondNode, "accepted");
    if (firstRetry.leaseId.empty() || firstSuccess.leaseId.empty()
        || secondSuccess.leaseId.empty()) {
        error = "attempt identity missing: " + initialUsage.body;
        return {};
    }
    // Exact duplicate U2 must not double count.
    const auto duplicate = env.client->reportUsage(
        firstSuccess.jobId, firstSuccess.leaseId, "offline-runner",
        makeUsage(scopedEventId(firstSuccess, "U2"), 900, 600, 300));
    if (!duplicate.ok) {
        error = "duplicate U2 rejected: " + duplicate.body;
        return {};
    }
    const auto afterDuplicate = env.client->flowUsage(env.flowId);
    if (!afterDuplicate.ok || afterDuplicate.knownTotal != 1500
        || afterDuplicate.conflictCount != 0 || afterDuplicate.reportedAttempts != 2) {
        error = "duplicate U2 changed totals: " + afterDuplicate.body;
        return {};
    }
    // Late U3 arrives after restart and completion.
    const auto late = env.client->reportUsage(
        secondSuccess.jobId, secondSuccess.leaseId, "offline-runner",
        makeUsage(scopedEventId(secondSuccess, "U3"), 500, 300, 200));
    if (!late.ok) {
        error = "late U3 rejected: " + late.body;
        return {};
    }
    auto finalUsage = env.client->flowUsage(env.flowId);
    if (!verifyAccountingAfterLate(initialUsage, finalUsage, firstNode,
                                   secondNode, error))
        return {};

    // Completion replay does not add attempts, events or usage.
    const auto flowDetail = env.client->get("/v1/flows/" + env.flowId);
    const auto eventsBefore = env.client->get("/v1/flows/" + env.flowId + "/events");
    int replayStatus = 0;
    bool eventsUnchanged = false;
    if (flowDetail.ok && eventsBefore.ok) {
        const auto document = agent::parseJsonObject(flowDetail.body);
        for (const auto& job : document["jobs"].GetArray()) {
            if (std::string(job["node_id"].GetString()) != firstNode)
                continue;
            if (!job["completed_lease_id"].IsString()
                || std::string(job["completed_lease_id"].GetString()).empty())
                continue;
            const std::string body =
                "{\"runner_id\":\"offline-runner\",\"lease_id\":"
                + quote(job["completed_lease_id"].GetString())
                + ",\"success\":true,\"result_uri\":"
                + quote(job["result_uri"].GetString())
                + ",\"result_sha256\":"
                + quote(job["result_sha256"].IsString()
                        ? job["result_sha256"].GetString() : "")
                + ",\"result_size\":"
                + std::to_string(job["result_size"].IsInt64()
                        ? job["result_size"].GetInt64() : -1)
                + ",\"outputs\":{},\"error\":\"\"}";
            const auto replay = env.client->post(
                "/v1/jobs/" + std::string(job["id"].GetString()) + "/complete",
                body);
            replayStatus = replay.status;
            const auto eventsAfter = env.client->get(
                "/v1/flows/" + env.flowId + "/events");
            eventsUnchanged = eventsAfter.ok && eventsAfter.body == eventsBefore.body;
            break;
        }
    }
    const auto afterReplay = env.client->flowUsage(env.flowId);
    if (replayStatus != 200 || !eventsUnchanged || !afterReplay.ok
        || afterReplay.knownTotal != 2000 || afterReplay.attemptCount != 3) {
        error = "completion replay changed accounting";
        return {};
    }
    // Output bytes must be identical after restart, late usage and replay.
    const auto finishedAgain = env.client->wait(env.flowId);
    if (!finishedAgain.ok || finishedAgain.outputs.size() != 2) {
        error = "flow outputs unavailable after restart";
        return {};
    }
    for (const auto& entry : finishedAgain.outputs) {
        const auto artifact = env.client->getArtifact(
            sdk::Client::artifactKey(entry.second));
        if (!artifact.ok) {
            error = "output artifact missing after restart";
            return {};
        }
        if (env.outputs[entry.first] != artifact.body) {
            error = "output bytes changed after usage operations";
            return {};
        }
    }

    std::string variants = "{}";
    if (!e02) {
        std::string shuffledBody;
        std::string conflictBody;
        std::string oldExecutorBody;
        // Shuffled usage events.
        {
            OfflineEnv variant(root + "/shuffled", false,
                               OfflineRuntime::UsageMode::None);
            if (!variant.submitAndWait(error))
                return {};
            auto usage = variant.client->flowUsage(variant.flowId);
            const auto retry = findAttempt(usage, "J1", "retry_scheduled");
            const auto success = findAttempt(usage, "J1", "accepted");
            const auto second = findAttempt(usage, "J2", "accepted");
            if (!variant.client->reportUsage(second.jobId, second.leaseId,
                    "offline-runner", makeUsage(scopedEventId(second, "U3"), 500, 300, 200)).ok
                || !variant.client->reportUsage(retry.jobId, retry.leaseId,
                    "offline-runner", makeUsage(scopedEventId(retry, "U1"), 600, 400, 200)).ok
                || !variant.client->reportUsage(success.jobId, success.leaseId,
                    "offline-runner", makeUsage(scopedEventId(success, "U2"), 900, 600, 300)).ok) {
                error = "shuffled usage report failed";
                return {};
            }
            usage = variant.client->flowUsage(variant.flowId);
            if (!usage.ok || usage.knownTotal != 2000 || !usage.complete
                || usage.conflictCount != 0) {
                error = "shuffled accounting mismatch: " + usage.body;
                return {};
            }
            shuffledBody = usage.body;
        }
        // Same event id with a different value.
        {
            OfflineEnv variant(root + "/conflict", false,
                               OfflineRuntime::UsageMode::None);
            if (!variant.submitAndWait(error))
                return {};
            auto usage = variant.client->flowUsage(variant.flowId);
            const auto retry = findAttempt(usage, "J1", "retry_scheduled");
            const auto success = findAttempt(usage, "J1", "accepted");
            const auto second = findAttempt(usage, "J2", "accepted");
            variant.client->reportUsage(retry.jobId, retry.leaseId,
                "offline-runner", makeUsage(scopedEventId(retry, "U1"), 600, 400, 200));
            variant.client->reportUsage(success.jobId, success.leaseId,
                "offline-runner", makeUsage(scopedEventId(success, "U2"), 900, 600, 300));
            variant.client->reportUsage(second.jobId, second.leaseId,
                "offline-runner", makeUsage(scopedEventId(second, "U3"), 500, 300, 200));
            const auto conflict = variant.client->reportUsage(
                success.jobId, success.leaseId, "offline-runner",
                makeUsage(scopedEventId(success, "U2"), 901, 600, 300));
            usage = variant.client->flowUsage(variant.flowId);
            if (conflict.status != 409 || !usage.ok || usage.knownTotal != 2000
                || usage.conflictCount != 1 || !usage.needsReview
                || usage.complete) {
                error = "conflict accounting mismatch: " + usage.body;
                return {};
            }
            const auto accepted = findAttempt(usage, "J1", "accepted");
            if (!accepted.hasTotal || accepted.total != 900) {
                error = "conflict overwrote original total: " + usage.body;
                return {};
            }
            conflictBody = usage.body;
        }
        // Old executor without any usage reports.
        {
            OfflineEnv variant(root + "/old-executor", false,
                               OfflineRuntime::UsageMode::None);
            if (!variant.submitAndWait(error))
                return {};
            const auto usage = variant.client->flowUsage(variant.flowId);
            if (!usage.ok || usage.attemptCount != 3 || usage.reportedAttempts != 0
                || usage.missingAttempts != 3 || !usage.denominatorComplete
                || usage.complete || usage.hasKnownTotal) {
                error = "old executor coverage mismatch: " + usage.body;
                return {};
            }
            oldExecutorBody = usage.body;
        }
        std::string thresholdVariant = "{}";
        {
            const std::string variantFixture =
                "{\"work\":\"W17\",\"base\":100,\"current\":125,"
                "\"correction\":108,\"threshold\":5}";
            OfflineEnv variant(root + "/w17-threshold", false,
                               OfflineRuntime::UsageMode::None, true,
                               variantFixture);
            if (!variant.submitAndWait(error))
                return {};
            if (!verifyE01Outputs(variantFixture, variant.outputs, error))
                return {};
            std::string variantOutputs = "{";
            bool firstVariantOutput = true;
            for (const auto& entry : variant.outputs) {
                if (!firstVariantOutput)
                    variantOutputs += ',';
                firstVariantOutput = false;
                variantOutputs += quote(entry.first) + ":" + quote(entry.second);
            }
            variantOutputs += "}";
            thresholdVariant = "{\"fixture\":" + quote(variantFixture)
                + ",\"outputs\":" + variantOutputs + "}";
        }
        variants = "{\"shuffled_usage\":" + shuffledBody
            + ",\"same_event_conflict\":" + conflictBody
            + ",\"old_executor_no_usage\":" + oldExecutorBody
            + ",\"w17_threshold_variant\":" + thresholdVariant + "}";
    }

    std::string outputsJson = "{";
    bool firstOutput = true;
    for (const auto& entry : env.outputs) {
        if (!firstOutput)
            outputsJson += ',';
        firstOutput = false;
        outputsJson += quote(entry.first) + ":" + quote(entry.second);
    }
    outputsJson += "}";
    std::string hashesJson = "{";
    bool firstHash = true;
    for (const auto& entry : initialHash) {
        if (!firstHash)
            hashesJson += ',';
        firstHash = false;
        hashesJson += quote(entry.first) + ":" + quote(entry.second);
    }
    hashesJson += "}";

    return "{\"scenario\":" + quote(e02 ? "e02" : "e01")
        + ",\"ok\":true"
        + ",\"flow_id\":" + quote(env.flowId)
        + ",\"outputs\":" + outputsJson
        + ",\"output_sha256\":" + hashesJson
        + ",\"initial_usage\":" + initialUsage.body
        + ",\"after_restart_usage\":" + afterRestart.body
        + ",\"after_duplicate_usage\":" + afterDuplicate.body
        + ",\"final_usage\":" + finalUsage.body
        + ",\"completion_replay\":{\"status\":" + std::to_string(replayStatus)
        + ",\"events_unchanged\":" + (eventsUnchanged ? "true" : "false") + "}"
        + ",\"variants\":" + variants
        + "}";
}

} // namespace

ScenarioResult runUsageScenario(const std::string& scenario,
                                const std::string& rootDir)
{
    ScenarioResult result;
    bool e02 = false;
    if (scenario == "e01") {
        e02 = false;
    } else if (scenario == "e02") {
        e02 = true;
    } else {
        result.error = "unknown scenario: " + scenario;
        result.detailJson = "{\"scenario\":" + quote(scenario)
            + ",\"ok\":false,\"error\":" + quote(result.error) + "}";
        return result;
    }
    std::string root;
    bool owned = false;
    if (rootDir.empty()) {
        char templ[] = "/tmp/takt_usage_demo_XXXXXX";
        char* created = ::mkdtemp(templ);
        if (!created) {
            result.error = "cannot create exclusive temporary directory";
        } else {
            root = created;
            owned = true;
        }
    } else {
        std::error_code ec;
        const bool exists = std::filesystem::exists(rootDir, ec);
        if (ec) {
            result.error = "cannot inspect requested root directory";
        } else if (exists) {
            result.error = "root directory already exists; refusing to modify: "
                + rootDir;
        } else {
            const bool created = std::filesystem::create_directories(rootDir, ec);
            if (ec || !created) {
                result.error = "cannot create exclusive root directory: " + rootDir;
            } else {
                root = rootDir;
                owned = true;
            }
        }
    }
    if (!result.error.empty()) {
        result.ok = false;
        result.detailJson = "{\"scenario\":" + quote(scenario)
            + ",\"ok\":false,\"error\":" + quote(result.error) + "}";
        return result;
    }
    std::string error;
    std::string detail;
    try {
        detail = executeScenario(e02, root, error);
    } catch (const std::exception& exception) {
        error = exception.what();
    }
    if (!error.empty()) {
        result.ok = false;
        result.error = error;
        result.detailJson = "{\"scenario\":" + quote(scenario)
            + ",\"ok\":false,\"error\":" + quote(error) + "}";
    } else {
        result.ok = true;
        result.detailJson = detail;
    }
    if (owned) {
        std::error_code ignored;
        std::filesystem::remove_all(root, ignored);
    }
    return result;
}

} // namespace takt::usage_demo
