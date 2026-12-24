#pragma once

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

#include "app_store.hpp"
#include "continuity_harness.hpp"
#include "takt/client.hpp"

namespace continuity {
namespace detail {

struct ScenarioFailure : std::runtime_error {
    using std::runtime_error::runtime_error;
};

[[noreturn]] inline void fail(const std::string& step, const std::string& detail)
{
    throw ScenarioFailure(step + ": " + detail);
}

inline void require(bool condition, const std::string& step,
                    const std::string& detail = {})
{
    if (!condition)
        fail(step, detail.empty() ? "condition failed" : detail);
}

inline std::string q(const std::string& value)
{
    rapidjson::Document document;
    document.SetString(value.c_str(), static_cast<rapidjson::SizeType>(value.size()),
                       document.GetAllocator());
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

inline std::string stringify(const rapidjson::Value& value)
{
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    value.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

inline rapidjson::Document parse(const std::string& json,
                                 const std::string& step)
{
    rapidjson::Document document;
    document.Parse(json.c_str(), json.size());
    if (document.HasParseError() || !document.IsObject())
        fail(step, "invalid JSON: " + json.substr(0, 200));
    return document;
}

inline std::string str(const rapidjson::Value& object, const char* key,
                       const std::string& fallback = {})
{
    if (!object.IsObject())
        return fallback;
    auto it = object.FindMember(key);
    if (it == object.MemberEnd() || !it->value.IsString())
        return fallback;
    return std::string(it->value.GetString(), it->value.GetStringLength());
}

inline int64_t i64(const rapidjson::Value& object, const char* key,
                   int64_t fallback = 0)
{
    if (!object.IsObject())
        return fallback;
    auto it = object.FindMember(key);
    if (it == object.MemberEnd() || !it->value.IsInt64())
        return fallback;
    return it->value.GetInt64();
}

inline bool boolean(const rapidjson::Value& object, const char* key,
                    bool fallback = false)
{
    if (!object.IsObject())
        return fallback;
    auto it = object.FindMember(key);
    if (it == object.MemberEnd() || !it->value.IsBool())
        return fallback;
    return it->value.GetBool();
}

inline std::string rawField(const rapidjson::Value& object, const char* key)
{
    if (!object.IsObject())
        return "null";
    auto it = object.FindMember(key);
    if (it == object.MemberEnd())
        return "null";
    return stringify(it->value);
}

inline rapidjson::Document workJson(AppStore& app, const std::string& workId,
                                    const std::string& step)
{
    auto doc = parse(app.queryWork(workId), step);
    require(boolean(doc, "ok"), step, "queryWork failed for " + workId);
    return doc;
}

inline std::vector<std::string> contributionIds(const rapidjson::Value& work,
                                                int version)
{
    std::vector<std::string> ids;
    auto it = work.FindMember("contributions");
    if (it == work.MemberEnd() || !it->value.IsArray())
        return ids;
    for (const auto& item : it->value.GetArray()) {
        if (i64(item, "version") == version)
            ids.push_back(str(item, "contribution_id"));
    }
    return ids;
}

inline std::string verdictFromFirstContribution(const rapidjson::Value& work,
                                                int version)
{
    auto it = work.FindMember("contributions");
    if (it != work.MemberEnd() && it->value.IsArray()) {
        for (const auto& item : it->value.GetArray()) {
            if (i64(item, "version") == version)
                return rawField(item, "judgment");
        }
    }
    return "{}";
}

struct FlowRun {
    std::string intentId;
    std::string flowId;
    std::string syncJson;
};

inline FlowRun runFreshIntent(AppStore& app, ContinuityEnv& env,
                              const std::string& workId, int version,
                              const std::vector<std::string>& nodeIds,
                              const std::string& configId,
                              const std::string& key, int64_t nowMs,
                              const std::string& actorMember = {},
                              const std::string& actorAssignment = {},
                              const std::string& step = "run_intent")
{
    const auto prepared = parse(app.prepareIntent(
        workId, version, configId, nodeIds, key, nowMs, nullptr,
        actorMember, actorAssignment), step + ".prepare");
    require(boolean(prepared, "ok"), step + ".prepare",
            "prepare failed: " + stringify(prepared));
    const std::string intentId = str(prepared, "intent_id");
    require(!intentId.empty(), step + ".prepare", "missing intent id");
    const auto submitted = parse(
        app.submitIntent(intentId, env.host(), env.port(), nowMs, true), step + ".submit");
    require(boolean(submitted, "ok"), step + ".submit",
            "submit failed: " + stringify(submitted));
    const std::string flowId = str(submitted, "flow_id");
    if (!flowId.empty()) {
        const auto waited = parse(
            app.waitFlow(intentId, env.host(), env.port(), 60), step + ".wait");
        require(boolean(waited, "ok"), step + ".wait",
                "wait failed: " + stringify(waited));
    }
    const std::string syncJson = app.syncIntent(intentId, env.host(), env.port(), nowMs);
    const auto synced = parse(syncJson, step + ".sync");
    require(boolean(synced, "ok"), step + ".sync",
            "sync failed: " + stringify(synced));
    return {intentId, flowId, syncJson};
}

inline std::string sealWork(AppStore& app, const std::string& workId,
                            int version, const std::string& decisionId,
                            const std::string& proposerMember,
                            const std::string& proposerAssignment,
                            int64_t nowMs, const std::string& step = "seal")
{
    auto work = workJson(app, workId, step + ".query");
    const auto& fields = work;
    auto workIt = fields.FindMember("work");
    require(workIt != fields.MemberEnd(), step + ".query", "missing work object");
    const auto ids = contributionIds(workIt->value, version);
    require(!ids.empty(), step, "no contributions for version");
    const std::string verdict = verdictFromFirstContribution(workIt->value, version);
    const std::string sealed = app.sealDecision(
        workId, version, decisionId, proposerMember, proposerAssignment,
        verdict, ids, nowMs, nullptr);
    const auto result = parse(sealed, step + ".seal");
    require(boolean(result, "ok"), step + ".seal",
            "seal failed: " + sealed);
    return sealed;
}

inline std::string adoptWork(AppStore& app, const std::string& requestId,
                             const std::string& actorMember,
                             const std::string& actorAssignment,
                             const std::string& workId, int version,
                             const std::string& decisionId, int64_t nowMs,
                             const std::string& step = "adopt")
{
    const std::string result = app.adopt(requestId, actorMember, actorAssignment,
                                         workId, version, decisionId, nowMs);
    parse(result, step);
    return result;
}

// Finds an adopted/missing attempt and submits a trusted late usage report
// through the public SDK, then re-synchronizes the application projection.
inline std::string reportLateUsage(AppStore& app, ContinuityEnv& env,
                                   const std::string& workId, int version,
                                   const std::string& nodeId, int64_t total,
                                   const std::string& eventId, int64_t nowMs,
                                   const std::string& step = "late_usage")
{
    auto work = workJson(app, workId, step + ".query");
    auto workIt = work.FindMember("work");
    require(workIt != work.MemberEnd(), step + ".query", "missing work");
    auto ledgerIt = workIt->value.FindMember("ledger");
    require(ledgerIt != workIt->value.MemberEnd() && ledgerIt->value.IsObject(),
            step + ".query", "missing ledger");
    const rapidjson::Value& ledger = ledgerIt->value;
    require(ledger.HasMember("attempts") && ledger["attempts"].IsArray(),
            step + ".query", "missing attempts");
    std::string jobId, leaseId, runnerId, model;
    bool found = false;
    for (const auto& attempt : ledger["attempts"].GetArray()) {
        if (str(attempt, "node_id") != nodeId || i64(attempt, "version") != version)
            continue;
        if (boolean(attempt, "usage_known"))
            continue;
        jobId = str(attempt, "job_id");
        leaseId = str(attempt, "lease_id");
        runnerId = str(attempt, "runner_id");
        model = str(attempt, "model");
        found = true;
        break;
    }
    require(found, step, "no missing attempt found for node " + nodeId);
    std::string intentId;
    auto intentsIt = workIt->value.FindMember("intents");
    if (intentsIt != workIt->value.MemberEnd() && intentsIt->value.IsArray()) {
        for (const auto& intent : intentsIt->value.GetArray()) {
            if (i64(intent, "version") != version)
                continue;
            auto nodesIt = intent.FindMember("nodes");
            if (nodesIt == intent.MemberEnd() || !nodesIt->value.IsArray())
                continue;
            for (const auto& node : nodesIt->value.GetArray()) {
                if (str(node, "node_id") == nodeId) {
                    intentId = str(intent, "intent_id");
                    break;
                }
            }
            if (!intentId.empty())
                break;
        }
    }
    require(!intentId.empty(), step, "intent not found for late usage");

    takt::sdk::ClientConfig cfg;
    cfg.host = env.host();
    cfg.port = env.port();
    cfg.pollMs = 20;
    takt::sdk::Client client(cfg);
    takt::sdk::UsageInput usage;
    usage.source = "offline-sim";
    usage.eventId = eventId;
    usage.model = model;
    usage.unit = "tokens";
    usage.measure = "measured";
    usage.hasTotal = true;
    usage.total = total;
    usage.details = {{"input_tokens", total * 3 / 5},
                     {"output_tokens", total - total * 3 / 5}};
    usage.occurredAtMs = nowMs;
    const auto reported = client.reportUsage(jobId, leaseId, runnerId, usage);
    require(reported.ok, step + ".sdk_report",
            "reportUsage failed: HTTP " + std::to_string(reported.status)
                + " " + reported.body + " " + reported.error);
    const std::string syncJson = app.syncIntent(intentId, env.host(), env.port(), nowMs);
    const auto synced = parse(syncJson, step + ".sync");
    require(boolean(synced, "ok"), step + ".sync",
            "sync failed: " + stringify(synced));
    return "{\"job_id\":" + q(jobId)
        + ",\"lease_id\":" + q(leaseId)
        + ",\"runner_id\":" + q(runnerId)
        + ",\"model\":" + q(model)
        + ",\"event_id\":" + q(eventId)
        + ",\"total\":" + std::to_string(total)
        + ",\"http_status\":" + std::to_string(reported.status)
        + ",\"sdk_response\":" + reported.body.substr(0, 0) + "null}";
}

} // namespace detail
} // namespace continuity
