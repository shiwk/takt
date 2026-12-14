#pragma once

#include <rapidjson/document.h>

#include <stdexcept>
#include <string>
#include <vector>

#include "takt/agent/agent_spec.hpp"
#include "takt/agent/event.hpp"
#include "takt/agent/flow.hpp"
#include "takt/agent/job.hpp"
#include "takt/agent/policy.hpp"
#include "takt/agent/store.hpp"
#include "takt/agent/task_envelope.hpp"

namespace takt::agent {

class JsonError final : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

rapidjson::Document parseJsonObject(const std::string& text);

std::string toJson(const Policy& policy);
std::string toJson(const AgentSpec& spec);
std::string toJson(const Job& job);
std::string toJson(const FlowSpec& spec);
std::string toJson(const Flow& flow);
std::string toJson(const Event& event);
std::string toJson(const RunnerInfo& runner);
std::string toJson(const TaskEnvelope& task);

Policy policyFromJson(const rapidjson::Value& value);
AgentSpec agentSpecFromJson(const rapidjson::Value& value);
Job jobFromJson(const rapidjson::Value& value);
FlowSpec flowSpecFromJson(const rapidjson::Value& value);
Flow flowFromJson(const rapidjson::Value& value);
Event eventFromJson(const rapidjson::Value& value);
RunnerInfo runnerInfoFromJson(const rapidjson::Value& value);
TaskEnvelope taskEnvelopeFromJson(const rapidjson::Value& value);

// Body of POST /v1/flows. Agents are submitted together with the flow so the
// controller never has to trust a mutable global registry at admission time.
struct SubmitRequest {
    std::string idempotencyKey;
    FlowSpec flow;
    std::vector<AgentSpec> agents;
};

SubmitRequest submitRequestFromJson(const rapidjson::Document& document);

// Small helpers shared by the HTTP layer and tests.
std::string jsonString(const rapidjson::Value& object,
                       const char* key,
                       const std::string& fallback = {});
int jsonInt(const rapidjson::Value& object, const char* key, int fallback = 0);
std::int64_t jsonInt64(const rapidjson::Value& object,
                       const char* key,
                       std::int64_t fallback = 0);
bool jsonBool(const rapidjson::Value& object, const char* key, bool fallback = false);
std::vector<std::string> jsonStringArray(const rapidjson::Value& object,
                                         const char* key);

} // namespace takt::agent