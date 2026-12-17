#include "takt/agent/json.hpp"

#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <cstdint>
#include <limits>
#include <string>
#include <utility>

namespace takt::agent {
namespace {

using Allocator = rapidjson::Document::AllocatorType;

const rapidjson::Value* member(const rapidjson::Value& object, const char* key)
{
    if (!object.IsObject())
        return nullptr;
    const auto it = object.FindMember(key);
    if (it == object.MemberEnd())
        return nullptr;
    return &it->value;
}

void addString(rapidjson::Value& object,
               const char* key,
               const std::string& value,
               Allocator& allocator)
{
    rapidjson::Value name(key, allocator);
    rapidjson::Value text(value.c_str(), static_cast<rapidjson::SizeType>(value.size()), allocator);
    object.AddMember(name, text, allocator);
}

void addInt(rapidjson::Value& object, const char* key, int value, Allocator& allocator)
{
    rapidjson::Value name(key, allocator);
    object.AddMember(name, rapidjson::Value(value), allocator);
}

void addInt64(rapidjson::Value& object,
              const char* key,
              std::int64_t value,
              Allocator& allocator)
{
    rapidjson::Value name(key, allocator);
    object.AddMember(name, rapidjson::Value(value), allocator);
}

void addUint64(rapidjson::Value& object,
               const char* key,
               std::uint64_t value,
               Allocator& allocator)
{
    rapidjson::Value name(key, allocator);
    object.AddMember(name, rapidjson::Value(value), allocator);
}


std::string readString(const rapidjson::Value& object,
                       const char* key,
                       const std::string& fallback = {})
{
    const rapidjson::Value* value = member(object, key);
    if (!value)
        return fallback;
    if (!value->IsString())
        throw JsonError(std::string("field '") + key + "' must be a string");
    return std::string(value->GetString(), value->GetStringLength());
}

int readInt(const rapidjson::Value& object, const char* key, int fallback)
{
    const rapidjson::Value* value = member(object, key);
    if (!value)
        return fallback;
    if (!value->IsInt())
        throw JsonError(std::string("field '") + key + "' must be an integer");
    return value->GetInt();
}

std::int64_t readInt64(const rapidjson::Value& object, const char* key, std::int64_t fallback)
{
    const rapidjson::Value* value = member(object, key);
    if (!value)
        return fallback;
    if (value->IsInt64())
        return value->GetInt64();
    if (value->IsInt())
        return value->GetInt();
    if (value->IsUint64())
        return static_cast<std::int64_t>(value->GetUint64());
    throw JsonError(std::string("field '") + key + "' must be an integer");
}

bool readBool(const rapidjson::Value& object, const char* key, bool fallback)
{
    const rapidjson::Value* value = member(object, key);
    if (!value)
        return fallback;
    if (!value->IsBool())
        throw JsonError(std::string("field '") + key + "' must be a boolean");
    return value->GetBool();
}

void writePolicy(rapidjson::Value& object, const Policy& policy, Allocator& allocator)
{
    addString(object, "sandbox", policy.sandbox, allocator);
    addString(object, "network", policy.network, allocator);
    rapidjson::Value tools(rapidjson::kArrayType);
    for (const std::string& tool : policy.tools)
        tools.PushBack(rapidjson::Value(tool.c_str(), allocator), allocator);
    rapidjson::Value toolsName("tools", allocator);
    object.AddMember(toolsName, tools, allocator);
    addInt(object, "max_turns", policy.maxTurns, allocator);
    addInt(object, "wall_seconds", policy.wallSeconds, allocator);
    addInt(object, "max_children", policy.maxChildren, allocator);
    addInt(object, "max_depth", policy.maxDepth, allocator);
}

Policy readPolicy(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("policy must be an object");

    Policy policy;
    policy.sandbox = readString(value, "sandbox", policy.sandbox);
    policy.network = readString(value, "network", policy.network);
    policy.maxTurns = readInt(value, "max_turns", policy.maxTurns);
    policy.wallSeconds = readInt(value, "wall_seconds", policy.wallSeconds);
    policy.maxChildren = readInt(value, "max_children", policy.maxChildren);
    policy.maxDepth = readInt(value, "max_depth", policy.maxDepth);
    if (const rapidjson::Value* tools = member(value, "tools")) {
        if (!tools->IsArray())
            throw JsonError("policy.tools must be an array");
        for (const rapidjson::Value& tool : tools->GetArray()) {
            if (!tool.IsString())
                throw JsonError("policy.tools entries must be strings");
            policy.tools.emplace_back(tool.GetString(), tool.GetStringLength());
        }
    }
    return policy;
}

void writeAgentSpec(rapidjson::Value& object, const AgentSpec& spec, Allocator& allocator)
{
    addString(object, "id", spec.id, allocator);
    addString(object, "runtime", spec.runtime, allocator);
    addString(object, "model", spec.model, allocator);
    addString(object, "prompt_ref", spec.promptRef, allocator);
    rapidjson::Value policy(rapidjson::kObjectType);
    writePolicy(policy, spec.policy, allocator);
    rapidjson::Value policyName("policy", allocator);
    object.AddMember(policyName, policy, allocator);
}

AgentSpec readAgentSpec(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("agent must be an object");
    AgentSpec spec;
    spec.id = readString(value, "id");
    if (spec.id.empty())
        throw JsonError("agent.id must not be empty");
    spec.runtime = readString(value, "runtime");
    spec.model = readString(value, "model");
    spec.promptRef = readString(value, "prompt_ref");
    if (const rapidjson::Value* policy = member(value, "policy"))
        spec.policy = readPolicy(*policy);
    return spec;
}

void writeStringMap(rapidjson::Value& object,
                    const char* key,
                    const std::map<std::string, std::string>& values,
                    Allocator& allocator)
{
    rapidjson::Value valuesJson(rapidjson::kObjectType);
    for (const auto& entry : values) {
        rapidjson::Value name(entry.first.c_str(), allocator);
        valuesJson.AddMember(name, rapidjson::Value(
            entry.second.c_str(), allocator), allocator);
    }
    rapidjson::Value name(key, allocator);
    object.AddMember(name, valuesJson, allocator);
}

std::map<std::string, std::string> readStringMap(const rapidjson::Value& object,
                                                 const char* key)
{
    std::map<std::string, std::string> result;
    const rapidjson::Value* values = member(object, key);
    if (!values || !values->IsObject())
        return result;
    for (auto it = values->MemberBegin(); it != values->MemberEnd(); ++it) {
        if (it->value.IsString())
            result.emplace(std::string(it->name.GetString(), it->name.GetStringLength()),
                           std::string(it->value.GetString(), it->value.GetStringLength()));
    }
    return result;
}

void writeInt64Map(rapidjson::Value& object,
                   const char* key,
                   const std::map<std::string, std::int64_t>& values,
                   Allocator& allocator)
{
    rapidjson::Value valuesJson(rapidjson::kObjectType);
    for (const auto& entry : values) {
        rapidjson::Value name(entry.first.c_str(), allocator);
        valuesJson.AddMember(name, entry.second, allocator);
    }
    rapidjson::Value name(key, allocator);
    object.AddMember(name, valuesJson, allocator);
}

std::map<std::string, std::int64_t> readInt64Map(const rapidjson::Value& object,
                                                 const char* key)
{
    std::map<std::string, std::int64_t> result;
    const rapidjson::Value* values = member(object, key);
    if (!values || !values->IsObject())
        return result;
    for (auto it = values->MemberBegin(); it != values->MemberEnd(); ++it) {
        if (it->value.IsInt64())
            result.emplace(std::string(it->name.GetString(), it->name.GetStringLength()),
                           it->value.GetInt64());
    }
    return result;
}

void writeStringArray(rapidjson::Value& object,
                     const char* key,
                     const std::vector<std::string>& values,
                     Allocator& allocator)
{
    rapidjson::Value array(rapidjson::kArrayType);
    for (const std::string& value : values)
        array.PushBack(rapidjson::Value(value.c_str(), allocator), allocator);
    rapidjson::Value name(key, allocator);
    object.AddMember(name, array, allocator);
}

std::vector<std::string> readStringArray(const rapidjson::Value& object,
                                         const char* key)
{
    std::vector<std::string> result;
    const rapidjson::Value* values = member(object, key);
    if (!values)
        return result;
    if (!values->IsArray())
        throw JsonError(std::string(key) + " must be an array");
    for (const rapidjson::Value& value : values->GetArray()) {
        if (!value.IsString())
            throw JsonError(std::string(key) + " entries must be strings");
        result.emplace_back(value.GetString(), value.GetStringLength());
    }
    return result;
}

void writeJob(rapidjson::Value& object, const Job& job, Allocator& allocator)
{
    addString(object, "id", job.id, allocator);
    addString(object, "flow_id", job.flowId, allocator);
    addString(object, "node_id", job.nodeId, allocator);
    addString(object, "parent_job_id", job.parentJobId, allocator);
    addString(object, "agent_spec_id", job.agentSpecId, allocator);
    addString(object, "runtime", job.runtime, allocator);
    addString(object, "model", job.model, allocator);
    addString(object, "prompt_ref", job.promptRef, allocator);
    rapidjson::Value policy(rapidjson::kObjectType);
    writePolicy(policy, job.policy, allocator);
    rapidjson::Value policyName("policy", allocator);
    object.AddMember(policyName, policy, allocator);
    addString(object, "status", jobStatusName(job.status), allocator);
    addInt(object, "priority", job.priority, allocator);
    addInt(object, "attempts", job.attempts, allocator);
    addInt(object, "max_attempts", job.maxAttempts, allocator);
    addInt64(object, "available_at_ms", job.availableAtMs, allocator);
    addInt64(object, "created_at_ms", job.createdAtMs, allocator);
    addInt64(object, "updated_at_ms", job.updatedAtMs, allocator);
    addInt64(object, "started_at_ms", job.startedAtMs, allocator);
    addInt64(object, "finished_at_ms", job.finishedAtMs, allocator);
    addString(object, "lease_owner", job.leaseOwner, allocator);
    addString(object, "lease_id", job.leaseId, allocator);
    addString(object, "completed_lease_id", job.completedLeaseId, allocator);
    addInt64(object, "lease_expires_at_ms", job.leaseExpiresAtMs, allocator);
    addString(object, "input_uri", job.inputUri, allocator);
    writeStringArray(object, "requires", job.requiredCapabilities, allocator);
    writeStringArray(object, "declared_outputs", job.declaredOutputs, allocator);
    addString(object, "completion_digest", job.completionDigest, allocator);
    addInt(object, "lease_renew_seq", job.leaseRenewSeq, allocator);
    writeStringMap(object, "inputs", job.inputs, allocator);
    writeStringMap(object, "input_hashes", job.inputHashes, allocator);
    writeInt64Map(object, "input_sizes", job.inputSizes, allocator);
    writeStringMap(object, "output_hashes", job.outputHashes, allocator);
    writeInt64Map(object, "output_sizes", job.outputSizes, allocator);
    writeStringMap(object, "outputs", job.outputs, allocator);
    addString(object, "result_uri", job.resultUri, allocator);
    addString(object, "result_sha256", job.resultSha256, allocator);
    addInt64(object, "result_size", job.resultSize, allocator);
    addString(object, "error", job.error, allocator);
    addString(object, "idempotency_key", job.idempotencyKey, allocator);
}

Job readJob(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("job must be an object");

    Job job;
    job.id = readString(value, "id");
    job.flowId = readString(value, "flow_id");
    job.nodeId = readString(value, "node_id");
    job.parentJobId = readString(value, "parent_job_id");
    job.agentSpecId = readString(value, "agent_spec_id");
    job.runtime = readString(value, "runtime");
    job.model = readString(value, "model");
    job.promptRef = readString(value, "prompt_ref");
    if (const rapidjson::Value* policy = member(value, "policy"))
        job.policy = readPolicy(*policy);
    const std::string status = readString(value, "status", "blocked");
    const auto parsed = jobStatusFromName(status);
    if (!parsed)
        throw JsonError("unknown job status: " + status);
    job.status = *parsed;
    job.priority = readInt(value, "priority", 0);
    job.attempts = readInt(value, "attempts", 0);
    job.maxAttempts = readInt(value, "max_attempts", 3);
    job.availableAtMs = readInt64(value, "available_at_ms", 0);
    job.createdAtMs = readInt64(value, "created_at_ms", 0);
    job.updatedAtMs = readInt64(value, "updated_at_ms", 0);
    job.startedAtMs = readInt64(value, "started_at_ms", 0);
    job.finishedAtMs = readInt64(value, "finished_at_ms", 0);
    job.leaseOwner = readString(value, "lease_owner");
    job.leaseId = readString(value, "lease_id");
    job.completedLeaseId = readString(value, "completed_lease_id");
    job.leaseExpiresAtMs = readInt64(value, "lease_expires_at_ms", 0);
    job.inputUri = readString(value, "input_uri");
    job.requiredCapabilities = readStringArray(value, "requires");
    job.declaredOutputs = readStringArray(value, "declared_outputs");
    job.completionDigest = readString(value, "completion_digest");
    job.leaseRenewSeq = readInt(value, "lease_renew_seq", 0);
    job.inputs = readStringMap(value, "inputs");
    job.inputHashes = readStringMap(value, "input_hashes");
    job.inputSizes = readInt64Map(value, "input_sizes");
    job.outputHashes = readStringMap(value, "output_hashes");
    job.outputSizes = readInt64Map(value, "output_sizes");
    job.outputs = readStringMap(value, "outputs");
    job.resultUri = readString(value, "result_uri");
    job.resultSha256 = readString(value, "result_sha256");
    job.resultSize = readInt64(value, "result_size", -1);
    job.error = readString(value, "error");
    job.idempotencyKey = readString(value, "idempotency_key");
    return job;
}

void writeFlowInputs(rapidjson::Value& object,
                    const std::map<std::string, FlowInputRef>& inputs,
                    Allocator& allocator)
{
    rapidjson::Value values(rapidjson::kObjectType);
    for (const auto& entry : inputs) {
        rapidjson::Value ref(rapidjson::kObjectType);
        if (!entry.second.uri.empty())
            addString(ref, "uri", entry.second.uri, allocator);
        if (!entry.second.fromNode.empty())
            addString(ref, "from_node", entry.second.fromNode, allocator);
        if (!entry.second.output.empty())
            addString(ref, "output", entry.second.output, allocator);
        if (!entry.second.sha256.empty())
            addString(ref, "sha256", entry.second.sha256, allocator);
        rapidjson::Value name(entry.first.c_str(), allocator);
        values.AddMember(name, ref, allocator);
    }
    rapidjson::Value name("inputs", allocator);
    object.AddMember(name, values, allocator);
}

std::map<std::string, FlowInputRef> readFlowInputs(const rapidjson::Value& object)
{
    std::map<std::string, FlowInputRef> result;
    const rapidjson::Value* values = member(object, "inputs");
    if (!values || !values->IsObject())
        return result;
    for (auto it = values->MemberBegin(); it != values->MemberEnd(); ++it) {
        if (!it->value.IsObject())
            continue;
        FlowInputRef ref;
        ref.uri = readString(it->value, "uri");
        ref.fromNode = readString(it->value, "from_node");
        ref.output = readString(it->value, "output");
        ref.sha256 = readString(it->value, "sha256");
        result.emplace(std::string(it->name.GetString(), it->name.GetStringLength()),
                       std::move(ref));
    }
    return result;
}

void writeFlowOutputs(rapidjson::Value& object,
                     const std::map<std::string, FlowOutputRef>& outputs,
                     Allocator& allocator)
{
    rapidjson::Value values(rapidjson::kObjectType);
    for (const auto& entry : outputs) {
        rapidjson::Value ref(rapidjson::kObjectType);
        addString(ref, "from_node", entry.second.fromNode, allocator);
        addString(ref, "output", entry.second.output, allocator);
        rapidjson::Value name(entry.first.c_str(), allocator);
        values.AddMember(name, ref, allocator);
    }
    rapidjson::Value name("outputs", allocator);
    object.AddMember(name, values, allocator);
}

std::map<std::string, FlowOutputRef> readFlowOutputs(const rapidjson::Value& object)
{
    std::map<std::string, FlowOutputRef> result;
    const rapidjson::Value* values = member(object, "outputs");
    if (!values || !values->IsObject())
        return result;
    for (auto it = values->MemberBegin(); it != values->MemberEnd(); ++it) {
        if (!it->value.IsObject())
            continue;
        FlowOutputRef ref;
        ref.fromNode = readString(it->value, "from_node");
        ref.output = readString(it->value, "output");
        result.emplace(std::string(it->name.GetString(), it->name.GetStringLength()),
                       std::move(ref));
    }
    return result;
}

void writeFlowNode(rapidjson::Value& object, const FlowNode& node, Allocator& allocator)
{
    addString(object, "id", node.id, allocator);
    addString(object, "agent_id", node.agentId, allocator);
    rapidjson::Value dependsOn(rapidjson::kArrayType);
    for (const std::string& dependency : node.dependsOn)
        dependsOn.PushBack(rapidjson::Value(dependency.c_str(), allocator), allocator);
    rapidjson::Value dependsName("depends_on", allocator);
    object.AddMember(dependsName, dependsOn, allocator);
    addString(object, "input_uri", node.inputUri, allocator);
    writeFlowInputs(object, node.inputs, allocator);
    rapidjson::Value outputs(rapidjson::kArrayType);
    for (const std::string& output : node.outputs)
        outputs.PushBack(rapidjson::Value(output.c_str(), allocator), allocator);
    rapidjson::Value outputsName("outputs", allocator);
    object.AddMember(outputsName, outputs, allocator);
    writeStringArray(object, "requires", node.requiredCapabilities, allocator);
    addInt(object, "priority", node.priority, allocator);
    addInt(object, "max_attempts", node.maxAttempts, allocator);
}

FlowNode readFlowNode(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("flow node must be an object");
    FlowNode node;
    node.id = readString(value, "id");
    node.agentId = readString(value, "agent_id");
    if (const rapidjson::Value* dependsOn = member(value, "depends_on")) {
        if (!dependsOn->IsArray())
            throw JsonError("node.depends_on must be an array");
        for (const rapidjson::Value& dependency : dependsOn->GetArray()) {
            if (!dependency.IsString())
                throw JsonError("node.depends_on entries must be strings");
            node.dependsOn.emplace_back(dependency.GetString(), dependency.GetStringLength());
        }
    }
    node.inputUri = readString(value, "input_uri");
    node.inputs = readFlowInputs(value);
    if (const rapidjson::Value* outputs = member(value, "outputs")) {
        if (!outputs->IsArray())
            throw JsonError("node.outputs must be an array");
        for (const rapidjson::Value& output : outputs->GetArray()) {
            if (!output.IsString())
                throw JsonError("node.outputs entries must be strings");
            node.outputs.emplace_back(output.GetString(), output.GetStringLength());
        }
    }
    node.requiredCapabilities = readStringArray(value, "requires");
    node.priority = readInt(value, "priority", 0);
    node.maxAttempts = readInt(value, "max_attempts", 0);
    return node;
}

void writeFlowSpec(rapidjson::Value& object, const FlowSpec& spec, Allocator& allocator)
{
    addString(object, "name", spec.name, allocator);
    addInt(object, "max_concurrency", spec.maxConcurrency, allocator);
    writeFlowOutputs(object, spec.outputs, allocator);
    rapidjson::Value nodes(rapidjson::kArrayType);
    for (const FlowNode& node : spec.nodes) {
        rapidjson::Value nodeValue(rapidjson::kObjectType);
        writeFlowNode(nodeValue, node, allocator);
        nodes.PushBack(nodeValue, allocator);
    }
    rapidjson::Value nodesName("nodes", allocator);
    object.AddMember(nodesName, nodes, allocator);
}

FlowSpec readFlowSpec(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("flow must be an object");
    FlowSpec spec;
    spec.name = readString(value, "name", "flow");
    spec.maxConcurrency = readInt(value, "max_concurrency", 0);
    spec.outputs = readFlowOutputs(value);
    const rapidjson::Value* nodes = member(value, "nodes");
    if (!nodes || !nodes->IsArray())
        throw JsonError("flow.nodes must be an array");
    for (const rapidjson::Value& node : nodes->GetArray())
        spec.nodes.push_back(readFlowNode(node));
    return spec;
}

void writeTaskEnvelope(rapidjson::Value& object,
                       const TaskEnvelope& task,
                       Allocator& allocator)
{
    addInt(object, "protocol_version", task.protocolVersion, allocator);
    addString(object, "flow_id", task.flowId, allocator);
    addString(object, "job_id", task.jobId, allocator);
    addString(object, "node_id", task.nodeId, allocator);
    addString(object, "agent_id", task.agentId, allocator);
    addString(object, "lease_id", task.leaseId, allocator);
    addInt(object, "attempt", task.attempt, allocator);
    addString(object, "goal", task.goal, allocator);
    addString(object, "runtime", task.runtime, allocator);
    addString(object, "model", task.model, allocator);
    addString(object, "prompt_ref", task.promptRef, allocator);
    rapidjson::Value policy(rapidjson::kObjectType);
    writePolicy(policy, task.policy, allocator);
    rapidjson::Value policyName("policy", allocator);
    object.AddMember(policyName, policy, allocator);
    writeStringMap(object, "inputs", task.inputs, allocator);
    writeStringMap(object, "input_hashes", task.inputHashes, allocator);
    rapidjson::Value outputs(rapidjson::kArrayType);
    for (const std::string& output : task.outputs)
        outputs.PushBack(rapidjson::Value(output.c_str(), allocator), allocator);
    rapidjson::Value outputsName("outputs", allocator);
    object.AddMember(outputsName, outputs, allocator);
    rapidjson::Value strictName("strict_named_outputs", allocator);
    object.AddMember(strictName, task.strictNamedOutputs, allocator);
    addInt64(object, "deadline_at_ms", task.deadlineAtMs, allocator);
    addString(object, "correlation_id", task.correlationId, allocator);
}

TaskEnvelope readTaskEnvelope(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("task envelope must be an object");

    TaskEnvelope task;
    task.protocolVersion = readInt(value, "protocol_version", 0);
    task.flowId = readString(value, "flow_id");
    task.jobId = readString(value, "job_id");
    task.nodeId = readString(value, "node_id");
    task.agentId = readString(value, "agent_id");
    task.leaseId = readString(value, "lease_id");
    task.attempt = readInt(value, "attempt", 0);
    task.goal = readString(value, "goal");
    task.runtime = readString(value, "runtime");
    task.model = readString(value, "model");
    task.promptRef = readString(value, "prompt_ref");
    if (const rapidjson::Value* policy = member(value, "policy"))
        task.policy = readPolicy(*policy);
    task.inputs = readStringMap(value, "inputs");
    task.inputHashes = readStringMap(value, "input_hashes");
    if (const rapidjson::Value* outputs = member(value, "outputs")) {
        if (!outputs->IsArray())
            throw JsonError("task.outputs must be an array");
        for (const rapidjson::Value& output : outputs->GetArray()) {
            if (!output.IsString())
                throw JsonError("task.outputs entries must be strings");
            task.outputs.emplace_back(output.GetString(), output.GetStringLength());
        }
    }
    task.deadlineAtMs = readInt64(value, "deadline_at_ms", 0);
    task.correlationId = readString(value, "correlation_id");
    return task;
}

void writeFlow(rapidjson::Value& object, const Flow& flow, Allocator& allocator)
{
    addString(object, "id", flow.id, allocator);
    rapidjson::Value spec(rapidjson::kObjectType);
    writeFlowSpec(spec, flow.spec, allocator);
    rapidjson::Value specName("spec", allocator);
    object.AddMember(specName, spec, allocator);
    addString(object, "status", flowStatusName(flow.status), allocator);
    addInt64(object, "created_at_ms", flow.createdAtMs, allocator);
    addInt64(object, "updated_at_ms", flow.updatedAtMs, allocator);
}

Flow readFlow(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("flow must be an object");
    Flow flow;
    flow.id = readString(value, "id");
    const rapidjson::Value* spec = member(value, "spec");
    if (!spec)
        throw JsonError("flow.spec is required");
    flow.spec = readFlowSpec(*spec);
    const std::string status = readString(value, "status", "queued");
    const auto parsed = flowStatusFromName(status);
    if (!parsed)
        throw JsonError("unknown flow status: " + status);
    flow.status = *parsed;
    flow.createdAtMs = readInt64(value, "created_at_ms", 0);
    flow.updatedAtMs = readInt64(value, "updated_at_ms", 0);
    return flow;
}

void writeEvent(rapidjson::Value& object, const Event& event, Allocator& allocator)
{
    addString(object, "specversion", event.specVersion, allocator);
    addUint64(object, "seq", event.seq, allocator);
    addString(object, "id", event.id, allocator);
    addString(object, "source", event.source, allocator);
    addString(object, "type", event.type, allocator);
    addString(object, "subject", event.subject, allocator);
    addInt64(object, "time_ms", event.timeMs, allocator);
    addString(object, "flow_id", event.flowId, allocator);
    addString(object, "job_id", event.jobId, allocator);
    addString(object, "correlation_id", event.correlationId, allocator);
    addString(object, "causation_id", event.causationId, allocator);
    addString(object, "traceparent", event.traceParent, allocator);

    rapidjson::Document data;
    data.Parse(event.dataJson.c_str());
    if (!data.HasParseError() && data.IsObject()) {
        rapidjson::Value dataValue;
        dataValue.CopyFrom(data, allocator);
        rapidjson::Value dataName("data", allocator);
        object.AddMember(dataName, dataValue, allocator);
    } else {
        addString(object, "data", event.dataJson, allocator);
    }
}

Event readEvent(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("event must be an object");
    Event event;
    event.specVersion = readString(value, "specversion", event.specVersion);
    event.seq = static_cast<std::uint64_t>(readInt64(value, "seq", 0));
    event.id = readString(value, "id");
    event.source = readString(value, "source");
    event.type = readString(value, "type");
    event.subject = readString(value, "subject");
    event.timeMs = readInt64(value, "time_ms", 0);
    event.flowId = readString(value, "flow_id");
    event.jobId = readString(value, "job_id");
    event.correlationId = readString(value, "correlation_id");
    event.causationId = readString(value, "causation_id");
    event.traceParent = readString(value, "traceparent");
    if (const rapidjson::Value* data = member(value, "data")) {
        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        data->Accept(writer);
        event.dataJson.assign(buffer.GetString(), buffer.GetSize());
    }
    return event;
}

void writeRunnerInfo(rapidjson::Value& object, const RunnerInfo& runner, Allocator& allocator)
{
    addString(object, "id", runner.id, allocator);
    addInt(object, "slots", runner.slots, allocator);
    addString(object, "runtime", runner.runtime, allocator);
    addInt(object, "protocol_version", runner.protocolVersion, allocator);
    writeStringArray(object, "capabilities", runner.capabilities, allocator);
    addInt64(object, "last_heartbeat_ms", runner.lastHeartbeatMs, allocator);
}

RunnerInfo readRunnerInfo(const rapidjson::Value& value)
{
    if (!value.IsObject())
        throw JsonError("runner must be an object");
    RunnerInfo runner;
    runner.id = readString(value, "id");
    runner.slots = readInt(value, "slots", 1);
    runner.runtime = readString(value, "runtime");
    runner.protocolVersion = readInt(value, "protocol_version", 0);
    runner.capabilities = readStringArray(value, "capabilities");
    runner.lastHeartbeatMs = readInt64(value, "last_heartbeat_ms", 0);
    return runner;
}

template <typename WriterFn>
std::string encode(WriterFn writerFn)
{
    rapidjson::Document document;
    document.SetObject();
    writerFn(document, document.GetAllocator());

    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

} // namespace

rapidjson::Document parseJsonObject(const std::string& text)
{
    rapidjson::Document document;
    document.Parse(text.c_str(), static_cast<rapidjson::SizeType>(text.size()));
    if (document.HasParseError()) {
        throw JsonError("invalid JSON at offset "
                        + std::to_string(static_cast<unsigned long long>(document.GetErrorOffset())));
    }
    if (!document.IsObject())
        throw JsonError("JSON body must be an object");
    return document;
}

std::string toJson(const Policy& policy)
{
    return encode([&policy](rapidjson::Document& document, Allocator& allocator) {
        writePolicy(document, policy, allocator);
    });
}

std::string toJson(const AgentSpec& spec)
{
    return encode([&spec](rapidjson::Document& document, Allocator& allocator) {
        writeAgentSpec(document, spec, allocator);
    });
}

std::string toJson(const Job& job)
{
    return encode([&job](rapidjson::Document& document, Allocator& allocator) {
        writeJob(document, job, allocator);
    });
}

std::string toJson(const FlowSpec& spec)
{
    return encode([&spec](rapidjson::Document& document, Allocator& allocator) {
        writeFlowSpec(document, spec, allocator);
    });
}

std::string toJson(const Flow& flow)
{
    return encode([&flow](rapidjson::Document& document, Allocator& allocator) {
        writeFlow(document, flow, allocator);
    });
}

std::string toJson(const TaskEnvelope& task)
{
    return encode([&task](rapidjson::Document& document, Allocator& allocator) {
        writeTaskEnvelope(document, task, allocator);
    });
}

TaskEnvelope taskEnvelopeFromJson(const rapidjson::Value& value)
{
    return readTaskEnvelope(value);
}

std::string toJson(const Event& event)
{
    return encode([&event](rapidjson::Document& document, Allocator& allocator) {
        writeEvent(document, event, allocator);
    });
}

std::string toJson(const RunnerInfo& runner)
{
    return encode([&runner](rapidjson::Document& document, Allocator& allocator) {
        writeRunnerInfo(document, runner, allocator);
    });
}

Policy policyFromJson(const rapidjson::Value& value)
{
    return readPolicy(value);
}

AgentSpec agentSpecFromJson(const rapidjson::Value& value)
{
    return readAgentSpec(value);
}

Job jobFromJson(const rapidjson::Value& value)
{
    return readJob(value);
}

FlowSpec flowSpecFromJson(const rapidjson::Value& value)
{
    return readFlowSpec(value);
}

Flow flowFromJson(const rapidjson::Value& value)
{
    return readFlow(value);
}

Event eventFromJson(const rapidjson::Value& value)
{
    return readEvent(value);
}

RunnerInfo runnerInfoFromJson(const rapidjson::Value& value)
{
    return readRunnerInfo(value);
}

SubmitRequest submitRequestFromJson(const rapidjson::Document& document)
{
    SubmitRequest request;
    request.idempotencyKey = readString(document, "idempotency_key");

    const rapidjson::Value* flow = member(document, "flow");
    if (!flow)
        throw JsonError("flow is required");
    request.flow = readFlowSpec(*flow);

    if (const rapidjson::Value* agents = member(document, "agents")) {
        if (!agents->IsArray())
            throw JsonError("agents must be an array");
        for (const rapidjson::Value& agent : agents->GetArray())
            request.agents.push_back(readAgentSpec(agent));
    }

    return request;
}

std::string jsonString(const rapidjson::Value& object,
                       const char* key,
                       const std::string& fallback)
{
    return readString(object, key, fallback);
}

int jsonInt(const rapidjson::Value& object, const char* key, int fallback)
{
    return readInt(object, key, fallback);
}

std::int64_t jsonInt64(const rapidjson::Value& object,
                       const char* key,
                       std::int64_t fallback)
{
    return readInt64(object, key, fallback);
}

std::vector<std::string> jsonStringArray(const rapidjson::Value& object,
                                         const char* key)
{
    return readStringArray(object, key);
}

bool jsonBool(const rapidjson::Value& object, const char* key, bool fallback)
{
    return readBool(object, key, fallback);
}

} // namespace takt::agent
