#include "takt/runner/capsule_runtime.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

#include <rapidjson/document.h>
#include <rapidjson/error/en.h>
#include <rapidjson/reader.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include "takt/agent/flow.hpp"
#include "takt/agent/json.hpp"
#include "takt/http/sha256.hpp"

namespace takt::runner {
namespace {

// Validates the top-level object keys of a strict named-output result before
// any artifact is uploaded. The SAX reader checks JSON syntax and lets us
// observe every key occurrence, so duplicate keys cannot be hidden by an
// ordinary Document lookup.
class StrictTopLevelKeys final
    : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, StrictTopLevelKeys> {
public:
    bool StartObject()
    {
        if (depth_ == 0) {
            if (rootObject_ || rootFinished_)
                return false;
            rootObject_ = true;
        }
        ++depth_;
        return true;
    }
    bool EndObject(rapidjson::SizeType)
    {
        if (depth_ <= 0)
            return false;
        --depth_;
        if (depth_ == 0)
            rootFinished_ = true;
        return true;
    }
    bool StartArray() { return true; }
    bool EndArray(rapidjson::SizeType) { return true; }
    bool Key(const char* str, rapidjson::SizeType length, bool)
    {
        if (depth_ != 1)
            return true;
        keys_.emplace_back(str, length);
        return true;
    }
    bool Null() { return true; }
    bool Bool(bool) { return true; }
    bool Int(int) { return true; }
    bool Uint(unsigned) { return true; }
    bool Int64(std::int64_t) { return true; }
    bool Uint64(std::uint64_t) { return true; }
    bool Double(double) { return true; }
    bool RawNumber(const char*, rapidjson::SizeType, bool) { return true; }
    bool String(const char*, rapidjson::SizeType, bool) { return true; }

    int depth() const { return depth_; }
    bool rootObject() const { return rootObject_; }
    bool rootFinished() const { return rootFinished_; }
    const std::vector<std::string>& keys() const { return keys_; }

private:
    int depth_ = 0;
    bool rootObject_ = false;
    bool rootFinished_ = false;
    std::vector<std::string> keys_;
};

bool validateStrictOutputs(const std::string& raw,
                           const std::vector<std::string>& declared,
                           std::string& error)
{
    StrictTopLevelKeys handler;
    rapidjson::Reader reader;
    rapidjson::StringStream stream(raw.c_str());
    const rapidjson::ParseResult parsed = reader.Parse(stream, handler);
    if (!parsed) {
        error = std::string("output contract: invalid JSON: ")
            + rapidjson::GetParseError_En(parsed.Code());
        return false;
    }
    while (stream.Peek() == ' ' || stream.Peek() == '\t'
           || stream.Peek() == '\r' || stream.Peek() == '\n')
        stream.Take();
    if (stream.Peek() != '\0') {
        error = "output contract: trailing data after JSON object";
        return false;
    }
    if (!handler.rootObject() || !handler.rootFinished()
        || handler.depth() != 0) {
        error = "output contract: result must be a JSON object";
        return false;
    }
    std::set<std::string> expected(declared.begin(), declared.end());
    std::set<std::string> seen;
    for (const std::string& key : handler.keys()) {
        if (!seen.insert(key).second) {
            error = "output contract: duplicate output '" + key + "'";
            return false;
        }
    }
    for (const std::string& name : declared) {
        if (!seen.count(name)) {
            error = "output contract: missing output '" + name + "'";
            return false;
        }
    }
    for (const std::string& key : seen) {
        if (!expected.count(key)) {
            error = "output contract: unexpected output '" + key + "'";
            return false;
        }
    }
    return true;
}


agent::UsageData mapCapsuleUsage(const capsule::sdk::Usage& usage)
{
    agent::UsageData out;
    if (!usage.present)
        return out;
    out.present = true;
    out.source = usage.source;
    out.eventId = usage.event_id;
    out.model = usage.model;
    out.unit = usage.unit;
    out.measure = usage.measure;
    out.hasTotal = usage.has_total;
    out.total = usage.total;
    out.details = usage.details;
    out.occurredAtMs = usage.occurred_at_ms;
    out.currency = usage.currency;
    return out;
}

} // namespace

CapsuleRuntime::CapsuleRuntime(
    std::shared_ptr<capsule::sdk::AgentRuntime> runtime,
    std::shared_ptr<capsule::sdk::ArtifactStore> artifacts,
    capsule::sdk::Budget budget)
    : runtime_(std::move(runtime))
    , artifacts_(std::move(artifacts))
    , budget_(budget)
{
    if (!runtime_)
        throw std::invalid_argument("CapsuleRuntime requires an AgentRuntime");
}

RuntimeResult CapsuleRuntime::run(const agent::TaskEnvelope& envelope,
                                 const AbortFn& aborted)
{
    if (aborted && aborted())
        return {false, {}, "aborted"};

    capsule::sdk::AgentSpec spec;
    spec.id = envelope.agentId.empty() ? envelope.jobId : envelope.agentId;
    spec.role = envelope.nodeId;
    spec.task_type = envelope.runtime.empty() ? "agent" : envelope.runtime;
    spec.prompt_ref = envelope.promptRef;
    spec.policy.sandbox = envelope.policy.sandbox;
    spec.policy.network = envelope.policy.network;
    spec.policy.tools = envelope.policy.tools;
    spec.policy.max_turns = envelope.policy.maxTurns;
    spec.policy.wall_seconds = envelope.policy.wallSeconds;
    spec.policy.max_children = envelope.policy.maxChildren;
    spec.policy.max_depth = envelope.policy.maxDepth;
    spec.tools = envelope.policy.tools;
    spec.budget = budget_;
    if (envelope.policy.maxTurns > 0)
        spec.budget.max_steps = envelope.policy.maxTurns;
    if (envelope.policy.wallSeconds > 0)
        spec.budget.max_seconds = envelope.policy.wallSeconds;

    capsule::sdk::AgentTask task;
    task.goal = envelope.goal;
    try {
        task.input_json = agent::toJson(envelope);
    } catch (const std::exception& error) {
        return {false, {}, std::string("cannot serialize job: ") + error.what()};
    }

    capsule::sdk::TraceContext trace;
    trace.trace_id = envelope.jobId;
    trace.span_id = envelope.jobId;
    trace.correlation_id = envelope.correlationId;
    trace.attempt_id = envelope.leaseId.empty()
        ? envelope.jobId : envelope.jobId + "-" + envelope.leaseId;

    capsule::sdk::AgentContext context{
        tools_, budget_, trace,
        [&aborted]() { return aborted && aborted(); }};

    capsule::sdk::AgentResult result;
    try {
        result = runtime_->run(spec, task, context);
    } catch (const std::exception& error) {
        return {false, {}, std::string("capsule runtime failed: ") + error.what()};
    } catch (...) {
        return {false, {}, "capsule runtime failed"};
    }

    const agent::UsageData mappedUsage = mapCapsuleUsage(result.usage);
    auto failure = [&mappedUsage](std::string message) {
        RuntimeResult failed{false, {}, std::move(message)};
        failed.usage = mappedUsage;
        return failed;
    };
    if (result.cleanup_pending) {
        RuntimeResult pending{false, {},
            result.error.empty() ? "cleanup_pending" : result.error};
        pending.cleanupPending = true;
        pending.usage = mappedUsage;
        return pending;
    }
    if (aborted && aborted())
        return failure("aborted");
    if (!result.ok)
        return failure(result.error.empty() ? "capsule runtime failed"
                                            : result.error);

    int transferTimeoutMs = 0;
    const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    agent::Timestamp effectiveDeadline = envelope.deadlineAtMs;
    if (envelope.leaseDeadline) {
        const agent::Timestamp liveLease = envelope.leaseDeadline->load();
        if (liveLease > 0
            && (effectiveDeadline == 0 || liveLease < effectiveDeadline))
            effectiveDeadline = liveLease;
    }
    if (effectiveDeadline > 0) {
        const std::int64_t remaining = effectiveDeadline - nowMs;
        if (remaining <= 0)
            return failure("deadline exceeded before artifact upload");
        transferTimeoutMs = static_cast<int>(
            std::min<std::int64_t>(remaining, 60'000));
    }

    auto outputBase = [&envelope]() {
        return envelope.leaseId.empty()
            ? "jobs/" + envelope.jobId
            : "jobs/" + envelope.jobId + "/" + envelope.leaseId;
    };

    // Reject malformed declarations (including mapped artifact-key
    // collisions) before any upload, even for historical jobs persisted
    // before submission-time validation existed.
    if (!envelope.outputs.empty()) {
        std::string nameError;
        if (!agent::validateOutputNames(envelope.outputs, nameError))
            return failure("output contract: " + nameError);
    }
    // Strict named-output mode is negotiated explicitly (or forced for a
    // multi-output node). Legacy single declarations keep the whole-body
    // result.json contract even when the body contains a same-named field.
    if (!envelope.outputs.empty() && envelope.strictNamedOutputs && !artifacts_)
        return failure(
            "output contract: artifact store is required for named outputs");
    if (!envelope.outputs.empty() && envelope.strictNamedOutputs && artifacts_) {
        std::string contractError;
        if (!validateStrictOutputs(result.output_json, envelope.outputs,
                                   contractError))
            return failure(contractError);
        rapidjson::Document document;
        document.Parse(result.output_json.c_str());
        if (document.HasParseError() || !document.IsObject())
            return failure("output contract: result must be a JSON object");
        RuntimeResult named;
        named.success = true;
        named.usage = mappedUsage;
        for (const std::string& name : envelope.outputs) {
            const auto member = document.FindMember(name.c_str());
            if (member == document.MemberEnd())
                return failure(
                    "output contract: missing output '" + name + "'");
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            member->value.Accept(writer);
            capsule::sdk::Artifact artifact;
            const std::string safe = agent::outputArtifactSegment(name);
            artifact.key = outputBase() + "/" + safe + ".json";
            artifact.content_type = "application/json";
            artifact.metadata_json = "{}";
            artifact.data.assign(buffer.GetString(), buffer.GetSize());
            if (!artifacts_->put(artifact, transferTimeoutMs))
                return failure("cannot store capsule output artifact");
            RuntimeResult::Output output;
            output.uri = "artifact://" + artifact.key;
            output.sha256 = http::sha256Hex(artifact.data);
            output.size = static_cast<std::int64_t>(artifact.data.size());
            named.outputs.emplace(name, output);
        }
        if (envelope.outputs.size() == 1) {
            const auto& only = named.outputs.at(envelope.outputs.front());
            named.resultUri = only.uri;
            named.sha256 = only.sha256;
            named.size = only.size;
        }
        // Multiple outputs are delivered only through the named manifest;
        // no first-in-list output becomes an implicit main result.
        return named;
    }

    const std::string key = envelope.leaseId.empty()
        ? "jobs/" + envelope.jobId + "/result.json"
        : "jobs/" + envelope.jobId + "/" + envelope.leaseId + "/result.json";
    if (artifacts_) {
        capsule::sdk::Artifact artifact;
        artifact.key = key;
        artifact.content_type = "application/json";
        artifact.metadata_json = "{}";
        artifact.data = result.output_json.empty() ? "{}" : result.output_json;

        if (!artifacts_->put(artifact, transferTimeoutMs))
            return failure("cannot store capsule result artifact");
        RuntimeResult stored{true, "artifact://" + key,
                http::sha256Hex(artifact.data),
                static_cast<std::int64_t>(artifact.data.size()), {}};
        stored.usage = mappedUsage;
        return stored;
    }

    // Without an artifact store the result URI is still stable and useful to
    // the controller's event log, even if the payload is not persisted.
    RuntimeResult resultOnly{true, "capsule://" + key, {}};
    resultOnly.usage = mappedUsage;
    return resultOnly;
}

} // namespace takt::runner