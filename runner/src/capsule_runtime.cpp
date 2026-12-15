#include "takt/runner/capsule_runtime.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

#include "takt/agent/json.hpp"
#include "takt/http/sha256.hpp"

namespace takt::runner {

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

    if (aborted && aborted())
        return {false, {}, "aborted"};
    if (!result.ok)
        return {false, {},
                result.error.empty() ? "capsule runtime failed" : result.error};

    const std::string key = envelope.leaseId.empty()
        ? "jobs/" + envelope.jobId + "/result.json"
        : "jobs/" + envelope.jobId + "/" + envelope.leaseId + "/result.json";
    if (artifacts_) {
        capsule::sdk::Artifact artifact;
        artifact.key = key;
        artifact.content_type = "application/json";
        artifact.metadata_json = "{}";
        artifact.data = result.output_json.empty() ? "{}" : result.output_json;

        // The upload must finish before the lease deadline. A result that
        // cannot be stored in time is not a success, because the controller
        // would reject or reclaim the attempt anyway.
        int transferTimeoutMs = 0;
        if (envelope.deadlineAtMs > 0) {
            const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
            const std::int64_t remaining = envelope.deadlineAtMs - nowMs;
            if (remaining <= 0)
                return {false, {}, "deadline exceeded before artifact upload"};
            transferTimeoutMs = static_cast<int>(
                std::min<std::int64_t>(remaining, 60'000));
        }
        if (!artifacts_->put(artifact, transferTimeoutMs))
            return {false, {}, "cannot store capsule result artifact"};
        return {true, "artifact://" + key,
                http::sha256Hex(artifact.data),
                static_cast<std::int64_t>(artifact.data.size()), {}};
    }

    // Without an artifact store the result URI is still stable and useful to
    // the controller's event log, even if the payload is not persisted.
    return {true, "capsule://" + key, {}};
}

} // namespace takt::runner