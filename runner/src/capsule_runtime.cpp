#include "takt/runner/capsule_runtime.hpp"

#include <stdexcept>
#include <string>
#include <utility>

#include "takt/agent/json.hpp"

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

RuntimeResult CapsuleRuntime::run(const agent::Job& job, const AbortFn& aborted)
{
    if (aborted && aborted())
        return {false, {}, "aborted"};

    capsule::sdk::AgentSpec spec;
    spec.id = job.agentSpecId.empty() ? job.id : job.agentSpecId;
    spec.role = job.nodeId;
    spec.task_type = job.runtime.empty() ? "agent" : job.runtime;
    spec.prompt_ref = job.promptRef;
    spec.policy.sandbox = job.policy.sandbox;
    spec.policy.network = job.policy.network;
    spec.policy.tools = job.policy.tools;
    spec.policy.max_turns = job.policy.maxTurns;
    spec.policy.wall_seconds = job.policy.wallSeconds;
    spec.policy.max_children = job.policy.maxChildren;
    spec.policy.max_depth = job.policy.maxDepth;
    spec.tools = job.policy.tools;
    spec.budget = budget_;
    if (job.policy.maxTurns > 0)
        spec.budget.max_steps = job.policy.maxTurns;
    if (job.policy.wallSeconds > 0)
        spec.budget.max_seconds = job.policy.wallSeconds;

    capsule::sdk::AgentTask task;
    task.goal = job.nodeId;
    try {
        task.input_json = agent::toJson(job);
    } catch (const std::exception& error) {
        return {false, {}, std::string("cannot serialize job: ") + error.what()};
    }

    capsule::sdk::TraceContext trace;
    trace.trace_id = job.id;
    trace.span_id = job.id;
    trace.correlation_id = job.flowId;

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

    const std::string key = job.leaseId.empty()
        ? "jobs/" + job.id + "/result.json"
        : "jobs/" + job.id + "/" + job.leaseId + "/result.json";
    if (artifacts_) {
        capsule::sdk::Artifact artifact;
        artifact.key = key;
        artifact.content_type = "application/json";
        artifact.metadata_json = "{}";
        artifact.data = result.output_json.empty() ? "{}" : result.output_json;
        if (!artifacts_->put(artifact))
            return {false, {}, "cannot store capsule result artifact"};
        return {true, "artifact://" + key, {}};
    }

    // Without an artifact store the result URI is still stable and useful to
    // the controller's event log, even if the payload is not persisted.
    return {true, "capsule://" + key, {}};
}

} // namespace takt::runner