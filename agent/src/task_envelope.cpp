#include "takt/agent/task_envelope.hpp"

namespace takt::agent {

TaskEnvelope taskEnvelopeFromJob(const Job& job)
{
    TaskEnvelope envelope;
    envelope.protocolVersion = kTaskProtocolVersion;
    envelope.flowId = job.flowId;
    envelope.jobId = job.id;
    envelope.nodeId = job.nodeId;
    envelope.agentId = job.agentSpecId;
    envelope.leaseId = job.leaseId;
    envelope.attempt = job.attempts;
    envelope.goal = job.nodeId;
    envelope.runtime = job.runtime;
    envelope.model = job.model;
    envelope.promptRef = job.promptRef;
    envelope.policy = job.policy;
    envelope.inputs = job.inputs;
    envelope.inputHashes = job.inputHashes;
    envelope.outputs = job.declaredOutputs;
    for (const std::string& capability : job.requiredCapabilities) {
        if (capability == "named-outputs.v1") {
            envelope.strictNamedOutputs = true;
            break;
        }
    }
    if (!job.inputUri.empty() && !envelope.inputs.count("input"))
        envelope.inputs["input"] = job.inputUri;
    envelope.deadlineAtMs = job.leaseExpiresAtMs;
    envelope.correlationId = job.flowId;
    return envelope;
}

} // namespace takt::agent