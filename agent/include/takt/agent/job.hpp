#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include "takt/agent/policy.hpp"
#include "takt/agent/status.hpp"
#include "takt/agent/types.hpp"

namespace takt::agent {

// A job is one scheduled execution of one node. Runtime and model are copied
// from the AgentSpec at submission time so that editing an agent definition
// cannot change the meaning of an already submitted flow.
struct Job {
    std::string id;
    std::string flowId;
    std::string nodeId;
    std::string parentJobId;
    std::string agentSpecId;
    std::string runtime;
    std::string model;
    std::string promptRef;
    Policy policy;
    JobStatus status = JobStatus::Blocked;
    int priority = 0;
    int attempts = 0;
    int maxAttempts = 3;
    Timestamp availableAtMs = 0;
    Timestamp createdAtMs = 0;
    Timestamp updatedAtMs = 0;
    Timestamp startedAtMs = 0;
    Timestamp finishedAtMs = 0;
    std::string leaseOwner;
    std::string leaseId;
    std::string completedLeaseId;
    Timestamp leaseExpiresAtMs = 0;
    std::string inputUri;
    // Runner capabilities required by this job.
    std::vector<std::string> requiredCapabilities;
    // Output names the node declares; immutable requirement for delivery.
    std::vector<std::string> declaredOutputs;
    // Canonical digest of the accepted completion request, used to reject
    // conflicting replays under the same lease.
    std::string completionDigest;
    // Monotonic lease renewal sequence returned by heartbeat responses.
    int leaseRenewSeq = 0;
    // Resolved named inputs and adopted named outputs for this attempt.
    std::map<std::string, std::string> inputs;
    // SHA-256 per input or output name when the controller knows it.
    std::map<std::string, std::string> inputHashes;
    std::map<std::string, std::int64_t> inputSizes;
    std::map<std::string, std::string> outputHashes;
    std::map<std::string, std::int64_t> outputSizes;
    std::map<std::string, std::string> outputs;
    std::string resultUri;
    std::string resultSha256;
    std::int64_t resultSize = -1;
    std::string error;
    // Stable key for the future queue implementation: a duplicate enqueue of
    // the same node in the same flow is the same unit of work.
    std::string idempotencyKey;
};

struct CompletionOutput {
    std::string uri;
    std::string sha256;
    std::int64_t size = -1;
};

// Unambiguous canonical description of one completion request. It binds the
// attempt identity (job, lease, runner) to the complete result content, the
// same way for the controller and the runner's receipt verification.
std::string completionRequestDigest(
    const std::string& jobId,
    const std::string& leaseId,
    const std::string& runnerId,
    bool success,
    const std::string& resultUri,
    const std::string& resultSha256,
    std::int64_t resultSize,
    const std::map<std::string, CompletionOutput>& outputs,
    const std::string& error);

} // namespace takt::agent