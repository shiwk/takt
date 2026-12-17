#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "takt/agent/job.hpp"
#include "takt/agent/policy.hpp"
#include "takt/agent/types.hpp"

namespace takt::agent {

// Version of the worker execution contract. A runner advertises the versions
// it understands; a controller must not hand it a task requiring another one.
constexpr int kTaskProtocolVersion = 1;

// The execution-only view of a scheduled job. Workers read this envelope
// instead of the controller's full Job JSON, so scheduling fields such as
// retry budgets and lease bookkeeping stay inside Takt.
struct TaskEnvelope {
    int protocolVersion = kTaskProtocolVersion;
    std::string flowId;
    std::string jobId;
    std::string nodeId;
    std::string agentId;
    std::string leaseId;
    int attempt = 0;
    // Human-readable objective for the agent.
    std::string goal;
    std::string runtime;
    std::string model;
    std::string promptRef;
    Policy policy;
    // Resolved named inputs: URI per input name. A legacy node with only
    // input_uri exposes it as the "input" entry.
    std::map<std::string, std::string> inputs;
    // SHA-256 per input name, parallel to inputs.
    std::map<std::string, std::string> inputHashes;
    // Output names this attempt must produce.
    std::vector<std::string> outputs;
    // True only when the job negotiated named-outputs.v1. Legacy single
    // declarations keep the raw whole-body result contract.
    bool strictNamedOutputs = false;
    // Absolute work-budget deadline in milliseconds since the Unix epoch;
    // zero means no per-attempt budget.
    Timestamp deadlineAtMs = 0;
    // Live lease deadline shared with the runner's heartbeat loop. Set only
    // in-process; never serialized to the worker.
    std::shared_ptr<std::atomic<Timestamp>> leaseDeadline;
    // Stable identifier shared by all jobs of one flow.
    std::string correlationId;
};

TaskEnvelope taskEnvelopeFromJob(const Job& job);

} // namespace takt::agent