#pragma once

#include <string>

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
    Timestamp leaseExpiresAtMs = 0;
    std::string inputUri;
    std::string resultUri;
    std::string error;
    // Stable key for the future queue implementation: a duplicate enqueue of
    // the same node in the same flow is the same unit of work.
    std::string idempotencyKey;
};

} // namespace takt::agent