#pragma once

#include <string>
#include <vector>

#include "takt/agent/agent_spec.hpp"
#include "takt/agent/status.hpp"
#include "takt/agent/types.hpp"

namespace takt::agent {

// One node in a flow DAG. dependsOn is empty for a root node.
struct FlowNode {
    std::string id;
    std::string agentId;
    std::vector<std::string> dependsOn;
    std::string inputUri;
    int priority = 0;
    // Zero means "use the scheduler default".
    int maxAttempts = 0;
};

struct FlowSpec {
    std::string name;
    std::vector<FlowNode> nodes;
    // Zero means no per-flow cap.
    int maxConcurrency = 0;
};

struct Flow {
    std::string id;
    FlowSpec spec;
    FlowStatus status = FlowStatus::Queued;
    Timestamp createdAtMs = 0;
    Timestamp updatedAtMs = 0;
};

struct ValidationResult {
    bool ok = true;
    std::string error;
};

// Checks duplicate node ids, missing dependencies, cycles, empty flows and
// references to agents that are not in the registry.
ValidationResult validateFlow(const FlowSpec& spec, const AgentRegistry& registry);

} // namespace takt::agent