#pragma once

#include <map>
#include <string>
#include <vector>

#include "takt/agent/agent_spec.hpp"
#include "takt/agent/status.hpp"
#include "takt/agent/types.hpp"

namespace takt::agent {

// A named input is either a static URI or a reference to a direct
// predecessor's declared output.
struct FlowInputRef {
    std::string uri;
    std::string fromNode;
    std::string output;
    // Optional client-supplied SHA-256 of a static URI. The controller
    // resolves and verifies it when artifact storage is available.
    std::string sha256;
};

struct FlowOutputRef {
    std::string fromNode;
    std::string output;
};

// One node in a flow DAG. dependsOn is empty for a root node.
struct FlowNode {
    std::string id;
    std::string agentId;
    std::vector<std::string> dependsOn;
    std::string inputUri;
    std::map<std::string, FlowInputRef> inputs;
    std::vector<std::string> outputs;
    // Runner capabilities this node needs, e.g. "task-envelope.v1".
    std::vector<std::string> requiredCapabilities;
    int priority = 0;
    // Zero means "use the scheduler default".
    int maxAttempts = 0;
};

struct FlowSpec {
    std::string name;
    std::vector<FlowNode> nodes;
    // Named final outputs exposed by the flow.
    std::map<std::string, FlowOutputRef> outputs;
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

// Shared output-name -> artifact-key segment rule. Both submission validation
// and the runner use this mapping so collisions are caught before execution.
std::string outputArtifactSegment(const std::string& name);
bool validateOutputNames(const std::vector<std::string>& names,
                         std::string& error);

} // namespace takt::agent