#pragma once

#include <string>

#include "capsule/agent.hpp"

namespace continuity {

// Offline deterministic Capsule runtime used by the continuity application
// experiment. It interprets only the isolated, materialized node input file
// (never conversation/chat history) and attaches trusted usage metadata on
// the runtime side, outside the business output.
class DeterministicRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec& spec,
                                  const capsule::sdk::AgentTask& task,
                                  capsule::sdk::AgentContext& context) override;
};

} // namespace continuity
