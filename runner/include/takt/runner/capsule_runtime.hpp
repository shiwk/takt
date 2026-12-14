#pragma once

#include <memory>
#include <string>

#include "capsule/agent.hpp"
#include "capsule/artifact.hpp"
#include "takt/runner/runner.hpp"

namespace takt::runner {

// Bridges Takt's job lifecycle to Capsule's AgentRuntime.  Takt owns the
// lease/retry/cancel state; this adapter owns only one bounded Capsule run.
class CapsuleRuntime final : public Runtime {
public:
    CapsuleRuntime(
        std::shared_ptr<capsule::sdk::AgentRuntime> runtime,
        std::shared_ptr<capsule::sdk::ArtifactStore> artifacts = nullptr,
        capsule::sdk::Budget budget = capsule::sdk::Budget());

    RuntimeResult run(const agent::TaskEnvelope& task, const AbortFn& aborted) override;

private:
    std::shared_ptr<capsule::sdk::AgentRuntime> runtime_;
    std::shared_ptr<capsule::sdk::ArtifactStore> artifacts_;
    capsule::sdk::Budget budget_;
    capsule::sdk::ToolRegistry tools_;
};

} // namespace takt::runner