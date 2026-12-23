#pragma once

#include <string>

namespace takt::usage_demo {

struct ScenarioResult {
    bool ok = false;
    std::string error;
    // Detailed, self-contained JSON output for the command-line drill.
    std::string detailJson;
};

// Runs the offline E01 ("e01") or E02 ("e02") business scenario through the
// public SDK, real controller/SQLite, runner and Capsule adapter with a
// controlled AgentRuntime. A non-empty rootDir is used for reproduction;
// otherwise a temporary directory is created and removed after the run.
ScenarioResult runUsageScenario(const std::string& scenario,
                                const std::string& rootDir = {});

} // namespace takt::usage_demo
