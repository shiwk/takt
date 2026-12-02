#pragma once

#include <string>
#include <vector>

namespace takt::agent {

// A policy is advisory to the runtime adapter and enforced by the runner
// sandbox. The scheduler stores it with the job so a retry cannot silently
// acquire broader permissions than the original submission.
struct Policy {
    std::string sandbox = "workspace-write";
    std::string network = "none";
    std::vector<std::string> tools;
    int maxTurns = 0;
    int wallSeconds = 0;
    int maxChildren = 0;
    int maxDepth = 0;
};

} // namespace takt::agent