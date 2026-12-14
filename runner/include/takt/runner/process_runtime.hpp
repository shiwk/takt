#pragma once

#include <string>
#include <vector>

#include "takt/runner/runner.hpp"

namespace takt::runner {

struct ProcessRuntimeConfig {
    // Absolute path to the worker executable.
    std::string executable;
    // Extra arguments appended after --job-file and --result-file.
    std::vector<std::string> extraArgs;
    int pollMs = 50;
    int terminateGraceMs = 2000;
};

// Executes one job in its own OS process. The worker reads a job JSON file and
// atomically publishes a result JSON file. The child inherits only a small
// environment allowlist (PATH, HOME, TMPDIR, LANG, LC_ALL), so application
// credentials are not leaked into agent harnesses by default. Aborting sends
// SIGTERM, waits terminateGraceMs, then sends SIGKILL.
class ProcessRuntime final : public Runtime {
public:
    explicit ProcessRuntime(ProcessRuntimeConfig config);

    RuntimeResult run(const agent::TaskEnvelope& task, const AbortFn& aborted) override;

private:
    ProcessRuntimeConfig config_;
};

// Resolves <directory of the current executable>/takt_job_worker. Falls
// back to the bare name when /proc/self/exe is unavailable.
std::string defaultJobWorkerPath();

} // namespace takt::runner