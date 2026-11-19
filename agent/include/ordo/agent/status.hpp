#pragma once

#include <optional>
#include <string>

namespace ordo::agent {

enum class JobStatus {
    Blocked,
    Queued,
    Running,
    Succeeded,
    Failed,
    Canceled,
};

enum class FlowStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Canceled,
};

const char* jobStatusName(JobStatus status);
const char* flowStatusName(FlowStatus status);

std::optional<JobStatus> jobStatusFromName(const std::string& name);
std::optional<FlowStatus> flowStatusFromName(const std::string& name);

bool isTerminal(JobStatus status);
bool isTerminal(FlowStatus status);

} // namespace ordo::agent