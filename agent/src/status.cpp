#include "takt/agent/status.hpp"

namespace takt::agent {

const char* jobStatusName(JobStatus status)
{
    switch (status) {
    case JobStatus::Blocked:
        return "blocked";
    case JobStatus::Queued:
        return "queued";
    case JobStatus::Running:
        return "running";
    case JobStatus::Succeeded:
        return "succeeded";
    case JobStatus::Failed:
        return "failed";
    case JobStatus::Canceled:
        return "canceled";
    }
    return "unknown";
}

const char* flowStatusName(FlowStatus status)
{
    switch (status) {
    case FlowStatus::Queued:
        return "queued";
    case FlowStatus::Running:
        return "running";
    case FlowStatus::Succeeded:
        return "succeeded";
    case FlowStatus::Failed:
        return "failed";
    case FlowStatus::Canceled:
        return "canceled";
    }
    return "unknown";
}

std::optional<JobStatus> jobStatusFromName(const std::string& name)
{
    if (name == "blocked")
        return JobStatus::Blocked;
    if (name == "queued")
        return JobStatus::Queued;
    if (name == "running")
        return JobStatus::Running;
    if (name == "succeeded")
        return JobStatus::Succeeded;
    if (name == "failed")
        return JobStatus::Failed;
    if (name == "canceled")
        return JobStatus::Canceled;
    return std::nullopt;
}

std::optional<FlowStatus> flowStatusFromName(const std::string& name)
{
    if (name == "queued")
        return FlowStatus::Queued;
    if (name == "running")
        return FlowStatus::Running;
    if (name == "succeeded")
        return FlowStatus::Succeeded;
    if (name == "failed")
        return FlowStatus::Failed;
    if (name == "canceled")
        return FlowStatus::Canceled;
    return std::nullopt;
}

bool isTerminal(JobStatus status)
{
    return status == JobStatus::Succeeded || status == JobStatus::Failed
        || status == JobStatus::Canceled;
}

bool isTerminal(FlowStatus status)
{
    return status == FlowStatus::Succeeded || status == FlowStatus::Failed
        || status == FlowStatus::Canceled;
}

} // namespace takt::agent