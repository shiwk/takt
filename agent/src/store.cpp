#include "takt/agent/store.hpp"

#include <algorithm>
#include <stdexcept>

namespace takt::agent {

void InMemoryStore::createFlow(const Flow& flow)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (flows_.find(flow.id) != flows_.end())
        throw std::runtime_error("flow already exists: " + flow.id);
    flows_.emplace(flow.id, flow);
}

void InMemoryStore::createFlowBundle(const Flow& flow,
                                      const std::vector<Job>& jobs,
                                      const std::vector<Event>& events,
                                      const std::string& idempotencyKey,
                                      const std::string& requestDigest)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (flows_.find(flow.id) != flows_.end())
        throw std::runtime_error("flow already exists: " + flow.id);
    if (!idempotencyKey.empty()
        && flowIdempotency_.find(idempotencyKey) != flowIdempotency_.end())
        throw std::runtime_error("idempotency key already exists: " + idempotencyKey);
    for (const Job& job : jobs) {
        if (jobs_.find(job.id) != jobs_.end())
            throw std::runtime_error("job already exists: " + job.id);
    }

    flows_.emplace(flow.id, flow);
    if (!idempotencyKey.empty()) {
        flowIdempotency_[idempotencyKey] = flow.id;
        flowRequestDigests_[idempotencyKey] = requestDigest;
    }
    for (const Job& job : jobs)
        jobs_.emplace(job.id, job);
    for (const Event& event : events) {
        Event stored = event;
        stored.seq = ++nextEventSeq_;
        events_.push_back(std::move(stored));
    }
}

std::vector<Flow> InMemoryStore::listFlows() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Flow> result;
    result.reserve(flows_.size());
    for (const auto& entry : flows_)
        result.push_back(entry.second);
    return result;
}

std::optional<Flow> InMemoryStore::getFlow(const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = flows_.find(flowId);
    if (it == flows_.end())
        return std::nullopt;
    return it->second;
}

void InMemoryStore::updateFlow(const Flow& flow)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = flows_.find(flow.id);
    if (it == flows_.end())
        throw std::runtime_error("flow not found: " + flow.id);
    it->second = flow;
}

bool InMemoryStore::findFlowRequest(const std::string& key,
                                    Flow& flow,
                                    std::string& requestDigest) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto mapped = flowIdempotency_.find(key);
    if (mapped == flowIdempotency_.end())
        return false;
    const auto stored = flows_.find(mapped->second);
    if (stored == flows_.end())
        return false;
    flow = stored->second;
    const auto digest = flowRequestDigests_.find(key);
    requestDigest = digest == flowRequestDigests_.end() ? "" : digest->second;
    return true;
}

std::optional<Flow> InMemoryStore::findFlowByIdempotencyKey(const std::string& key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = flowIdempotency_.find(key);
    if (it == flowIdempotency_.end())
        return std::nullopt;
    const auto flow = flows_.find(it->second);
    if (flow == flows_.end())
        return std::nullopt;
    return flow->second;
}

void InMemoryStore::saveFlowIdempotencyKey(const std::string& key, const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    flowIdempotency_[key] = flowId;
}

void InMemoryStore::createJob(const Job& job)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (jobs_.find(job.id) != jobs_.end())
        throw std::runtime_error("job already exists: " + job.id);
    jobs_.emplace(job.id, job);
}

std::optional<Job> InMemoryStore::getJob(const std::string& jobId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = jobs_.find(jobId);
    if (it == jobs_.end())
        return std::nullopt;
    return it->second;
}

void InMemoryStore::updateJob(const Job& job)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = jobs_.find(job.id);
    if (it == jobs_.end())
        throw std::runtime_error("job not found: " + job.id);
    it->second = job;
}

std::vector<Job> InMemoryStore::listJobs() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Job> result;
    result.reserve(jobs_.size());
    for (const auto& entry : jobs_)
        result.push_back(entry.second);
    std::sort(result.begin(), result.end(), [](const Job& left, const Job& right) {
        if (left.createdAtMs != right.createdAtMs)
            return left.createdAtMs < right.createdAtMs;
        return left.id < right.id;
    });
    return result;
}

std::vector<Job> InMemoryStore::listJobs(const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Job> result;
    for (const auto& entry : jobs_) {
        if (entry.second.flowId == flowId)
            result.push_back(entry.second);
    }
    std::sort(result.begin(), result.end(), [](const Job& left, const Job& right) {
        if (left.createdAtMs != right.createdAtMs)
            return left.createdAtMs < right.createdAtMs;
        return left.id < right.id;
    });
    return result;
}

std::vector<Job> InMemoryStore::listRunningJobs() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Job> jobs;
    for (const auto& entry : jobs_) {
        if (entry.second.status == JobStatus::Running)
            jobs.push_back(entry.second);
    }
    return jobs;
}

std::vector<Job> InMemoryStore::listFailedJobs() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Job> jobs;
    for (const auto& entry : jobs_) {
        if (entry.second.status == JobStatus::Failed)
            jobs.push_back(entry.second);
    }
    return jobs;
}

std::vector<Job> InMemoryStore::listQueuedJobs(Timestamp nowMs) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Job> jobs;
    for (const auto& entry : jobs_) {
        if (entry.second.status == JobStatus::Queued
            && entry.second.availableAtMs <= nowMs)
            jobs.push_back(entry.second);
    }
    return jobs;
}

std::vector<Flow> InMemoryStore::listNonTerminalFlows() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Flow> flows;
    for (const auto& entry : flows_) {
        if (!isTerminal(entry.second.status))
            flows.push_back(entry.second);
    }
    return flows;
}

bool InMemoryStore::tryMarkRunning(const std::string& jobId,
                                   const std::string& runnerId,
                                   const std::string& leaseId,
                                   Timestamp nowMs,
                                   Timestamp leaseMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = jobs_.find(jobId);
    if (it == jobs_.end())
        return false;

    Job& job = it->second;
    if (job.status != JobStatus::Queued)
        return false;
    if (nowMs < job.availableAtMs)
        return false;
    if (job.attempts >= job.maxAttempts)
        return false;

    job.status = JobStatus::Running;
    ++job.attempts;
    if (job.startedAtMs == 0)
        job.startedAtMs = nowMs;
    job.leaseOwner = runnerId;
    job.leaseId = leaseId;
    job.leaseExpiresAtMs = nowMs + leaseMs;
    job.updatedAtMs = nowMs;
    const std::string key = jobId + "\x1f" + leaseId;
    AttemptDispatch dispatch;
    dispatch.jobId = job.id;
    dispatch.flowId = job.flowId;
    dispatch.nodeId = job.nodeId;
    dispatch.leaseId = leaseId;
    dispatch.runnerId = runnerId;
    dispatch.runtime = job.runtime;
    dispatch.model = job.model;
    dispatch.startedAtMs = nowMs;
    dispatch.updatedAtMs = nowMs;
    dispatch.state = "leased";
    attempts_[key] = std::move(dispatch);
    return true;
}

bool InMemoryStore::tryCompleteJob(const std::string& jobId,
                                   const std::string& runnerId,
                                   const std::string& leaseId,
                                   bool success,
                                   const std::string& resultUri,
                                   const std::string& resultSha256,
                                   std::int64_t resultSize,
                                   const std::map<std::string, std::string>& outputs,
                                   const std::map<std::string, std::string>& outputHashes,
                                   const std::map<std::string, std::int64_t>& outputSizes,
                                   const std::string& completionDigest,
                                   Timestamp retryAvailableAtMs,
                                   const std::string& error,
                                   Timestamp nowMs,
                                   const Event& completionEvent,
                                   bool markFlowPending)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = jobs_.find(jobId);
    if (it == jobs_.end())
        return false;

    Job& job = it->second;
    if (job.status != JobStatus::Running)
        return false;
    if (job.leaseOwner != runnerId)
        return false;
    if (!job.leaseId.empty() && job.leaseId != leaseId)
        return false;
    // At the deadline the lease is already expired; a completion that arrives
    // after it must lose to the reclaim path.
    if (nowMs >= job.leaseExpiresAtMs)
        return false;

    if (success) {
        job.status = JobStatus::Succeeded;
    } else if (retryAvailableAtMs > 0) {
        job.status = JobStatus::Queued;
    } else {
        job.status = JobStatus::Failed;
    }
    job.resultUri = success ? resultUri : std::string{};
    job.resultSha256 = success ? resultSha256 : std::string{};
    job.resultSize = success ? resultSize : -1;
    job.outputs = success ? outputs : std::map<std::string, std::string>{};
    job.outputHashes = success ? outputHashes : std::map<std::string, std::string>{};
    job.outputSizes = success ? outputSizes : std::map<std::string, std::int64_t>{};
    job.completionDigest = (!success && retryAvailableAtMs > 0)
        ? std::string{} : completionDigest;
    job.error = success ? std::string{} : error;
    job.finishedAtMs = success || retryAvailableAtMs == 0 ? nowMs : 0;
    job.availableAtMs = (!success && retryAvailableAtMs > 0)
        ? retryAvailableAtMs : job.availableAtMs;
    job.updatedAtMs = nowMs;
    job.leaseOwner.clear();
    job.completedLeaseId = leaseId;
    job.leaseId.clear();
    job.leaseExpiresAtMs = 0;
    Job receiptJob = job;
    receiptJob.completionDigest = completionDigest;
    attemptReceipts_.emplace(jobId + "\x1f" + leaseId, receiptJob);
    {
        const auto attempt = attempts_.find(jobId + "\x1f" + leaseId);
        if (attempt != attempts_.end()) {
            attempt->second.state = "completed";
            attempt->second.updatedAtMs = nowMs;
        }
    }
    if (!completionEvent.id.empty()) {
        Event storedEvent = completionEvent;
        storedEvent.seq = ++nextEventSeq_;
        events_.push_back(std::move(storedEvent));
    }
    if (markFlowPending)
        pendingFlows_.insert(job.flowId);
    return true;
}

bool InMemoryStore::tryHeartbeatJob(const std::string& jobId,
                                    const std::string& runnerId,
                                    const std::string& leaseId,
                                    Timestamp nowMs,
                                    Timestamp leaseMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = jobs_.find(jobId);
    if (it == jobs_.end())
        return false;

    Job& job = it->second;
    if (job.status != JobStatus::Running)
        return false;
    if (job.leaseOwner != runnerId)
        return false;
    if (!job.leaseId.empty() && job.leaseId != leaseId)
        return false;
    if (nowMs >= job.leaseExpiresAtMs)
        return false;

    job.leaseExpiresAtMs = nowMs + leaseMs;
    ++job.leaseRenewSeq;
    job.updatedAtMs = nowMs;
    return true;
}

bool InMemoryStore::tryReclaimExpired(const std::string& jobId, Timestamp nowMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = jobs_.find(jobId);
    if (it == jobs_.end())
        return false;

    Job& job = it->second;
    if (job.status != JobStatus::Running)
        return false;
    if (nowMs < job.leaseExpiresAtMs)
        return false;

    const std::string expiredLease = job.leaseId;
    job.status = JobStatus::Queued;
    job.leaseOwner.clear();
    job.leaseId.clear();
    job.completedLeaseId.clear();
    job.leaseExpiresAtMs = 0;
    job.availableAtMs = nowMs;
    job.updatedAtMs = nowMs;
    if (!expiredLease.empty()) {
        const auto attempt = attempts_.find(jobId + "\x1f" + expiredLease);
        if (attempt != attempts_.end()) {
            attempt->second.state = "expired";
            attempt->second.updatedAtMs = nowMs;
        }
    }
    return true;
}

bool InMemoryStore::findAttemptReceipt(const std::string& jobId,
                                       const std::string& leaseId,
                                       Job& out) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = attemptReceipts_.find(jobId + "\x1f" + leaseId);
    if (it == attemptReceipts_.end())
        return false;
    out = it->second;
    return true;
}

void InMemoryStore::markFlowPending(const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    pendingFlows_.insert(flowId);
}

std::vector<std::string> InMemoryStore::listPendingFlows() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return std::vector<std::string>(pendingFlows_.begin(), pendingFlows_.end());
}

void InMemoryStore::clearFlowPending(const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    pendingFlows_.erase(flowId);
}

void InMemoryStore::appendEvent(const Event& event)
{
    std::lock_guard<std::mutex> lock(mutex_);
    Event stored = event;
    stored.seq = ++nextEventSeq_;
    events_.push_back(std::move(stored));
}

std::vector<Event> InMemoryStore::listEvents(const std::string& flowId,
                                             std::uint64_t afterSeq) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<Event> result;
    for (const Event& event : events_) {
        if (event.flowId == flowId && event.seq > afterSeq)
            result.push_back(event);
    }
    return result;
}

void InMemoryStore::upsertRunner(const RunnerInfo& runner)
{
    std::lock_guard<std::mutex> lock(mutex_);
    runners_[runner.id] = runner;
}

std::vector<RunnerInfo> InMemoryStore::listRunners() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<RunnerInfo> result;
    result.reserve(runners_.size());
    for (const auto& entry : runners_)
        result.push_back(entry.second);
    return result;
}


std::optional<AttemptDispatch> InMemoryStore::findAttemptDispatch(
    const std::string& jobId, const std::string& leaseId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = attempts_.find(jobId + "\x1f" + leaseId);
    if (it == attempts_.end())
        return std::nullopt;
    return it->second;
}

std::vector<AttemptDispatch> InMemoryStore::listAttemptDispatches(
    const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<AttemptDispatch> result;
    for (const auto& entry : attempts_) {
        if (entry.second.flowId == flowId)
            result.push_back(entry.second);
    }
    std::sort(result.begin(), result.end(),
              [](const AttemptDispatch& left, const AttemptDispatch& right) {
                  if (left.startedAtMs != right.startedAtMs)
                      return left.startedAtMs < right.startedAtMs;
                  if (left.jobId != right.jobId)
                      return left.jobId < right.jobId;
                  return left.leaseId < right.leaseId;
              });
    return result;
}

void InMemoryStore::markAttemptState(const std::string& jobId,
                                     const std::string& leaseId,
                                     const std::string& state,
                                     Timestamp nowMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = attempts_.find(jobId + "\x1f" + leaseId);
    if (it == attempts_.end())
        return;
    it->second.state = state;
    it->second.updatedAtMs = nowMs;
}

UsageRecordOutcome InMemoryStore::recordAttemptUsage(
    const std::string& jobId,
    const std::string& leaseId,
    const std::string& runnerId,
    const UsageData& input,
    Timestamp nowMs,
    UsageConflict* conflict,
    std::string* error)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (error)
        error->clear();
    const std::string key = jobId + "\x1f" + leaseId;
    const auto attempt = attempts_.find(key);
    if (attempt == attempts_.end())
        return UsageRecordOutcome::NotFound;
    if (attempt->second.runnerId != runnerId)
        return UsageRecordOutcome::WrongExecutor;
    UsageData incoming = input;
    if (incoming.model.empty())
        incoming.model = attempt->second.model;
    incoming.receivedAtMs = nowMs;
    std::string validationError;
    if (!validateUsageData(incoming, validationError)) {
        if (error)
            *error = validationError;
        return UsageRecordOutcome::Invalid;
    }
    const auto existing = attemptUsage_.find(key);
    if (existing != attemptUsage_.end()) {
        std::string existingError;
        if (!validateUsageData(existing->second, existingError)) {
            if (error)
                *error = "existing usage record is unreadable; manual review required";
            return UsageRecordOutcome::UnreadableExisting;
        }
    }
    UsageConflict localConflict;
    const std::string eventKey = incoming.source + "\x1f" + incoming.eventId;
    if (existing == attemptUsage_.end()) {
        const auto owner = usageEvents_.find(eventKey);
        if (owner != usageEvents_.end() && owner->second != key) {
            localConflict = makeEventAttributionConflict(
                attempt->second, incoming, nowMs);
            if (conflict)
                *conflict = localConflict;
            bool duplicateConflict = false;
            for (const UsageConflict& stored : usageConflicts_) {
                if (stored.flowId == localConflict.flowId
                    && stored.jobId == localConflict.jobId
                    && stored.leaseId == localConflict.leaseId
                    && stored.reason == localConflict.reason
                    && stored.existingSource == localConflict.existingSource
                    && stored.existingEventId == localConflict.existingEventId
                    && stored.incomingSource == localConflict.incomingSource
                    && stored.incomingEventId == localConflict.incomingEventId
                    && stored.incomingFingerprint == localConflict.incomingFingerprint) {
                    duplicateConflict = true;
                    break;
                }
            }
            if (!duplicateConflict)
                usageConflicts_.push_back(localConflict);
            return UsageRecordOutcome::Conflict;
        }
    }
    const UsageRecordOutcome outcome = compareUsageReport(
        attempt->second, existing == attemptUsage_.end() ? UsageData{} : existing->second,
        existing != attemptUsage_.end(), incoming, nowMs, localConflict);
    if (conflict)
        *conflict = localConflict;
    if (outcome == UsageRecordOutcome::Recorded) {
        attemptUsage_[key] = incoming;
        usageEvents_[eventKey] = key;
        return outcome;
    }
    if (outcome == UsageRecordOutcome::Conflict) {
        bool duplicateConflict = false;
        for (const UsageConflict& stored : usageConflicts_) {
            if (stored.flowId == localConflict.flowId
                && stored.jobId == localConflict.jobId
                && stored.leaseId == localConflict.leaseId
                && stored.reason == localConflict.reason
                && stored.existingSource == localConflict.existingSource
                && stored.existingEventId == localConflict.existingEventId
                && stored.incomingSource == localConflict.incomingSource
                && stored.incomingEventId == localConflict.incomingEventId
                && stored.incomingFingerprint == localConflict.incomingFingerprint) {
                duplicateConflict = true;
                break;
            }
        }
        if (!duplicateConflict)
            usageConflicts_.push_back(localConflict);
    }
    return outcome;
}

UsageReadStatus InMemoryStore::readAttemptUsage(
    const std::string& jobId,
    const std::string& leaseId,
    UsageData& out,
    std::string* error) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (error)
        error->clear();
    const auto it = attemptUsage_.find(jobId + "\x1f" + leaseId);
    if (it == attemptUsage_.end())
        return UsageReadStatus::Missing;
    std::string validationError;
    if (!validateUsageData(it->second, validationError)) {
        if (error)
            *error = "existing usage record is unreadable; manual review required";
        return UsageReadStatus::Unreadable;
    }
    out = it->second;
    return UsageReadStatus::Recorded;
}

std::vector<UsageConflict> InMemoryStore::listUsageConflicts(
    const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<UsageConflict> result;
    for (const UsageConflict& conflict : usageConflicts_) {
        if (conflict.flowId == flowId)
            result.push_back(conflict);
    }
    return result;
}


} // namespace takt::agent
