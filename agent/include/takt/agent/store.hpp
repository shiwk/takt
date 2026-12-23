#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "takt/agent/event.hpp"
#include "takt/agent/flow.hpp"
#include "takt/agent/job.hpp"
#include "takt/agent/usage.hpp"

namespace takt::agent {

struct RunnerInfo {
    std::string id;
    int slots = 1;
    std::string runtime;
    // Execution contract version implemented by the runner. Zero means the
    // runner predates versioned task envelopes.
    int protocolVersion = 0;
    std::vector<std::string> capabilities;
    Timestamp lastHeartbeatMs = 0;
};

// The persistence seam. Every method is atomic with respect to other callers
// of the same store, but the scheduler still serializes multi-record
// transitions (claim + dependants + flow status) under its own mutex.
//
// A SQL implementation can replace InMemoryStore without changing the
// scheduler or the HTTP layer. The conditional operations (tryMarkRunning,
// tryCompleteJob, tryHeartbeatJob, tryReclaimExpired) map directly to
// UPDATE ... WHERE status = ... and are what makes lease ownership safe across
// controllers.
class StateStore {
public:
    virtual ~StateStore() = default;

    virtual void createFlow(const Flow& flow) = 0;
    // Atomic flow creation: flow, idempotency key, initial jobs and events.
    // requestDigest is the canonical submission request used to reject a
    // reused idempotency key with different content.
    virtual void createFlowBundle(const Flow& flow,
                                  const std::vector<Job>& jobs,
                                  const std::vector<Event>& events,
                                  const std::string& idempotencyKey,
                                  const std::string& requestDigest) = 0;
    virtual std::optional<Flow> getFlow(const std::string& flowId) const = 0;
    virtual std::vector<Flow> listFlows() const = 0;
    virtual void updateFlow(const Flow& flow) = 0;
    virtual bool findFlowRequest(const std::string& key,
                                 Flow& flow,
                                 std::string& requestDigest) const = 0;
    virtual std::optional<Flow> findFlowByIdempotencyKey(const std::string& key) const = 0;
    virtual void saveFlowIdempotencyKey(const std::string& key, const std::string& flowId) = 0;

    virtual void createJob(const Job& job) = 0;
    virtual std::optional<Job> getJob(const std::string& jobId) const = 0;
    virtual void updateJob(const Job& job) = 0;
    virtual std::vector<Job> listJobs() const = 0;
    virtual std::vector<Job> listJobs(const std::string& flowId) const = 0;
    // Focused queries used by the routine tick so it does not walk completed
    // history on every iteration.
    virtual std::vector<Job> listRunningJobs() const = 0;
    virtual std::vector<Job> listFailedJobs() const = 0;
    virtual std::vector<Job> listQueuedJobs(Timestamp nowMs) const = 0;
    virtual std::vector<Flow> listNonTerminalFlows() const = 0;

    // Queued -> Running. Returns false if another scheduler won the race, the
    // job is not due yet, or its retry budget is exhausted.
    virtual bool tryMarkRunning(const std::string& jobId,
                                const std::string& runnerId,
                                const std::string& leaseId,
                                Timestamp nowMs,
                                Timestamp leaseMs) = 0;

    // Running -> Succeeded/Failed, only for the current lease owner and only
    // before the lease expires.
    // outputs maps each declared output name to the adopted URI. It is
    // recorded in the same transaction as the completion receipt.
    virtual bool tryCompleteJob(const std::string& jobId,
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
                                bool markFlowPending) = 0;

    virtual bool tryHeartbeatJob(const std::string& jobId,
                                 const std::string& runnerId,
                                 const std::string& leaseId,
                                 Timestamp nowMs,
                                 Timestamp leaseMs) = 0;

    // Running -> Queued after the lease deadline. The attempt counter stays
    // incremented; the scheduler decides whether to retry or fail.
    virtual bool tryReclaimExpired(const std::string& jobId, Timestamp nowMs) = 0;

    // Attempt receipts survive later attempts of the same job.
    virtual bool findAttemptReceipt(const std::string& jobId,
                                    const std::string& leaseId,
                                    Job& out) const = 0;
    virtual void markFlowPending(const std::string& flowId) = 0;
    virtual std::vector<std::string> listPendingFlows() const = 0;
    virtual void clearFlowPending(const std::string& flowId) = 0;

    // Lease dispatch and usage records are independent from completion
    // receipts. Dispatch rows are created atomically with the lease.
    virtual std::optional<AttemptDispatch> findAttemptDispatch(
        const std::string& jobId, const std::string& leaseId) const = 0;
    virtual std::vector<AttemptDispatch> listAttemptDispatches(
        const std::string& flowId) const = 0;
    virtual void markAttemptState(const std::string& jobId,
                                  const std::string& leaseId,
                                  const std::string& state,
                                  Timestamp nowMs) = 0;
    virtual UsageRecordOutcome recordAttemptUsage(
        const std::string& jobId,
        const std::string& leaseId,
        const std::string& runnerId,
        const UsageData& usage,
        Timestamp nowMs,
        UsageConflict* conflict = nullptr,
        std::string* error = nullptr) = 0;
    virtual UsageReadStatus readAttemptUsage(const std::string& jobId,
                                             const std::string& leaseId,
                                             UsageData& out,
                                             std::string* error = nullptr) const = 0;
    virtual std::vector<UsageConflict> listUsageConflicts(
        const std::string& flowId) const = 0;

    virtual void appendEvent(const Event& event) = 0;
    virtual std::vector<Event> listEvents(const std::string& flowId,
                                          std::uint64_t afterSeq) const = 0;

    virtual void upsertRunner(const RunnerInfo& runner) = 0;
    virtual std::vector<RunnerInfo> listRunners() const = 0;
};

class InMemoryStore final : public StateStore {
public:
    void createFlow(const Flow& flow) override;
    void createFlowBundle(const Flow& flow,
                          const std::vector<Job>& jobs,
                          const std::vector<Event>& events,
                          const std::string& idempotencyKey,
                          const std::string& requestDigest) override;
    std::optional<Flow> getFlow(const std::string& flowId) const override;
    std::vector<Flow> listFlows() const override;
    void updateFlow(const Flow& flow) override;
    bool findFlowRequest(const std::string& key,
                         Flow& flow,
                         std::string& requestDigest) const override;
    std::optional<Flow> findFlowByIdempotencyKey(const std::string& key) const override;
    void saveFlowIdempotencyKey(const std::string& key, const std::string& flowId) override;

    void createJob(const Job& job) override;
    std::optional<Job> getJob(const std::string& jobId) const override;
    void updateJob(const Job& job) override;
    std::vector<Job> listJobs() const override;
    std::vector<Job> listJobs(const std::string& flowId) const override;
    std::vector<Job> listRunningJobs() const override;
    std::vector<Job> listFailedJobs() const override;
    std::vector<Job> listQueuedJobs(Timestamp nowMs) const override;
    std::vector<Flow> listNonTerminalFlows() const override;

    bool tryMarkRunning(const std::string& jobId,
                        const std::string& runnerId,
                        const std::string& leaseId,
                        Timestamp nowMs,
                        Timestamp leaseMs) override;
    bool tryCompleteJob(const std::string& jobId,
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
                        bool markFlowPending) override;
    bool tryHeartbeatJob(const std::string& jobId,
                         const std::string& runnerId,
                         const std::string& leaseId,
                         Timestamp nowMs,
                         Timestamp leaseMs) override;
    bool tryReclaimExpired(const std::string& jobId, Timestamp nowMs) override;

    bool findAttemptReceipt(const std::string& jobId,
                            const std::string& leaseId,
                            Job& out) const override;
    void markFlowPending(const std::string& flowId) override;
    std::vector<std::string> listPendingFlows() const override;
    void clearFlowPending(const std::string& flowId) override;
    void appendEvent(const Event& event) override;
    std::vector<Event> listEvents(const std::string& flowId,
                                  std::uint64_t afterSeq) const override;

    void upsertRunner(const RunnerInfo& runner) override;
    std::vector<RunnerInfo> listRunners() const override;

    std::optional<AttemptDispatch> findAttemptDispatch(
        const std::string& jobId, const std::string& leaseId) const override;
    std::vector<AttemptDispatch> listAttemptDispatches(
        const std::string& flowId) const override;
    void markAttemptState(const std::string& jobId,
                          const std::string& leaseId,
                          const std::string& state,
                          Timestamp nowMs) override;
    UsageRecordOutcome recordAttemptUsage(
        const std::string& jobId,
        const std::string& leaseId,
        const std::string& runnerId,
        const UsageData& usage,
        Timestamp nowMs,
        UsageConflict* conflict = nullptr,
        std::string* error = nullptr) override;
    UsageReadStatus readAttemptUsage(const std::string& jobId,
                                     const std::string& leaseId,
                                     UsageData& out,
                                     std::string* error = nullptr) const override;
    std::vector<UsageConflict> listUsageConflicts(
        const std::string& flowId) const override;

private:
    mutable std::mutex mutex_;
    std::map<std::string, Flow> flows_;
    std::map<std::string, std::string> flowIdempotency_;
    std::map<std::string, std::string> flowRequestDigests_;
    std::map<std::string, Job> jobs_;
    std::vector<Event> events_;
    std::uint64_t nextEventSeq_ = 0;
    std::map<std::string, RunnerInfo> runners_;
    std::map<std::string, Job> attemptReceipts_;
    std::map<std::string, AttemptDispatch> attempts_;
    std::map<std::string, UsageData> attemptUsage_;
    std::map<std::string, std::string> usageEvents_;
    std::vector<UsageConflict> usageConflicts_;
    std::set<std::string> pendingFlows_;
};

} // namespace takt::agent