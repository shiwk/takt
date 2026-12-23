#pragma once

#include "takt/agent/store.hpp"

#include <mutex>
#include <string>

struct sqlite3;

namespace takt::agent {

// Durable StateStore adapter for a single controller.  The scheduler still
// owns serialization; SQLite supplies crash durability and atomic conditional
// updates.  It is not a multi-controller leader-election mechanism.
class SqliteStateStore final : public StateStore {
public:
    explicit SqliteStateStore(const std::string& path);
    ~SqliteStateStore() override;

    SqliteStateStore(const SqliteStateStore&) = delete;
    SqliteStateStore& operator=(const SqliteStateStore&) = delete;

    bool ok() const { return db_ != nullptr; }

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
    bool exec(const std::string& sql);
    void ensureSchema();

    sqlite3* db_ = nullptr;
    mutable std::mutex mutex_;
};

} // namespace takt::agent