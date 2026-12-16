#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "takt/agent/agent_spec.hpp"
#include "takt/agent/event.hpp"
#include "takt/agent/flow.hpp"
#include "takt/agent/job.hpp"
#include "takt/agent/store.hpp"
#include "takt/agent/types.hpp"

namespace takt::agent {

struct SchedulerConfig {
    // Zero means unlimited. The default is intentionally small: a controller
    // should require an explicit decision before it runs many agents at once.
    int maxConcurrency = 4;
    Timestamp leaseMs = 60'000;
    int maxAttempts = 3;
    Timestamp retryBackoffMs = 1'000;
    Timestamp maxBackoffMs = 60'000;
    // Optional caps keyed by runtime name ("claude-code", "codex", "dsh") and
    // by model name. Zero means unlimited.
    std::map<std::string, int> runtimeCaps;
    std::map<std::string, int> modelCaps;
};

// A queued job this runner cannot take yet, with the reason. Exposed so the
// controller can report why work is waiting instead of silently skipping it.
struct WaitingJob {
    std::string jobId;
    std::string flowId;
    std::string nodeId;
    std::string reason;
};

struct CompletionOutput {
    std::string uri;
    std::string sha256;
    std::int64_t size = -1;
};

struct CompleteResult {
    bool accepted = false;
    std::string reason;
};

// The scheduler is the only component that mutates job lifecycle state. It is
// deliberately synchronous and in-process: the HTTP layer calls it from the
// server thread and the controller ticker calls tick().
class Scheduler {
public:
    using ArtifactDigestResolver =
        std::function<bool(const std::string& uri, std::string& sha256,
                           std::int64_t& size)>;

    Scheduler(std::shared_ptr<StateStore> store,
              std::shared_ptr<AgentRegistry> registry,
              SchedulerConfig config,
              std::shared_ptr<Clock> clock);

    // Registers the supplied agents, validates the DAG, creates one Job per
    // node and queues the roots. A non-empty idempotency key makes the call
    // safe to repeat; the original flow is returned unchanged.
    // Resolves and verifies static artifact inputs at admission time. The
    // controller installs this; tests may leave it unset.
    void setArtifactDigestResolver(ArtifactDigestResolver resolver);

    Flow submitFlow(const FlowSpec& spec,
                    const std::vector<AgentSpec>& agents,
                    const std::string& idempotencyKey = {});

    // Atomically leases up to `slots` runnable jobs to `runnerId`.
    std::vector<Job> claim(const std::string& runnerId, int slots);
    std::vector<WaitingJob> waitingJobs(const std::string& runnerId) const;

    // Records a terminal result. A runner that lost its lease, or that is not
    // the current owner, is rejected with accepted=false.
    CompleteResult complete(const std::string& jobId,
                            const std::string& runnerId,
                            const std::string& leaseId,
                            bool success,
                            const std::string& resultUri,
                            const std::string& error);
    CompleteResult complete(const std::string& jobId,
                            const std::string& runnerId,
                            const std::string& leaseId,
                            bool success,
                            const std::string& resultUri,
                            const std::string& resultSha256,
                            const std::string& error);
    // Named artifacts are authoritative when supplied; every declared output
    // must be present and no undeclared name is accepted.
    CompleteResult complete(const std::string& jobId,
                            const std::string& runnerId,
                            const std::string& leaseId,
                            bool success,
                            const std::string& resultUri,
                            const std::string& resultSha256,
                            const std::map<std::string, CompletionOutput>& outputs,
                            const std::string& error);

    bool heartbeatJob(const std::string& jobId, const std::string& runnerId,
                      const std::string& leaseId,
                      Timestamp* leaseExpiresAtMs = nullptr);

    // Reclaims expired leases and refreshes flow status. Safe to call at any
    // time; the controller calls it on a timer, and claim() calls it first.
    void tick();

    // Cancels every non-terminal job in the flow. Returns false if the flow
    // does not exist or is already terminal.
    bool cancelFlow(const std::string& flowId);

    std::optional<Flow> getFlow(const std::string& flowId) const;
    std::vector<Job> listJobs(const std::string& flowId) const;
    std::vector<Event> listEvents(const std::string& flowId,
                                  std::uint64_t afterSeq = 0) const;

    const SchedulerConfig& config() const { return config_; }
    std::shared_ptr<StateStore> store() const { return store_; }
    std::shared_ptr<AgentRegistry> registry() const { return registry_; }

private:
    Event makeEvent(const std::string& type,
                    const std::string& flowId,
                    const std::string& jobId,
                    const std::string& dataJson) const;
    void appendEvent(const std::string& type,
                     const std::string& flowId,
                     const std::string& jobId,
                     const std::string& dataJson);

    // Resolves static and predecessor references into the concrete input map
    // for one claim. Returns false while any dynamic input is unavailable.
    bool resolveInputsLocked(const Flow& flow,
                             const Job& job,
                             const std::vector<Job>& jobs,
                             std::map<std::string, std::string>& inputs,
                             std::map<std::string, std::string>& inputHashes) const;
    void promoteDependentsLocked(const std::string& flowId);
    void cancelDependentsLocked(const std::string& flowId);
    void updateFlowStatusLocked(const std::string& flowId);
    void reconcileLocked();
    void reclaimExpiredLocked();
    Timestamp backoffMs(int attempts) const;

    std::shared_ptr<StateStore> store_;
    std::shared_ptr<AgentRegistry> registry_;
    SchedulerConfig config_;
    std::shared_ptr<Clock> clock_;
    ArtifactDigestResolver artifactResolver_;

    mutable std::mutex mutex_;
};

} // namespace takt::agent