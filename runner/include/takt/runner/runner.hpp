#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "takt/agent/job.hpp"
#include "takt/agent/task_envelope.hpp"
#include "takt/agent/usage.hpp"
#include "takt/http/http.hpp"

namespace takt::runner {

struct RuntimeResult {
    RuntimeResult() = default;
    RuntimeResult(bool ok, std::string uri, std::string message)
        : success(ok), resultUri(std::move(uri)), error(std::move(message))
    {
    }
    // Adapters that uploaded the result bytes also report their SHA-256 and
    // size; the controller verifies them before accepting completion.
    RuntimeResult(bool ok,
                  std::string uri,
                  std::string digest,
                  std::int64_t bytes,
                  std::string message)
        : success(ok)
        , resultUri(std::move(uri))
        , sha256(std::move(digest))
        , size(bytes)
        , error(std::move(message))
    {
    }

    struct Output {
        std::string uri;
        std::string sha256;
        std::int64_t size = -1;
    };

    bool success = false;
    std::string resultUri;
    std::string sha256;
    std::int64_t size = -1;
    // Named outputs, when the adapter produced one artifact per output.
    std::map<std::string, Output> outputs;
    std::string error;
    // Trusted metering, independent from the business result and completion.
    agent::UsageData usage;
    // True when the runtime could not confirm release of external resources.
    bool cleanupPending = false;
};

// The runtime is the adapter seam for an external agent harness (Claude Code,
// Codex, dsh). The runner owns leasing and completion; the runtime only turns
// one Job into one result and must observe the abort callback.
class Runtime {
public:
    using AbortFn = std::function<bool()>;

    virtual ~Runtime() = default;
    // The runtime receives the versioned execution envelope, not the
    // controller's scheduling record.
    virtual RuntimeResult run(const agent::TaskEnvelope& task,
                              const AbortFn& aborted) = 0;
};

// Shared in-process counter used by tests to assert that the controller's
// concurrency cap is real. It is not part of the production API.
class ConcurrencyProbe {
public:
    void enter();
    void leave();
    int active() const;
    int maxActive() const;

private:
    std::atomic<int> active_{0};
    std::atomic<int> maxActive_{0};
};

// In-process runtime that interprets the input URI as a directive:
//   fake://ok                  short successful job
//   fake://fail                short failed job
//   fake://sleep/<ms>          successful after <ms>
//   fake://sleep-fail/<ms>     failed after <ms>
class FakeRuntime final : public Runtime {
public:
    explicit FakeRuntime(std::shared_ptr<ConcurrencyProbe> probe = nullptr);

    RuntimeResult run(const agent::TaskEnvelope& task, const AbortFn& aborted) override;

private:
    std::shared_ptr<ConcurrencyProbe> probe_;
};

class Runner {
public:
    struct Config {
        std::string id;
        // Empty uses the loopback address.
        std::string host;
        std::uint16_t port = 0;
        // Maximum jobs this runner executes at the same time. The runner only
        // leases enough jobs to fill its free slots, so the controller's
        // running count matches real executing work.
        int slots = 1;
        int leaseSeconds = 10;
        int pollMs = 50;
        // Advertised to the controller; the scheduler only claims jobs with
        // the same runtime. Empty accepts any runtime.
        std::string runtime = "process";
        // Execution contract version and capabilities implemented by this
        // runner. A job declaring "requires" is only leased to a runner that
        // advertises every listed capability.
        int protocolVersion = agent::kTaskProtocolVersion;
        std::vector<std::string> capabilities = {"task-envelope.v1", "named-outputs.v1"};
        // Artifact prompt materialization. When promptContainerDir is set,
        // promptHostDir is mounted there read-only and workers receive the
        // container path.
        std::string promptHostDir;
        std::string promptContainerDir;
        // Managed cleanup backend for resources created per attempt.
        // Empty disables persistent cleanup markers.
        std::string cleanupBackend = "";
        // When false, trusted runtime usage is not reported to the controller.
        // Attempt dispatch records still exist, so the denominator remains
        // explainable with missing usage.
        bool reportUsage = true;
    };

    Runner(Config config, std::shared_ptr<Runtime> runtime);
    ~Runner();

    Runner(const Runner&) = delete;
    Runner& operator=(const Runner&) = delete;

    // Starts the I/O thread and begins registration. Startup waits up to five
    // seconds for the first successful registration, then returns; if the
    // controller is unavailable, registration and polling keep retrying in the
    // background until stop().
    void start();
    void stop();
    bool running() const;
    int activeJobs() const;

    const std::string& id() const { return id_; }
    // Last recorded completion outcome for a job (accepted, retry_scheduled,
    // failed, conflict, not_found, unknown). Empty while in flight.
    std::string completionOutcome(const std::string& jobId) const;

private:
    class Impl;

    std::shared_ptr<Impl> impl_;
    std::string id_;
};

} // namespace takt::runner