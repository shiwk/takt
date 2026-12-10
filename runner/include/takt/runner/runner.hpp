#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "takt/agent/job.hpp"
#include "takt/http/http.hpp"

namespace takt::runner {

struct RuntimeResult {
    bool success = false;
    std::string resultUri;
    std::string error;
};

// The runtime is the adapter seam for an external agent harness (Claude Code,
// Codex, dsh). The runner owns leasing and completion; the runtime only turns
// one Job into one result and must observe the abort callback.
class Runtime {
public:
    using AbortFn = std::function<bool()>;

    virtual ~Runtime() = default;
    virtual RuntimeResult run(const agent::Job& job, const AbortFn& aborted) = 0;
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

    RuntimeResult run(const agent::Job& job, const AbortFn& aborted) override;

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
        // Advertised to the controller so it can observe which harness this
        // runner can execute. The scheduler does not route on it yet.
        std::string runtime = "process";
        // Artifact prompt materialization. When promptContainerDir is set,
        // promptHostDir is mounted there read-only and workers receive the
        // container path.
        std::string promptHostDir;
        std::string promptContainerDir;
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

private:
    class Impl;

    std::shared_ptr<Impl> impl_;
    std::string id_;
};

} // namespace takt::runner