#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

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
        std::string host = "127.0.0.1";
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
    };

    Runner(Config config, std::shared_ptr<Runtime> runtime);
    ~Runner();

    Runner(const Runner&) = delete;
    Runner& operator=(const Runner&) = delete;

    // Registers with the controller and starts the polling thread. Throws if
    // registration cannot be completed.
    void start();
    void stop();
    bool running() const { return running_.load(); }
    int activeJobs() const;

    const std::string& id() const { return config_.id; }

private:
    void loop();
    void execute(const agent::Job& job);
    void dispatch(const agent::Job& job);
    void registerRunner();
    void sleepInterruptible(int ms) const;

    Config config_;
    std::shared_ptr<Runtime> runtime_;
    std::unique_ptr<http::HttpClient> http_;
    std::thread thread_;
    std::atomic<bool> running_{false};
    mutable std::mutex activeMutex_;
    std::condition_variable idleCv_;
    int active_ = 0;
};

} // namespace takt::runner