#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "takt/agent/agent_spec.hpp"
#include "takt/agent/scheduler.hpp"
#include "takt/agent/store.hpp"
#include "takt/http/http.hpp"

namespace takt::controller {

class Controller {
public:
    struct Config {
        // Empty binds the loopback address. Set "--host" to expose the
        // controller on a specific interface.
        std::string host;
        std::uint16_t port = 0;
        int maxConcurrency = 4;
        int leaseSeconds = 60;
        // Zero disables the background ticker. Tests that use a ManualClock
        // call Scheduler::tick() directly after advancing it.
        int tickMs = 100;
        int maxAttempts = 3;
        int retryBackoffMs = 1000;
        int maxBackoffMs = 60000;
        std::map<std::string, int> runtimeCaps;
        std::map<std::string, int> modelCaps;
        // Empty disables the artifact API.
        std::string artifactDir;
        // Uploads larger than this are rejected by the HTTP parser. Reports
        // and prompts are small; keep the default bounded.
        std::size_t maxBodyBytes = 8 * 1024 * 1024;
        // Unreferenced artifacts older than this are deleted by the
        // background ticker. Zero disables pruning.
        int artifactRetentionSeconds = 0;
    };

    explicit Controller(Config config,
                        std::shared_ptr<agent::Clock> clock =
                            std::make_shared<agent::SystemClock>(),
                        std::shared_ptr<agent::StateStore> store = nullptr);
    ~Controller();

    Controller(const Controller&) = delete;
    Controller& operator=(const Controller&) = delete;

    void start();
    void stop();

    std::uint16_t port() const;
    const std::string& host() const;

    agent::Scheduler& scheduler() { return *scheduler_; }
    agent::StateStore& store() { return *store_; }
    agent::AgentRegistry& registry() { return *registry_; }

    // Deletes artifacts that no job reference (result, named output, input or
    // prompt) points at and that are at least `retention` old. Returns the
    // number of removed files.
    std::size_t pruneArtifacts(std::chrono::seconds retention);

    // Checks every adopted result/output artifact. Returns one line per
    // missing or corrupt object so an operator can restore it from backup.
    std::vector<std::string> verifyAdoptedArtifacts() const;
    std::string artifactStatus(const agent::Job& job) const;
    std::string artifactAvailabilityError(const std::string& key) const;

private:
    http::Response handle(const http::Request& request);

    Config config_;
    std::shared_ptr<agent::Clock> clock_;
    std::shared_ptr<agent::StateStore> store_;
    std::shared_ptr<agent::AgentRegistry> registry_;
    std::shared_ptr<agent::Scheduler> scheduler_;
    std::unique_ptr<http::HttpServer> server_;
    std::thread ticker_;
    std::atomic<bool> running_{false};
};

} // namespace takt::controller