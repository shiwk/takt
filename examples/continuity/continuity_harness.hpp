#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "takt/agent/sqlite_store.hpp"
#include "takt/controller/controller.hpp"
#include "takt/runner/runner.hpp"

namespace continuity {

class AppStore;

// Owns one local controller + deterministic Capsule runner for the local
// application experiment. The application database (root/app.sqlite) is
// separate from the controller database (root/controller.sqlite).
class ContinuityEnv {
public:
    explicit ContinuityEnv(std::string root);
    ~ContinuityEnv();

    ContinuityEnv(const ContinuityEnv&) = delete;
    ContinuityEnv& operator=(const ContinuityEnv&) = delete;

    void startController();
    void stopController();
    void startRunner(const std::string& runnerId);
    void stopRunner();

    const std::string& root() const { return root_; }
    const std::string& host() const { return host_; }
    std::uint16_t port() const { return port_; }
    const std::string& runnerId() const { return runnerId_; }

private:
    std::string root_;
    std::string host_ = "127.0.0.1";
    std::uint16_t port_ = 0;
    std::string runnerId_;
    takt::controller::Controller::Config controllerConfig_;
    std::unique_ptr<takt::controller::Controller> controller_;
    std::unique_ptr<takt::runner::Runner> runner_;
};

void seedBase(AppStore& app, int64_t baseNowMs);

// Runs one named scenario ("w17", "resume", "dependency", "matrix",
// "revocation") or "all". Returns machine-readable JSON evidence.
std::string runScenario(const std::string& scenario, ContinuityEnv& env,
                        AppStore& app, const std::string& selfPath);
std::string runAllScenarios(ContinuityEnv& env, AppStore& app,
                            const std::string& selfPath);

// Internal OS-process entry point used for the resume scenario.
std::string runRecoverPhase(const std::string& root, const std::string& host,
                            std::uint16_t port, const std::string& intentId);

} // namespace continuity
