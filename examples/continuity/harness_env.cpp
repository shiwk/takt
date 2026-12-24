#include "continuity_harness.hpp"

#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "app_store.hpp"
#include "continuity_runtime.hpp"
#include "scenario_support.hpp"
#include "takt/controller/controller.hpp"
#include "takt/agent/sqlite_store.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#include "takt/runner/runner.hpp"

namespace continuity {
namespace detail {
std::string runScenarioImpl(const std::string& scenario, ContinuityEnv& env,
                            AppStore& app, const std::string& selfPath);
} // namespace detail

using namespace detail;

ContinuityEnv::ContinuityEnv(std::string root)
    : root_(std::move(root))
{
    std::filesystem::create_directories(root_ + "/prompts");
    std::filesystem::create_directories(root_ + "/artifacts");
    controllerConfig_.port = 0;
    controllerConfig_.maxConcurrency = 8;
    controllerConfig_.leaseSeconds = 5;
    controllerConfig_.tickMs = 10;
    controllerConfig_.retryBackoffMs = 20;
    controllerConfig_.artifactDir = root_ + "/artifacts";
}

ContinuityEnv::~ContinuityEnv()
{
    stopRunner();
    stopController();
}

void ContinuityEnv::startController()
{
    stopRunner();
    stopController();
    controllerConfig_.port = 0;
    auto store = std::make_shared<takt::agent::SqliteStateStore>(
        root_ + "/controller.sqlite");
    controller_ = std::make_unique<takt::controller::Controller>(
        controllerConfig_,
        std::make_shared<takt::agent::SystemClock>(), store);
    controller_->start();
    port_ = controller_->port();
}

void ContinuityEnv::stopController()
{
    if (controller_) {
        controller_->stop();
        controller_.reset();
    }
    port_ = 0;
}

void ContinuityEnv::startRunner(const std::string& runnerId)
{
    stopRunner();
    if (!controller_)
        throw std::runtime_error("controller must be started before runner");
    takt::runner::Runner::Config runnerConfig;
    runnerConfig.id = runnerId;
    runnerConfig.host = host_;
    runnerConfig.port = port_;
    runnerConfig.slots = 4;
    runnerConfig.leaseSeconds = 3;
    runnerConfig.pollMs = 10;
    runnerConfig.runtime = "capsule";
    runnerConfig.promptHostDir = root_ + "/prompts";
    runnerConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                                 "sandbox:read-only", "network:none"};
    runnerConfig.reportUsage = true;
    auto runtime = std::make_shared<takt::runner::CapsuleRuntime>(
        std::make_shared<DeterministicRuntime>(),
        std::make_shared<takt::runner::ControllerArtifactStore>(
            host_, port_));
    runner_ = std::make_unique<takt::runner::Runner>(runnerConfig, runtime);
    runnerId_ = runnerId;
    runner_->start();
}

void ContinuityEnv::stopRunner()
{
    if (runner_) {
        runner_->stop();
        runner_.reset();
    }
    runnerId_.clear();
}

void seedBase(AppStore& app, int64_t baseNowMs)
{
    std::string error;
    require(app.ok(), "seed", "application database not open");
    require(app.addMember("M1", "Owner One", &error), "seed", error);
    require(app.addMember("M4", "Reviewer Four", &error), "seed", error);
    require(app.addMember("M8", "Reviewer Eight", &error), "seed", error);
    require(app.addMember("M9", "Copy Holder Nine", &error), "seed", error);
    require(app.addMember("M10", "Paused Ten", &error), "seed", error);
    require(app.addMember("M11", "Expiring Eleven", &error), "seed", error);
    require(app.addMember("M12", "Departing Twelve", &error), "seed", error);
    require(app.addMember("M13", "Transferred Thirteen", &error), "seed", error);
    require(app.addMember("M20", "Owner Twenty", &error), "seed", error);
    require(app.addMember("M21", "Owner TwentyOne", &error), "seed", error);
    require(app.addPosition("POS-OWNER", "Work owner", &error), "seed", error);
    require(app.addPosition("POS-REVIEWER", "Independent reviewer", &error), "seed", error);
    require(app.addPosition("POS-EXECUTOR", "Executor", &error), "seed", error);

    auto addAssignment = [&](const std::string& id, const std::string& member,
                             const std::string& position,
                             const std::string& permissions, int64_t end = 0) {
        AssignmentInput input;
        input.id = id;
        input.memberId = member;
        input.positionId = position;
        input.orgUnit = "review";
        input.startMs = baseNowMs;
        input.endMs = end;
        input.state = "active";
        input.permissions = permissions;
        require(app.addAssignment(input, &error), "seed assignment " + id, error);
    };
    addAssignment("A1", "M1", "POS-OWNER", "own,adopt,propose,execute,review");
    addAssignment("A7", "M4", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A7T", "M4", "POS-REVIEWER", "execute,review,propose,adopt");
    addAssignment("A9", "M8", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A9C", "M9", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A10", "M10", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A11", "M11", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A12", "M12", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A13", "M13", "POS-REVIEWER", "execute,review,propose");
    addAssignment("A14", "M13", "POS-REVIEWER", "execute,review,propose,adopt");
    addAssignment("A20", "M20", "POS-OWNER", "own,adopt,propose");
    addAssignment("A21", "M21", "POS-OWNER", "own,adopt,propose");

    ConfigInput s3;
    s3.id = "S3";
    s3.label = "S3 review configuration";
    s3.version = 3;
    s3.runtime = "capsule";
    s3.agentId = "s3-worker";
    s3.model = "sim-model";
    s3.sandbox = "read-only";
    s3.network = "none";
    s3.maxTurns = 1;
    s3.wallSeconds = 30;
    require(app.addConfig(s3, &error), "seed S3", error);

    ConfigInput s4;
    s4.id = "S4";
    s4.label = "S4 new runner/model configuration";
    s4.version = 4;
    s4.runtime = "capsule";
    s4.agentId = "s4-worker";
    s4.model = "sim-model-s4";
    s4.sandbox = "read-only";
    s4.network = "none";
    s4.maxTurns = 1;
    s4.wallSeconds = 30;
    require(app.addConfig(s4, &error), "seed S4", error);
}

std::string runRecoverPhase(const std::string& root, const std::string& host,
                            std::uint16_t port, const std::string& intentId)
{
    AppStore app(root + "/app.sqlite");
    if (!app.ok())
        return "{\"ok\":false,\"reason\":\"app_db_open_failed\"}";
    const int64_t now = 1'700'000'000'000LL;
    const std::string recovered = app.recoverIntent(intentId, host, port, now);
    const auto recoveredDoc = parse(recovered, "child.recover");
    if (!boolean(recoveredDoc, "ok"))
        return "{\"ok\":false,\"phase\":\"recover\",\"result\":" + recovered + "}";
    const std::string flowId = str(recoveredDoc, "flow_id");
    std::string waited = "{}";
    if (!flowId.empty()) {
        waited = app.waitFlow(intentId, host, port, 60);
        const auto waitedDoc = parse(waited, "child.wait");
        if (!boolean(waitedDoc, "ok"))
            return "{\"ok\":false,\"phase\":\"wait\",\"recover\":" + recovered
                + ",\"wait\":" + waited + "}";
    }
    const std::string synced = app.syncIntent(intentId, host, port, now + 1000);
    const auto syncedDoc = parse(synced, "child.sync");
    if (!boolean(syncedDoc, "ok"))
        return "{\"ok\":false,\"phase\":\"sync\",\"recover\":" + recovered
            + ",\"sync\":" + synced + "}";
    return "{\"ok\":true,\"process\":\"new-os-process\",\"recover\":" + recovered
        + ",\"wait\":" + waited + ",\"sync\":" + synced + "}";
}

std::string runAllScenarios(ContinuityEnv& env, AppStore& app,
                            const std::string& selfPath)
{
    const std::vector<std::string> order = {"w17", "resume", "dependency",
                                            "matrix", "revocation"};
    std::string out = "{\"ok\":true,\"scenarios\":{";
    bool first = true;
    for (const std::string& name : order) {
        if (!first)
            out += ',';
        first = false;
        const std::string evidence = detail::runScenarioImpl(name, env, app, selfPath);
        out += q(name) + ":" + evidence;
    }
    out += "}}";
    return out;
}

} // namespace continuity
