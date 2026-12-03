#include "takt/runner/process_runtime.hpp"
#include "takt/runner/runner.hpp"

#ifdef TAKT_HAS_CAPSULE
#include "capsule/artifact.hpp"
#include "capsule/process_agent_runtime.hpp"
#include "takt/runner/capsule_runtime.hpp"
#endif

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

std::atomic<bool> g_stop{false};

void handleSignal(int)
{
    g_stop.store(true);
}

int parseInt(const std::string& value, const std::string& name)
{
    try {
        std::size_t consumed = 0;
        const int parsed = std::stoi(value, &consumed);
        if (consumed != value.size())
            throw std::invalid_argument("trailing characters");
        return parsed;
    } catch (const std::exception&) {
        throw std::invalid_argument("invalid value for " + name + ": " + value);
    }
}

void printUsage()
{
    std::cout
        << "usage: takt_runner [options]\n"
        << "  --controller-host <host>   controller host (default 127.0.0.1)\n"
        << "  --controller-port <n>      controller port (required)\n"
        << "  --id <id>                  runner id (default generated)\n"
        << "  --slots <n>                lease slots per poll\n"
        << "  --lease-seconds <n>        job heartbeat lease\n"
        << "  --poll-ms <n>              idle poll interval\n"
        << "  --runtime <name>           process (default), fake, or capsule\n"
        << "  --worker <path>            process worker executable (default next to\n"
        << "                             this binary as takt_job_worker)\n"
        << "  --capsule-worker <path>    stdin/stdout harness for capsule mode\n"
        << "  --capsule-arg <arg>        extra capsule worker argument (repeatable)\n"
        << "  --capsule-timeout <n>      capsule worker timeout seconds (default 300)\n"
        << "  --capsule-artifact-dir <p> capsule result directory\n"
        << "                             (default /tmp/takt-capsule-artifacts)\n";
}

} // namespace

int main(int argc, char** argv)
{
    takt::runner::Runner::Config config;
    std::string workerPath;
    std::string capsuleWorker;
    std::vector<std::string> capsuleArgs;
    int capsuleTimeout = 300;
    std::string capsuleArtifactDir = "/tmp/takt-capsule-artifacts";

    try {
        for (int i = 1; i < argc; ++i) {
            const std::string argument = argv[i];
            const auto next = [&](const char* name) -> std::string {
                if (i + 1 >= argc)
                    throw std::invalid_argument(std::string(name) + " requires a value");
                return argv[++i];
            };

            if (argument == "--controller-host") {
                config.host = next("--controller-host");
            } else if (argument == "--controller-port") {
                const int port = parseInt(next("--controller-port"), "--controller-port");
                if (port < 1 || port > 65535)
                    throw std::invalid_argument("--controller-port must be between 1 and 65535");
                config.port = static_cast<std::uint16_t>(port);
            } else if (argument == "--id") {
                config.id = next("--id");
            } else if (argument == "--slots") {
                config.slots = parseInt(next("--slots"), "--slots");
            } else if (argument == "--lease-seconds") {
                config.leaseSeconds = parseInt(next("--lease-seconds"), "--lease-seconds");
            } else if (argument == "--poll-ms") {
                config.pollMs = parseInt(next("--poll-ms"), "--poll-ms");
            } else if (argument == "--runtime") {
                config.runtime = next("--runtime");
            } else if (argument == "--worker") {
                workerPath = next("--worker");
            } else if (argument == "--capsule-worker") {
                capsuleWorker = next("--capsule-worker");
            } else if (argument == "--capsule-arg") {
                capsuleArgs.push_back(next("--capsule-arg"));
            } else if (argument == "--capsule-timeout") {
                capsuleTimeout = parseInt(next("--capsule-timeout"), "--capsule-timeout");
            } else if (argument == "--capsule-artifact-dir") {
                capsuleArtifactDir = next("--capsule-artifact-dir");
            } else if (argument == "--help" || argument == "-h") {
                printUsage();
                return 0;
            } else {
                std::cerr << "unknown argument: " << argument << '\n';
                printUsage();
                return 2;
            }
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 2;
    }

    if (config.port == 0) {
        std::cerr << "--controller-port is required\n";
        return 2;
    }

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    try {
        std::shared_ptr<takt::runner::Runtime> runtime;
        if (config.runtime == "capsule") {
#ifdef TAKT_HAS_CAPSULE
            if (capsuleWorker.empty())
                throw std::invalid_argument("--capsule-worker is required for --runtime capsule");
            capsule::sdk::ProcessSpec spec;
            spec.executable = capsuleWorker;
            spec.args = capsuleArgs;
            spec.timeout_seconds = capsuleTimeout;
            spec.env_allowlist = {"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL",
                                  "CAPSULE_CLAUDE_DRY_RUN", "CAPSULE_CLAUDE_BIN",
                                  "CAPSULE_CODEX_DRY_RUN", "CAPSULE_CODEX_BIN",
                                  "CAPSULE_CODEX_CWD"};
            auto artifacts = std::make_shared<capsule::sdk::FilesystemArtifactStore>(
                capsuleArtifactDir);
            if (!artifacts->ok())
                throw std::runtime_error(
                    "cannot create capsule artifact directory: " + capsuleArtifactDir);
            runtime = std::make_shared<takt::runner::CapsuleRuntime>(
                std::make_shared<capsule::sdk::ProcessAgentRuntime>(spec),
                artifacts);
#else
            throw std::invalid_argument(
                "this runner was built without Capsule support");
#endif
        } else if (config.runtime == "fake") {
            runtime = std::make_shared<takt::runner::FakeRuntime>();
        } else {
            takt::runner::ProcessRuntimeConfig runtimeConfig;
            runtimeConfig.executable = workerPath.empty()
                ? takt::runner::defaultJobWorkerPath()
                : workerPath;
            runtime = std::make_shared<takt::runner::ProcessRuntime>(runtimeConfig);
        }
        takt::runner::Runner runner(config, runtime);
        runner.start();
        std::cout << "takt runner " << runner.id() << " polling "
                  << config.host << ':' << config.port << std::endl;

        while (!g_stop.load())
            std::this_thread::sleep_for(std::chrono::milliseconds(100));

        runner.stop();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "runner failed: " << error.what() << '\n';
        return 1;
    }
}