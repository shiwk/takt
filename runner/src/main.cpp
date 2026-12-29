#include "takt/runner/process_runtime.hpp"
#include "takt/runner/runner.hpp"

#ifdef TAKT_HAS_CAPSULE
#include "capsule/artifact.hpp"
#include "capsule/process_agent_runtime.hpp"
#include "capsule/sandbox.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#endif

#include <atomic>
#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

std::atomic<bool> g_stop{false};

std::string defaultCapsuleArtifactDir()
{
    std::error_code error;
    const auto temp = std::filesystem::temp_directory_path(error);
    if (error)
        return "takt-capsule-artifacts";
    return (temp / "takt-capsule-artifacts").string();
}

std::string defaultPromptDir()
{
    std::error_code error;
    const auto temp = std::filesystem::temp_directory_path(error);
    if (error)
        return "takt-prompts";
    return (temp / "takt-prompts").string();
}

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
        << "  --controller-host <host>   controller host (default loopback)\n"
        << "  --controller-port <n>      controller port (required)\n"
        << "  --id <id>                  runner id (default generated)\n"
        << "  --slots <n>                lease slots per poll\n"
        << "  --lease-seconds <n>        job heartbeat lease\n"
        << "  --poll-ms <n>              idle poll interval\n"
        << "  --runtime <name>           process (default), fake, or capsule\n"
        << "  --capability <name>        advertised runner capability (repeatable),\n"
        << "                             e.g. sandbox:read-only or network:none\n"
        << "  --worker <path>            process worker executable (default next to\n"
        << "                             this binary as takt_job_worker)\n"
        << "  --capsule-worker <path>    stdin/stdout harness for capsule mode\n"
        << "  --capsule-trusted-metering trust the selected capsule worker's\n"
        << "                             versioned usage sidecar (default off)\n"
        << "  --capsule-arg <arg>        extra capsule worker argument (repeatable)\n"
        << "  --capsule-timeout <n>      capsule worker timeout seconds (default 300)\n"
        << "  --artifact-store <kind>    controller (default) or filesystem\n"
        << "  --capsule-artifact-dir <p> filesystem artifact root\n"
        << "                             (default: system temp directory)\n"
        << "  --capsule-sandbox <mode>   host (default) or docker\n"
        << "  --capsule-image <image>    container image for docker mode\n"
        << "  --capsule-mount <h:c[:ro|rw]>  bind mount (repeatable)\n"
        << "  --capsule-container-workdir <p> container working directory\n"
        << "  --prompt-dir <path>        host directory for materialized prompts\n"
        << "  --capsule-prompt-dir <p>   container prompt mount (default /takt-input)\n"
        << "  --capsule-network <name>    docker network (default none)\n"
        << "  --capsule-memory <size>     docker memory limit (default 512m)\n"
        << "  --capsule-cpus <n>          docker CPU limit (default 0.5)\n"
        << "  --capsule-user <uid:gid>    container user\n"
        << "  --no-usage-reporting       do not report trusted runtime usage\n";
}

#ifdef TAKT_HAS_CAPSULE
capsule::sdk::ContainerMount parseMount(const std::string& value)
{
    std::vector<std::string> parts;
    std::size_t start = 0;
    while (start <= value.size()) {
        const std::size_t colon = value.find(':', start);
        parts.push_back(value.substr(
            start, colon == std::string::npos ? std::string::npos : colon - start));
        if (colon == std::string::npos)
            break;
        start = colon + 1;
    }
    if (parts.size() < 2 || parts.size() > 3 || parts[0].empty()
        || parts[1].empty()) {
        throw std::invalid_argument(
            "invalid --capsule-mount (expected host:container[:ro|rw])");
    }

    bool readOnly = true;
    if (parts.size() == 3) {
        if (parts[2] == "rw")
            readOnly = false;
        else if (parts[2] != "ro")
            throw std::invalid_argument(
                "invalid --capsule-mount mode (expected ro or rw)");
    }
    return {parts[0], parts[1], readOnly};
}
#endif

} // namespace

int main(int argc, char** argv)
{
    takt::runner::Runner::Config config;
    std::string workerPath;
    std::string capsuleWorker;
    bool capsuleTrustedMetering = false;
    std::vector<std::string> capsuleArgs;
    int capsuleTimeout = 300;
    std::string capsuleArtifactDir = defaultCapsuleArtifactDir();
    std::string artifactStore = "controller";
    std::string capsuleSandbox = "host";
    std::string capsuleImage;
    std::vector<std::string> capsuleMounts;
    std::string capsuleContainerWorkdir;
    std::string promptDir = defaultPromptDir();
    std::string capsulePromptDir = "/takt-input";
    std::string capsuleNetwork = "none";
    std::string capsuleMemory = "512m";
    std::string capsuleCpus = "0.5";
    std::string capsuleUser;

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
            } else if (argument == "--capability") {
                config.capabilities.push_back(next("--capability"));
            } else if (argument == "--worker") {
                workerPath = next("--worker");
            } else if (argument == "--capsule-worker") {
                capsuleWorker = next("--capsule-worker");
            } else if (argument == "--capsule-trusted-metering") {
                capsuleTrustedMetering = true;
            } else if (argument == "--capsule-arg") {
                capsuleArgs.push_back(next("--capsule-arg"));
            } else if (argument == "--capsule-timeout") {
                capsuleTimeout = parseInt(next("--capsule-timeout"), "--capsule-timeout");
            } else if (argument == "--capsule-artifact-dir") {
                capsuleArtifactDir = next("--capsule-artifact-dir");
            } else if (argument == "--artifact-store") {
                artifactStore = next("--artifact-store");
                if (artifactStore != "controller" && artifactStore != "filesystem")
                    throw std::invalid_argument(
                        "--artifact-store must be controller or filesystem");
            } else if (argument == "--capsule-sandbox") {
                capsuleSandbox = next("--capsule-sandbox");
                if (capsuleSandbox != "host" && capsuleSandbox != "docker")
                    throw std::invalid_argument("--capsule-sandbox must be host or docker");
            } else if (argument == "--capsule-image") {
                capsuleImage = next("--capsule-image");
            } else if (argument == "--capsule-mount") {
                capsuleMounts.push_back(next("--capsule-mount"));
            } else if (argument == "--capsule-container-workdir") {
                capsuleContainerWorkdir = next("--capsule-container-workdir");
            } else if (argument == "--prompt-dir") {
                promptDir = next("--prompt-dir");
            } else if (argument == "--capsule-prompt-dir") {
                capsulePromptDir = next("--capsule-prompt-dir");
            } else if (argument == "--capsule-network") {
                capsuleNetwork = next("--capsule-network");
            } else if (argument == "--capsule-memory") {
                capsuleMemory = next("--capsule-memory");
            } else if (argument == "--capsule-cpus") {
                capsuleCpus = next("--capsule-cpus");
            } else if (argument == "--capsule-user") {
                capsuleUser = next("--capsule-user");
            } else if (argument == "--no-usage-reporting") {
                config.reportUsage = false;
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
    if (config.host.empty())
        config.host = takt::http::loopbackHost();

    auto ensureCapability = [&config](const std::string& name) {
        if (std::find(config.capabilities.begin(), config.capabilities.end(), name)
            == config.capabilities.end())
            config.capabilities.push_back(name);
    };
    auto removeCapabilitiesWithPrefix = [&config](const std::string& prefix) {
        config.capabilities.erase(
            std::remove_if(config.capabilities.begin(), config.capabilities.end(),
                [&prefix](const std::string& item) {
                    return item.rfind(prefix, 0) == 0;
                }),
            config.capabilities.end());
    };
    if (config.runtime == "capsule" && capsuleSandbox == "docker") {
        if (std::system("docker info >/dev/null 2>&1") == 0) {
            ensureCapability("container:docker");
            ensureCapability("sandbox:read-only");
            ensureCapability("network:" + capsuleNetwork);
        } else {
            removeCapabilitiesWithPrefix("container:");
            removeCapabilitiesWithPrefix("sandbox:");
            removeCapabilitiesWithPrefix("network:");
            std::cerr << "takt_runner: docker backend check failed; "
                         "container capabilities removed\n";
        }
    }

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    try {
        std::shared_ptr<takt::runner::Runtime> runtime;
        if (config.runtime == "capsule") {
#ifdef TAKT_HAS_CAPSULE
            if (capsuleWorker.empty())
                throw std::invalid_argument("--capsule-worker is required for --runtime capsule");
            const std::vector<std::string> envAllowlist = {
                "PATH", "HOME", "TMPDIR", "LANG", "LC_ALL",
                "CAPSULE_CLAUDE_DRY_RUN", "CAPSULE_CLAUDE_BIN",
                "CAPSULE_CODEX_DRY_RUN", "CAPSULE_CODEX_BIN",
                "CAPSULE_CODEX_CWD"};

            std::error_code promptError;
            std::filesystem::create_directories(promptDir, promptError);
            if (promptError)
                throw std::runtime_error(
                    "cannot create prompt directory: " + promptDir);
            config.promptHostDir = promptDir;
            if (capsuleSandbox == "docker") {
                config.promptContainerDir = capsulePromptDir;
                config.cleanupBackend = "docker_container";
            }

            capsule::sdk::ProcessSpec spec;
            if (capsuleSandbox == "docker") {
                if (capsuleImage.empty())
                    throw std::invalid_argument(
                        "--capsule-image is required for --capsule-sandbox docker");
                capsule::sdk::ContainerSpec container;
                container.image = capsuleImage;
                container.command.push_back(capsuleWorker);
                container.command.insert(container.command.end(),
                                         capsuleArgs.begin(), capsuleArgs.end());
                for (const std::string& mount : capsuleMounts)
                    container.mounts.push_back(parseMount(mount));
                container.name = "takt-{attempt_id}";
                container.mounts.push_back(capsule::sdk::ContainerMount{
                    promptDir + "/takt-attempts/{attempt_id}",
                    capsulePromptDir, true});
                container.workdir = capsuleContainerWorkdir;
                container.network = capsuleNetwork;
                container.memory = capsuleMemory;
                container.cpus = capsuleCpus;
                container.user = capsuleUser;
                container.timeout_seconds = capsuleTimeout;
                container.env_allowlist = envAllowlist;
                spec = capsule::sdk::dockerProcessSpec(container);
            } else {
                spec.executable = capsuleWorker;
                spec.args = capsuleArgs;
                spec.timeout_seconds = capsuleTimeout;
                spec.env_allowlist = envAllowlist;
            }

            std::shared_ptr<capsule::sdk::ArtifactStore> artifacts;
            if (artifactStore == "controller") {
                artifacts =
                    std::make_shared<takt::runner::ControllerArtifactStore>(
                        config.host, config.port);
            } else {
                auto filesystem =
                    std::make_shared<capsule::sdk::FilesystemArtifactStore>(
                        capsuleArtifactDir);
                if (!filesystem->ok())
                    throw std::runtime_error(
                        "cannot create capsule artifact directory: "
                        + capsuleArtifactDir);
                artifacts = filesystem;
            }
            runtime = std::make_shared<takt::runner::CapsuleRuntime>(
                std::make_shared<capsule::sdk::ProcessAgentRuntime>(
                    spec, capsuleTrustedMetering),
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