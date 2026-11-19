#include "ordo/runner/process_runtime.hpp"
#include "ordo/runner/runner.hpp"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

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
        << "usage: ordo_runner [options]\n"
        << "  --controller-host <host>   controller host (default 127.0.0.1)\n"
        << "  --controller-port <n>      controller port (required)\n"
        << "  --id <id>                  runner id (default generated)\n"
        << "  --slots <n>                lease slots per poll\n"
        << "  --lease-seconds <n>        job heartbeat lease\n"
        << "  --poll-ms <n>              idle poll interval\n"
        << "  --runtime <name>           advertised runtime name (default fake)\n"
        << "  --worker <path>            job worker executable (default next to\n"
        << "                             this binary as ordo_job_worker)\n";
}

} // namespace

int main(int argc, char** argv)
{
    ordo::runner::Runner::Config config;
    std::string workerPath;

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
        ordo::runner::ProcessRuntimeConfig runtimeConfig;
        runtimeConfig.executable = workerPath.empty()
            ? ordo::runner::defaultJobWorkerPath()
            : workerPath;
        auto runtime = std::make_shared<ordo::runner::ProcessRuntime>(runtimeConfig);
        ordo::runner::Runner runner(config, runtime);
        runner.start();
        std::cout << "ordo runner " << runner.id() << " polling "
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