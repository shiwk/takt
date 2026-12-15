#include "takt/controller/controller.hpp"

#ifdef TAKT_HAS_SQLITE
#include "takt/agent/sqlite_store.hpp"
#endif

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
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

void parseCap(const std::string& value,
              const std::string& name,
              std::map<std::string, int>& target)
{
    const std::size_t equals = value.find('=');
    if (equals == std::string::npos || equals == 0 || equals + 1 == value.size())
        throw std::invalid_argument(name + " expects name=value");
    target[value.substr(0, equals)] = parseInt(value.substr(equals + 1), name);
}

void printUsage()
{
    std::cout
        << "usage: takt_controller [options]\n"
        << "  --host <addr>              bind address (default loopback)\n"
        << "  --port <n>                 bind port (0 chooses a free port)\n"
        << "  --max-concurrency <n>      global running job cap (0 = unlimited)\n"
        << "  --lease-seconds <n>        job lease duration\n"
        << "  --tick-ms <n>              scheduler tick interval (0 = disabled)\n"
        << "  --max-attempts <n>         default retry budget\n"
        << "  --retry-backoff-ms <n>     base retry backoff\n"
        << "  --runtime-cap <name=n>     per-runtime concurrency cap (repeatable)\n"
        << "  --model-cap <name=n>       per-model concurrency cap (repeatable)\n"
        << "  --store <memory|sqlite>    state store (default memory)\n"
        << "  --db <path>                SQLite state path\n"
        << "  --artifact-dir <path>      artifact storage root (enables artifact API)\n"
        << "  --max-body-bytes <n>       request body limit (default 8388608)\n"
        << "  --artifact-retention-seconds <n>\n"
        << "                             prune unreferenced artifacts after n seconds\n";
}

} // namespace

int main(int argc, char** argv)
{
    takt::controller::Controller::Config config;
    std::string storeKind = "memory";
    std::string dbPath;

    try {
        for (int i = 1; i < argc; ++i) {
            const std::string argument = argv[i];
            const auto next = [&](const char* name) -> std::string {
                if (i + 1 >= argc)
                    throw std::invalid_argument(std::string(name) + " requires a value");
                return argv[++i];
            };

            if (argument == "--host") {
                config.host = next("--host");
            } else if (argument == "--port") {
                const int port = parseInt(next("--port"), "--port");
                if (port < 0 || port > 65535)
                    throw std::invalid_argument("--port must be between 0 and 65535");
                config.port = static_cast<std::uint16_t>(port);
            } else if (argument == "--max-concurrency") {
                config.maxConcurrency = parseInt(next("--max-concurrency"), "--max-concurrency");
            } else if (argument == "--lease-seconds") {
                config.leaseSeconds = parseInt(next("--lease-seconds"), "--lease-seconds");
            } else if (argument == "--tick-ms") {
                config.tickMs = parseInt(next("--tick-ms"), "--tick-ms");
            } else if (argument == "--max-attempts") {
                config.maxAttempts = parseInt(next("--max-attempts"), "--max-attempts");
            } else if (argument == "--retry-backoff-ms") {
                config.retryBackoffMs = parseInt(next("--retry-backoff-ms"), "--retry-backoff-ms");
            } else if (argument == "--runtime-cap") {
                parseCap(next("--runtime-cap"), "--runtime-cap", config.runtimeCaps);
            } else if (argument == "--model-cap") {
                parseCap(next("--model-cap"), "--model-cap", config.modelCaps);
            } else if (argument == "--store") {
                storeKind = next("--store");
                if (storeKind != "memory" && storeKind != "sqlite")
                    throw std::invalid_argument("--store must be memory or sqlite");
            } else if (argument == "--db") {
                dbPath = next("--db");
            } else if (argument == "--artifact-dir") {
                config.artifactDir = next("--artifact-dir");
            } else if (argument == "--artifact-retention-seconds") {
                config.artifactRetentionSeconds = parseInt(
                    next("--artifact-retention-seconds"),
                    "--artifact-retention-seconds");
            } else if (argument == "--max-body-bytes") {
                const int limit = parseInt(next("--max-body-bytes"), "--max-body-bytes");
                if (limit < 1)
                    throw std::invalid_argument("--max-body-bytes must be positive");
                config.maxBodyBytes = static_cast<std::size_t>(limit);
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

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    try {
        std::shared_ptr<takt::agent::StateStore> store;
        if (storeKind == "sqlite") {
#ifdef TAKT_HAS_SQLITE
            if (dbPath.empty())
                throw std::invalid_argument("--db is required for --store sqlite");
            auto sqlite = std::make_shared<takt::agent::SqliteStateStore>(dbPath);
            if (!sqlite->ok())
                throw std::runtime_error("cannot open SQLite store: " + dbPath);
            store = sqlite;
#else
            throw std::invalid_argument(
                "this controller was built without SQLite support");
#endif
        }

        takt::controller::Controller controller(config, nullptr, store);
        controller.start();
        std::cout << "takt controller listening on " << controller.host() << ':'
                  << controller.port() << std::endl;

        while (!g_stop.load())
            std::this_thread::sleep_for(std::chrono::milliseconds(100));

        controller.stop();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "controller failed: " << error.what() << '\n';
        return 1;
    }
}