#include "takt/agent/scheduler.hpp"
#include "takt/agent/sqlite_store.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unistd.h>
#include <sqlite3.h>
#include <vector>

using namespace takt::agent;
using SteadyClock = std::chrono::steady_clock;

namespace {

double msSince(SteadyClock::time_point start)
{
    return std::chrono::duration<double, std::milli>(SteadyClock::now() - start).count();
}

double percentile(std::vector<double> values, double q)
{
    if (values.empty())
        return 0.0;
    std::sort(values.begin(), values.end());
    const std::size_t index = static_cast<std::size_t>(
        q * static_cast<double>(values.size() - 1));
    return values[index];
}

double median(std::vector<double> values)
{
    if (values.empty())
        return 0.0;
    std::sort(values.begin(), values.end());
    const std::size_t n = values.size();
    if (n % 2 == 1)
        return values[n / 2];
    return (values[n / 2 - 1] + values[n / 2]) / 2.0;
}

std::uintmax_t storageBytes(const std::string& dbPath)
{
    std::uintmax_t total = 0;
    for (const std::string& suffix : {"", "-wal"}) {
        std::error_code error;
        const auto size = std::filesystem::file_size(dbPath + suffix, error);
        if (!error)
            total += size;
    }
    return total;
}

std::uintmax_t checkpointAndMeasure(const std::string& dbPath)
{
    sqlite3* db = nullptr;
    if (sqlite3_open(dbPath.c_str(), &db) == SQLITE_OK) {
        sqlite3_exec(db, "PRAGMA wal_checkpoint(TRUNCATE)", nullptr, nullptr, nullptr);
        sqlite3_close(db);
    }
    return storageBytes(dbPath);
}

struct RunResult {
    std::string mode;
    int attempts = 0;
    int completed = 0;
    int failedCompletions = 0;
    int usageRecorded = 0;
    int heartbeatRejected = 0;
    int reclaimedLeases = 0;
    int heartbeatSamples = 0;
    std::vector<double> heartbeatMs;
    double elapsedMs = 0.0;
    std::uintmax_t storageDeltaBytes = 0;
    std::uintmax_t rawWalStorageDeltaBytes = 0;
    double heartbeatP50 = 0.0;
    double heartbeatP99 = 0.0;
    double heartbeatMax = 0.0;
};

RunResult runOnce(bool usageOn, int attempts, int concurrency,
                  int workMs, int heartbeatMs)
{
    RunResult result;
    result.mode = usageOn ? "on" : "off";
    result.attempts = attempts;
    char templ[] = "/tmp/takt_usage_bench_XXXXXX";
    char* createdDir = ::mkdtemp(templ);
    if (!createdDir)
        throw std::runtime_error("cannot create exclusive benchmark directory");
    const std::string runDir = createdDir;
    const std::string path = runDir + "/state.sqlite";

    auto clock = std::make_shared<SystemClock>();
    auto store = std::make_shared<SqliteStateStore>(path);
    auto registry = std::make_shared<AgentRegistry>();
    SchedulerConfig config;
    config.maxConcurrency = concurrency;
    config.leaseMs = 2000;
    config.maxAttempts = 1;
    config.retryBackoffMs = 10;
    Scheduler scheduler(store, registry, config, clock);

    AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "sim-model";
    FlowSpec spec;
    spec.name = "usage-bench";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.maxAttempts = 1;
    spec.nodes = {node};
    for (int i = 0; i < attempts; ++i)
        scheduler.submitFlow(spec, {agent}, "bench-" + std::to_string(i));

    const auto baseline = checkpointAndMeasure(path);
    std::atomic<int> completed{0};
    std::vector<double> heartbeatSamples;
    std::mutex samplesMutex;
    std::atomic<int> failedCompletions{0};
    std::atomic<int> usageRecorded{0};
    std::atomic<int> heartbeatRejected{0};
    const auto clockStart = SteadyClock::now();

    auto worker = [&](int index) {
        while (completed.load() < attempts) {
            auto jobs = scheduler.claim("bench-runner", 1);
            if (jobs.empty()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                continue;
            }
            const Job job = jobs.front();
            const auto workStart = SteadyClock::now();
            auto lastHeartbeat = workStart;
            bool leaseLost = false;
            for (;;) {
                const auto now = SteadyClock::now();
                if (now - workStart >= std::chrono::milliseconds(workMs))
                    break;
                if (now - lastHeartbeat >= std::chrono::milliseconds(heartbeatMs)) {
                    const auto heartbeatStart = SteadyClock::now();
                    const bool ok = scheduler.heartbeatJob(
                        job.id, "bench-runner", job.leaseId);
                    const double latency = msSince(heartbeatStart);
                    {
                        std::lock_guard<std::mutex> lock(samplesMutex);
                        heartbeatSamples.push_back(latency);
                    }
                    if (!ok) {
                        ++heartbeatRejected;
                        leaseLost = true;
                        break;
                    }
                    lastHeartbeat = now;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            (void)leaseLost;
            const CompleteResult complete = scheduler.complete(
                job.id, "bench-runner", job.leaseId, true, "capsule://ok", "");
            if (!complete.accepted) {
                ++failedCompletions;
            } else {
                ++completed;
                if (usageOn) {
                    UsageData usage;
                    usage.present = true;
                    usage.source = "bench-sim";
                    usage.eventId = "bench-" + job.id;
                    usage.model = "sim-model";
                    usage.unit = "tokens";
                    usage.measure = "measured";
                    usage.hasTotal = true;
                    usage.total = 100 + index;
                    UsageConflict conflict;
                    const auto outcome = store->recordAttemptUsage(
                        job.id, job.leaseId, "bench-runner", usage,
                        clock->nowMs(), &conflict);
                    if (outcome == UsageRecordOutcome::Recorded)
                        ++usageRecorded;
                }
            }
        }
    };

    std::vector<std::thread> threads;
    for (int i = 0; i < concurrency; ++i)
        threads.emplace_back(worker, i);
    for (auto& thread : threads)
        thread.join();
    result.elapsedMs = msSince(clockStart);
    result.completed = completed.load();
    result.failedCompletions = failedCompletions.load();
    result.usageRecorded = usageRecorded.load();
    result.heartbeatRejected = heartbeatRejected.load();
    result.reclaimedLeases =
        static_cast<int>(scheduler.reclaimedLeaseKeys().size());
    result.heartbeatSamples = static_cast<int>(heartbeatSamples.size());
    result.heartbeatP50 = percentile(heartbeatSamples, 0.50);
    result.heartbeatP99 = percentile(heartbeatSamples, 0.99);
    result.heartbeatMax = percentile(heartbeatSamples, 1.0);
    const auto rawAfter = storageBytes(path);
    result.rawWalStorageDeltaBytes = rawAfter >= baseline ? rawAfter - baseline : 0;
    const auto after = checkpointAndMeasure(path);
    result.storageDeltaBytes = after >= baseline ? after - baseline : 0;
    std::error_code ignored;
    std::filesystem::remove_all(runDir, ignored);
    return result;
}

std::string jsonString(const std::string& value)
{
    return "\"" + value + "\"";
}

std::string runJson(const RunResult& run)
{
    std::ostringstream out;
    out << "{\"mode\":" << jsonString(run.mode)
        << ",\"attempts\":" << run.attempts
        << ",\"completed\":" << run.completed
        << ",\"failed_completions\":" << run.failedCompletions
        << ",\"usage_recorded\":" << run.usageRecorded
        << ",\"heartbeat_samples\":" << run.heartbeatSamples
        << ",\"heartbeat_rejected\":" << run.heartbeatRejected
        << ",\"reclaimed_leases\":" << run.reclaimedLeases
        << ",\"elapsed_ms\":" << run.elapsedMs
        << ",\"storage_delta_bytes\":" << run.storageDeltaBytes
        << ",\"storage_delta_per_attempt\":"
        << (run.attempts > 0 ? static_cast<double>(run.storageDeltaBytes) / run.attempts : 0.0)
        << ",\"raw_wal_storage_delta_bytes\":" << run.rawWalStorageDeltaBytes
        << ",\"heartbeat_p50_ms\":" << run.heartbeatP50
        << ",\"heartbeat_p99_ms\":" << run.heartbeatP99
        << ",\"heartbeat_max_ms\":" << run.heartbeatMax << "}";
    return out.str();
}

} // namespace

int main(int argc, char** argv)
{
    int attempts = 300;
    int concurrency = 8;
    int pairs = 3;
    int workMs = 15;
    int heartbeatMs = 5;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto next = [&]() -> int {
            if (i + 1 >= argc)
                return 0;
            return std::atoi(argv[++i]);
        };
        if (arg == "--attempts") attempts = next();
        else if (arg == "--concurrency") concurrency = next();
        else if (arg == "--pairs") pairs = next();
        else if (arg == "--work-ms") workMs = next();
        else if (arg == "--heartbeat-ms") heartbeatMs = next();
        else if (arg == "--help" || arg == "-h") {
            std::cout << "usage: takt_usage_bench [--attempts N] [--concurrency N]"
                         " [--pairs N] [--work-ms N] [--heartbeat-ms N]\n";
            return 0;
        }
    }
    std::vector<RunResult> offRuns;
    std::vector<RunResult> onRuns;
    std::vector<RunResult> allRuns;
    for (int pair = 0; pair < pairs; ++pair) {
        const bool offFirst = pair % 2 == 0;
        for (int slot = 0; slot < 2; ++slot) {
            const bool usageOn = offFirst ? (slot == 1) : (slot == 0);
            const auto run = runOnce(usageOn, attempts, concurrency, workMs,
                                     heartbeatMs);
            allRuns.push_back(run);
            if (usageOn)
                onRuns.push_back(run);
            else
                offRuns.push_back(run);
        }
    }
    auto collect = [](const std::vector<RunResult>& runs,
                      const std::string& field) {
        std::vector<double> values;
        for (const auto& run : runs) {
            if (field == "elapsed") values.push_back(run.elapsedMs);
            else if (field == "storage") values.push_back(
                run.attempts > 0
                    ? static_cast<double>(run.storageDeltaBytes) / run.attempts
                    : 0.0);
            else if (field == "p99") values.push_back(run.heartbeatP99);
        }
        return values;
    };
    int offCompleted = 0, onCompleted = 0, offFailed = 0, onFailed = 0;
    int offReclaimed = 0, onReclaimed = 0, offHbRejected = 0, onHbRejected = 0;
    int offUsage = 0, onUsage = 0;
    for (const auto& run : offRuns) {
        offCompleted += run.completed;
        offFailed += run.failedCompletions;
        offReclaimed += run.reclaimedLeases;
        offHbRejected += run.heartbeatRejected;
        offUsage += run.usageRecorded;
    }
    for (const auto& run : onRuns) {
        onCompleted += run.completed;
        onFailed += run.failedCompletions;
        onReclaimed += run.reclaimedLeases;
        onHbRejected += run.heartbeatRejected;
        onUsage += run.usageRecorded;
    }
    const double offMedian = median(collect(offRuns, "elapsed"));
    const double onMedian = median(collect(onRuns, "elapsed"));
    const double offStorage = median(collect(offRuns, "storage"));
    const double onStorage = median(collect(onRuns, "storage"));
    const double offP99 = median(collect(offRuns, "p99"));
    const double onP99 = median(collect(onRuns, "p99"));
    const double deltaMedian = onMedian - offMedian;
    const double deltaPerAttempt = deltaMedian / attempts;
    const bool unexpected = offCompleted != attempts * pairs
        || onCompleted != attempts * pairs
        || offFailed != 0 || onFailed != 0
        || offReclaimed != 0 || onReclaimed != 0
        || offHbRejected != 0 || onHbRejected != 0
        || onUsage != attempts * pairs;
    const bool timeThreshold = onMedian > offMedian * 1.5 && deltaPerAttempt > 5.0;
    const bool heartbeatThreshold = onP99 >= 500.0;
    const bool pass = !unexpected && !timeThreshold && !heartbeatThreshold;

    std::cout << "{\"attempts_per_run\":" << attempts
        << ",\"pairs\":" << pairs
        << ",\"group_samples\":{\"off\":" << offRuns.size()
        << ",\"on\":" << onRuns.size() << "}"
        << ",\"off\":{\"median_elapsed_ms\":" << offMedian
        << ",\"median_storage_bytes_per_attempt\":" << offStorage
        << ",\"median_heartbeat_p99_ms\":" << offP99
        << ",\"completed\":" << offCompleted
        << ",\"failed_completions\":" << offFailed
        << ",\"reclaimed_leases\":" << offReclaimed
        << ",\"heartbeat_rejected\":" << offHbRejected
        << ",\"usage_recorded\":" << offUsage << "}"
        << ",\"on\":{\"median_elapsed_ms\":" << onMedian
        << ",\"median_storage_bytes_per_attempt\":" << onStorage
        << ",\"median_heartbeat_p99_ms\":" << onP99
        << ",\"completed\":" << onCompleted
        << ",\"failed_completions\":" << onFailed
        << ",\"reclaimed_leases\":" << onReclaimed
        << ",\"heartbeat_rejected\":" << onHbRejected
        << ",\"usage_recorded\":" << onUsage << "}"
        << ",\"delta_median_elapsed_ms\":" << deltaMedian
        << ",\"delta_per_attempt_ms\":" << deltaPerAttempt
        << ",\"time_threshold_exceeded\":" << (timeThreshold ? "true" : "false")
        << ",\"heartbeat_threshold_exceeded\":" << (heartbeatThreshold ? "true" : "false")
        << ",\"unexpected_failures\":" << (unexpected ? "true" : "false")
        << ",\"pass\":" << (pass ? "true" : "false")
        << ",\"runs\":[";
    for (std::size_t i = 0; i < allRuns.size(); ++i) {
        if (i > 0)
            std::cout << ",";
        std::cout << runJson(allRuns[i]);
    }
    std::cout << "]}\n";
    return pass ? 0 : 1;
}
