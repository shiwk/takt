#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>

#include "takt/agent/scheduler.hpp"
#include "takt/agent/sqlite_store.hpp"

using namespace takt::agent;
using SteadyClock = std::chrono::steady_clock;

struct Samples {
    std::vector<double> claim;
    std::vector<double> heartbeat;
};

struct Losses {
    std::set<std::string> heartbeatRejected;
    std::set<std::string> completeRejected;
    std::set<std::string> leaseExpired;
};

double msSince(SteadyClock::time_point start)
{
    return std::chrono::duration<double, std::milli>(SteadyClock::now() - start).count();
}

long long systemNowMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

double quantile(std::vector<double> values, double q)
{
    if (values.empty())
        return 0.0;
    std::sort(values.begin(), values.end());
    const std::size_t index = static_cast<std::size_t>(
        q * static_cast<double>(values.size() - 1));
    return values[index];
}

int main(int argc, char** argv)
{
    const int seconds = argc > 1 ? std::atoi(argv[1]) : 1800;
    const std::string output = argc > 2 ? argv[2] : "/tmp/takt_mixed_bench.json";
    (void)output;
    char templ[] = "/tmp/takt_mixed_bench_XXXXXX";
    char* createdDir = ::mkdtemp(templ);
    if (!createdDir)
        return 2;
    const std::string runDir = createdDir;
    const std::string path = runDir + "/state.sqlite";

    auto clock = std::make_shared<SystemClock>();
    auto store = std::make_shared<SqliteStateStore>(path);
    auto registry = std::make_shared<AgentRegistry>();
    SchedulerConfig config;
    config.maxConcurrency = 8;
    config.leaseMs = 2000;
    config.maxAttempts = 2;
    config.retryBackoffMs = 100;
    Scheduler scheduler(store, registry, config, clock);

    AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "model";
    FlowSpec spec;
    spec.name = "mixed";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    spec.nodes = {node};

    std::atomic<bool> stop{false};
    std::atomic<int> active{0};
    std::atomic<long long> submitted{0};
    std::atomic<long long> completed{0};
    std::atomic<long long> failedSubmits{0};
    std::vector<double> tickSamples;
    std::vector<Samples> workerSamples(8);
    Losses losses;
    std::mutex lossMutex;

    std::thread producer([&] {
        while (!stop.load())
        {
            if (active.load() < 8)
            {
                try
                {
                    scheduler.submitFlow(spec, {agent});
                    ++submitted;
                    ++active;
                }
                catch (const std::exception&)
                {
                    ++failedSubmits;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    });

    std::vector<std::thread> workers;
    for (int index = 0; index < 8; ++index)
    {
        workers.emplace_back([&, index] {
            Samples &samples = workerSamples[index];
            while (!stop.load())
            {
                auto started = SteadyClock::now();
                std::vector<Job> jobs;
                try
                {
                    jobs = scheduler.claim("runner", 1);
                    samples.claim.push_back(msSince(started));
                }
                catch (const std::exception&)
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    continue;
                }
                if (jobs.empty())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    continue;
                }
                const Job job = jobs[0];
                const std::string attemptKey = job.id + "|" + job.leaseId;
                bool leaseOk = true;
                Timestamp leaseExpiry = job.leaseExpiresAtMs;
                const auto deadline = SteadyClock::now() + std::chrono::milliseconds(1200);
                auto nextHeartbeat = SteadyClock::now() + std::chrono::milliseconds(500);
                while (SteadyClock::now() < deadline)
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                    if (SteadyClock::now() >= nextHeartbeat)
                    {
                        if (leaseExpiry > 0 && systemNowMs() > leaseExpiry)
                        {
                            std::lock_guard<std::mutex> lock(lossMutex);
                            losses.leaseExpired.insert(attemptKey);
                        }
                        auto hbStart = SteadyClock::now();
                        const bool ok = scheduler.heartbeatJob(
                            job.id, "runner", job.leaseId, &leaseExpiry);
                        samples.heartbeat.push_back(msSince(hbStart));
                        if (!ok)
                        {
                            leaseOk = false;
                            std::lock_guard<std::mutex> lock(lossMutex);
                            losses.heartbeatRejected.insert(attemptKey);
                            break;
                        }
                        nextHeartbeat = SteadyClock::now() + std::chrono::milliseconds(500);
                    }
                }
                if (leaseExpiry > 0 && systemNowMs() > leaseExpiry)
                {
                    std::lock_guard<std::mutex> lock(lossMutex);
                    losses.leaseExpired.insert(attemptKey);
                }
                const CompleteResult result = scheduler.complete(
                    job.id, "runner", job.leaseId, leaseOk,
                    leaseOk ? "fake://ok" : std::string{},
                    leaseOk ? std::string{} : std::string("lease lost"));
                if (result.accepted)
                    ++completed;
                else
                {
                    std::lock_guard<std::mutex> lock(lossMutex);
                    losses.completeRejected.insert(attemptKey);
                }
                --active;
            }
        });
    }

    std::thread ticker([&] {
        auto next = SteadyClock::now();
        while (!stop.load())
        {
            next += std::chrono::milliseconds(100);
            std::this_thread::sleep_until(next);
            auto started = SteadyClock::now();
            scheduler.tick();
            tickSamples.push_back(msSince(started));
        }
    });

    std::this_thread::sleep_for(std::chrono::seconds(seconds));
    stop.store(true);
    producer.join();
    ticker.join();
    for (auto& worker : workers)
        worker.join();

    std::vector<double> claimSamples;
    std::vector<double> heartbeatSamples;
    for (const auto& samples : workerSamples)
    {
        claimSamples.insert(claimSamples.end(), samples.claim.begin(), samples.claim.end());
        heartbeatSamples.insert(heartbeatSamples.end(),
                                samples.heartbeat.begin(), samples.heartbeat.end());
    }
    const auto reclaimedKeys = scheduler.reclaimedLeaseKeys();
    std::set<std::string> reclaimedSet(reclaimedKeys.begin(), reclaimedKeys.end());
    std::size_t overlap = 0;
    for (const auto& key : reclaimedSet) {
        if (losses.leaseExpired.count(key) || losses.completeRejected.count(key)
            || losses.heartbeatRejected.count(key))
            ++overlap;
    }
    const LockWaitSnapshot waits = scheduler.lockWaitSnapshot();
    auto averageMs = [](std::uint64_t totalNs, std::uint64_t calls) {
        return calls == 0 ? 0.0
            : static_cast<double>(totalNs) / static_cast<double>(calls) / 1e6;
    };

    std::ofstream out(output, std::ios::trunc);
    out << "{\n"
        << "  \"seconds\": " << seconds << ",\n"
        << "  \"submitted\": " << submitted.load() << ",\n"
        << "  \"completed\": " << completed.load() << ",\n"
        << "  \"failed_submits\": " << failedSubmits.load() << ",\n"
        << "  \"heartbeat_rejected\": " << losses.heartbeatRejected.size() << ",\n"
        << "  \"complete_rejected\": " << losses.completeRejected.size() << ",\n"
        << "  \"lease_expired\": " << losses.leaseExpired.size() << ",\n"
        << "  \"controller_reclaimed\": " << reclaimedSet.size() << ",\n"
        << "  \"reclaimed_overlap_with_worker\": " << overlap << ",\n"
        << "  \"tick_samples\": " << tickSamples.size() << ",\n"
        << "  \"claim_samples\": " << claimSamples.size() << ",\n"
        << "  \"heartbeat_samples\": " << heartbeatSamples.size() << ",\n"
        << "  \"tick\": {\"p50\": " << quantile(tickSamples, 0.50)
        << ", \"p95\": " << quantile(tickSamples, 0.95)
        << ", \"p99\": " << quantile(tickSamples, 0.99)
        << ", \"max\": " << quantile(tickSamples, 1.0) << "},\n"
        << "  \"claim\": {\"p50\": " << quantile(claimSamples, 0.50)
        << ", \"p95\": " << quantile(claimSamples, 0.95)
        << ", \"p99\": " << quantile(claimSamples, 0.99)
        << ", \"max\": " << quantile(claimSamples, 1.0) << "},\n"
        << "  \"heartbeat\": {\"p50\": " << quantile(heartbeatSamples, 0.50)
        << ", \"p95\": " << quantile(heartbeatSamples, 0.95)
        << ", \"p99\": " << quantile(heartbeatSamples, 0.99)
        << ", \"max\": " << quantile(heartbeatSamples, 1.0) << "},\n"
        << "  \"lock_wait\": {\"claim_avg_ms\": "
        << averageMs(waits.claimTotalNs, waits.claimCalls)
        << ", \"claim_max_ms\": " << waits.claimMaxNs / 1e6
        << ", \"heartbeat_avg_ms\": "
        << averageMs(waits.heartbeatTotalNs, waits.heartbeatCalls)
        << ", \"heartbeat_max_ms\": " << waits.heartbeatMaxNs / 1e6
        << ", \"tick_avg_ms\": " << averageMs(waits.tickTotalNs, waits.tickCalls)
        << ", \"tick_max_ms\": " << waits.tickMaxNs / 1e6 << "}\n"
        << "}\n";
    std::error_code ignored;
    std::filesystem::remove_all(runDir, ignored);
    return 0;
}
