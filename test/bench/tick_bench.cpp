#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>
#include <unistd.h>

#include "takt/agent/scheduler.hpp"
#include "takt/agent/sqlite_store.hpp"

using namespace takt::agent;

int main(int argc, char** argv)
{
    if (argc < 2)
        return 2;
    const int count = std::atoi(argv[1]);
    char templ[] = "/tmp/takt_tick_bench_XXXXXX";
    char* createdDir = ::mkdtemp(templ);
    if (!createdDir)
        return 2;
    const std::string runDir = createdDir;
    const std::string path = runDir + "/state.sqlite";
    auto clock = std::make_shared<ManualClock>(1000);
    auto store = std::make_shared<SqliteStateStore>(path);
    auto registry = std::make_shared<AgentRegistry>();
    SchedulerConfig config;
    config.maxConcurrency = 1;
    config.leaseMs = 1000;
    config.maxAttempts = 1;
    Scheduler scheduler(store, registry, config, clock);

    AgentSpec agent;
    agent.id = "worker";
    agent.runtime = "fake";
    agent.model = "model";
    FlowSpec nodeSpec;
    nodeSpec.name = "bench";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    nodeSpec.nodes = {node};

    for (int i = 0; i < count; ++i) {
        scheduler.submitFlow(nodeSpec, {agent});
        auto claimed = scheduler.claim("runner", 1);
        if (!claimed.empty())
            scheduler.complete(claimed[0].id, "runner", claimed[0].leaseId,
                               true, "fake://ok", "");
        clock->advance(1);
    }
    scheduler.recover();

    std::vector<double> samples;
    for (int i = 0; i < 11; ++i) {
        const auto started = std::chrono::steady_clock::now();
        scheduler.tick();
        const auto elapsed = std::chrono::steady_clock::now() - started;
        samples.push_back(
            std::chrono::duration<double, std::milli>(elapsed).count());
    }
    std::sort(samples.begin(), samples.end());
    std::printf("flows=%d tick_median_ms=%.3f tick_p95_ms=%.3f\n",
                count, samples[5], samples[10]);
    std::error_code ignored;
    std::filesystem::remove_all(runDir, ignored);
    return 0;
}
