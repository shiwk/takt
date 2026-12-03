#include <gtest/gtest.h>

#include "takt/agent/scheduler.hpp"
#include "takt/agent/sqlite_store.hpp"
#include "takt/controller/controller.hpp"

#include <unistd.h>

#include <cstdio>
#include <memory>
#include <string>

namespace takt::agent {
namespace {

class SqliteStoreTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        path_ = "/tmp/takt_sqlite_store_ut_"
                + std::to_string(static_cast<long long>(getpid())) + ".sqlite";
        std::remove(path_.c_str());
        std::remove((path_ + "-wal").c_str());
        std::remove((path_ + "-shm").c_str());
    }

    void TearDown() override
    {
        std::remove(path_.c_str());
        std::remove((path_ + "-wal").c_str());
        std::remove((path_ + "-shm").c_str());
    }

    std::string path_;
};

Job makeJob(const std::string& id, const std::string& flowId = "flow-1")
{
    Job job;
    job.id = id;
    job.flowId = flowId;
    job.nodeId = "node-1";
    job.agentSpecId = "agent-1";
    job.runtime = "fake";
    job.model = "model";
    job.status = JobStatus::Queued;
    job.maxAttempts = 3;
    job.availableAtMs = 1000;
    job.createdAtMs = 1000;
    job.updatedAtMs = 1000;
    return job;
}

TEST_F(SqliteStoreTest, PersistsFlowJobEventAndRunner)
{
    {
        SqliteStateStore store(path_);
        ASSERT_TRUE(store.ok());

        Flow flow;
        flow.id = "flow-1";
        flow.spec.name = "demo";
        flow.spec.nodes.push_back(FlowNode{"node-1", "agent-1", {}, "fake://input", 0, 0});
        flow.status = FlowStatus::Queued;
        flow.createdAtMs = 1000;
        flow.updatedAtMs = 1000;
        store.createFlow(flow);
        store.createJob(makeJob("job-1"));

        Event event;
        event.id = "event-1";
        event.source = "test";
        event.type = "flow.submitted";
        event.flowId = "flow-1";
        event.timeMs = 1000;
        store.appendEvent(event);

        RunnerInfo runner;
        runner.id = "runner-1";
        runner.slots = 2;
        runner.runtime = "fake";
        store.upsertRunner(runner);
    }

    {
        SqliteStateStore store(path_);
        ASSERT_TRUE(store.ok());

        const auto flow = store.getFlow("flow-1");
        ASSERT_TRUE(flow.has_value());
        EXPECT_EQ("demo", flow->spec.name);
        ASSERT_EQ(1u, flow->spec.nodes.size());

        const auto job = store.getJob("job-1");
        ASSERT_TRUE(job.has_value());
        EXPECT_EQ("flow-1", job->flowId);
        EXPECT_EQ(JobStatus::Queued, job->status);

        const auto events = store.listEvents("flow-1", 0);
        ASSERT_EQ(1u, events.size());
        EXPECT_EQ(1u, events[0].seq);
        EXPECT_EQ("flow.submitted", events[0].type);

        const auto runners = store.listRunners();
        ASSERT_EQ(1u, runners.size());
        EXPECT_EQ("runner-1", runners[0].id);
    }
}

TEST_F(SqliteStoreTest, ConditionalLeaseOperations)
{
    SqliteStateStore store(path_);
    ASSERT_TRUE(store.ok());
    store.createJob(makeJob("job-1"));

    EXPECT_TRUE(store.tryMarkRunning("job-1", "runner-1", 1000, 100));
    EXPECT_FALSE(store.tryMarkRunning("job-1", "runner-2", 1000, 100));
    EXPECT_TRUE(store.tryHeartbeatJob("job-1", "runner-1", 1050, 100));
    EXPECT_TRUE(store.tryCompleteJob("job-1", "runner-1", true,
                                     "artifact://result", "", 1100));
    EXPECT_FALSE(store.tryCompleteJob("job-1", "runner-1", true,
                                      "artifact://again", "", 1100));

    const auto job = store.getJob("job-1");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(JobStatus::Succeeded, job->status);
    EXPECT_EQ("artifact://result", job->resultUri);
}

TEST_F(SqliteStoreTest, ReclaimsExpiredLease)
{
    SqliteStateStore store(path_);
    ASSERT_TRUE(store.ok());
    store.createJob(makeJob("job-1"));

    EXPECT_TRUE(store.tryMarkRunning("job-1", "runner-1", 1000, 10));
    EXPECT_TRUE(store.tryReclaimExpired("job-1", 1010));

    const auto job = store.getJob("job-1");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(JobStatus::Queued, job->status);
    EXPECT_EQ(1, job->attempts);
    EXPECT_TRUE(job->leaseOwner.empty());
}

TEST_F(SqliteStoreTest, IdempotencyKeySurvivesReopen)
{
    {
        SqliteStateStore store(path_);
        ASSERT_TRUE(store.ok());
        Flow flow;
        flow.id = "flow-1";
        flow.spec.name = "demo";
        flow.status = FlowStatus::Queued;
        store.createFlow(flow);
        store.saveFlowIdempotencyKey("idem-1", "flow-1");
    }

    SqliteStateStore store(path_);
    ASSERT_TRUE(store.ok());
    const auto flow = store.findFlowByIdempotencyKey("idem-1");
    ASSERT_TRUE(flow.has_value());
    EXPECT_EQ("flow-1", flow->id);
}

TEST_F(SqliteStoreTest, SchedulerCanUseSqliteStore)
{
    auto store = std::make_shared<SqliteStateStore>(path_);
    ASSERT_TRUE(store->ok());
    auto registry = std::make_shared<AgentRegistry>();
    auto clock = std::make_shared<ManualClock>(1000);

    SchedulerConfig config;
    config.maxConcurrency = 1;
    config.leaseMs = 100;
    Scheduler scheduler(store, registry, config, clock);

    AgentSpec agent;
    agent.id = "agent-1";
    agent.runtime = "fake";
    agent.model = "model";

    FlowSpec spec;
    spec.name = "demo";
    spec.nodes.push_back(FlowNode{"node-1", "agent-1", {}, "fake://input", 0, 0});

    const Flow flow = scheduler.submitFlow(spec, {agent});
    const auto claimed = scheduler.claim("runner-1", 1);
    ASSERT_EQ(1u, claimed.size());
    EXPECT_TRUE(scheduler.complete(claimed[0].id, "runner-1", true,
                                   "artifact://result", "").accepted);

    const auto stored = store->getFlow(flow.id);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(FlowStatus::Succeeded, stored->status);
}

} // namespace
} // namespace takt::agent

namespace takt::agent {
namespace {

TEST_F(SqliteStoreTest, ControllerRecoversFlowFromSqlite)
{
    auto store = std::make_shared<SqliteStateStore>(path_);
    ASSERT_TRUE(store->ok());

    takt::controller::Controller::Config config;
    config.port = 0;
    config.tickMs = 0;

    std::string flowId;
    {
        takt::controller::Controller controller(
            config, std::make_shared<ManualClock>(1000), store);
        controller.start();

        AgentSpec agent;
        agent.id = "agent-1";
        agent.runtime = "fake";
        agent.model = "model";

        FlowSpec spec;
        spec.name = "recover-me";
        spec.nodes.push_back(
            FlowNode{"node-1", "agent-1", {}, "fake://input", 0, 0});
        flowId = controller.scheduler().submitFlow(spec, {agent}).id;
        controller.stop();
    }

    {
        takt::controller::Controller controller(
            config, std::make_shared<ManualClock>(2000), store);
        controller.start();
        const auto flow = controller.scheduler().getFlow(flowId);
        ASSERT_TRUE(flow.has_value());
        EXPECT_EQ("recover-me", flow->spec.name);
        controller.stop();
    }
}

} // namespace
} // namespace takt::agent
