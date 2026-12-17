#include <gtest/gtest.h>

#include "takt/agent/scheduler.hpp"
#include "takt/agent/sqlite_store.hpp"
#include "takt/controller/controller.hpp"
#include <sqlite3.h>

#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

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
        flow.spec.nodes.push_back(FlowNode{"node-1", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});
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

    EXPECT_TRUE(store.tryMarkRunning("job-1", "runner-1", "lease-1", 1000, 100));
    EXPECT_FALSE(store.tryMarkRunning("job-1", "runner-2", "lease-2", 1000, 100));
    EXPECT_TRUE(store.tryHeartbeatJob("job-1", "runner-1", "lease-1", 1050, 100));
    EXPECT_TRUE(store.tryCompleteJob("job-1", "runner-1", "lease-1", true,
                                     "artifact://result", "", -1, {}, {}, {}, "", 0, "", 1100, Event{}, false));
    EXPECT_FALSE(store.tryCompleteJob("job-1", "runner-1", "lease-1", true,
                                      "artifact://again", "", -1, {}, {}, {}, "", 0, "", 1100, Event{}, false));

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

    EXPECT_TRUE(store.tryMarkRunning("job-1", "runner-1", "lease-1", 1000, 10));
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

TEST_F(SqliteStoreTest, FlowBundleRollsBackOnDuplicateJob)
{
    SqliteStateStore store(path_);
    ASSERT_TRUE(store.ok());

    Flow flow;
    flow.id = "flow-bundle";
    flow.spec.name = "bundle";
    flow.spec.nodes.push_back(FlowNode{"a", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});
    Job job = makeJob("job-duplicate", "flow-bundle");
    std::vector<Job> jobs = {job, job};
    Event event;
    event.id = "event-bundle";
    event.source = "test";
    event.type = "flow.submitted";
    event.flowId = "flow-bundle";

    EXPECT_THROW(
        store.createFlowBundle(flow, jobs, {event}, "bundle-key", "digest"),
        std::runtime_error);
    EXPECT_FALSE(store.getFlow("flow-bundle").has_value());
    EXPECT_TRUE(store.listJobs("flow-bundle").empty());
    EXPECT_FALSE(store.findFlowByIdempotencyKey("bundle-key").has_value());
}

TEST_F(SqliteStoreTest, TickReplaysCompletionAfterPartialWrite)
{
    auto store = std::make_shared<SqliteStateStore>(path_);
    ASSERT_TRUE(store->ok());
    auto registry = std::make_shared<AgentRegistry>();
    auto clock = std::make_shared<ManualClock>(1000);
    SchedulerConfig config;
    config.maxConcurrency = 2;
    config.leaseMs = 1000;
    Scheduler scheduler(store, registry, config, clock);

    AgentSpec agent;
    agent.id = "agent-1";
    agent.runtime = "fake";
    agent.model = "model";
    FlowSpec spec;
    spec.name = "replay";
    spec.nodes = {
        FlowNode{"root", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0},
        FlowNode{"child", "agent-1", {"root"}, "fake://input", {}, {}, {}, 0, 0}};
    const Flow flow = scheduler.submitFlow(spec, {agent});
    const auto claimed = scheduler.claim("runner-1", 1);
    ASSERT_EQ(1u, claimed.size());
    ASSERT_TRUE(store->tryCompleteJob(
        claimed[0].id, "runner-1", claimed[0].leaseId,
        true, "artifact://root", "", -1, {}, {}, {}, "", 0, "", 1000, Event{}, false));

    // Simulate a crash after the job write; startup recovery replays it.
    scheduler.recover();

    const auto jobs = store->listJobs(flow.id);
    ASSERT_EQ(2u, jobs.size());
    const auto child = std::find_if(
        jobs.begin(), jobs.end(),
        [](const Job& job) { return job.nodeId == "child"; });
    ASSERT_NE(jobs.end(), child);
    EXPECT_EQ(JobStatus::Queued, child->status);
    const auto stored = store->getFlow(flow.id);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(FlowStatus::Running, stored->status);
    const auto events = store->listEvents(flow.id, 0);
    bool succeededEvent = false;
    for (const Event& event : events)
        succeededEvent = succeededEvent || event.type == "job.succeeded";
    EXPECT_TRUE(succeededEvent);
}

TEST_F(SqliteStoreTest, TickTerminatesAnIncompleteFlow)
{
    auto store = std::make_shared<SqliteStateStore>(path_);
    ASSERT_TRUE(store->ok());
    auto registry = std::make_shared<AgentRegistry>();
    auto clock = std::make_shared<ManualClock>(1000);
    SchedulerConfig config;
    Scheduler scheduler(store, registry, config, clock);

    Flow flow;
    flow.id = "flow-incomplete";
    flow.spec.name = "incomplete";
    flow.spec.nodes.push_back(FlowNode{"only", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});
    flow.status = FlowStatus::Queued;
    flow.createdAtMs = 1000;
    flow.updatedAtMs = 1000;
    store->createFlow(flow);

    scheduler.tick();

    const auto stored = store->getFlow(flow.id);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(FlowStatus::Failed, stored->status);
    EXPECT_FALSE(store->listEvents(flow.id, 0).empty());
}

TEST_F(SqliteStoreTest, TickReplaysRetryAfterPartialCompletion)
{
    auto store = std::make_shared<SqliteStateStore>(path_);
    ASSERT_TRUE(store->ok());
    auto registry = std::make_shared<AgentRegistry>();
    auto clock = std::make_shared<ManualClock>(1000);
    SchedulerConfig config;
    config.maxAttempts = 3;
    config.retryBackoffMs = 10;
    Scheduler scheduler(store, registry, config, clock);

    AgentSpec agent;
    agent.id = "agent-1";
    agent.runtime = "fake";
    agent.model = "model";
    FlowSpec spec;
    spec.name = "retry-replay";
    spec.nodes = {FlowNode{"only", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0}};
    const Flow flow = scheduler.submitFlow(spec, {agent});
    const auto claimed = scheduler.claim("runner-1", 1);
    ASSERT_EQ(1u, claimed.size());

    Job failed = claimed[0];
    failed.status = JobStatus::Failed;
    failed.error = "transient";
    failed.leaseOwner.clear();
    failed.leaseId.clear();
    failed.leaseExpiresAtMs = 0;
    failed.finishedAtMs = 1000;
    failed.updatedAtMs = 1000;
    store->updateJob(failed);

    scheduler.tick();

    const auto jobs = store->listJobs(flow.id);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(JobStatus::Queued, jobs[0].status);
    EXPECT_EQ(1, jobs[0].attempts);
    EXPECT_GE(jobs[0].availableAtMs, 1000);
}

TEST_F(SqliteStoreTest, TickCancelsJobsLeftByAnIncompleteFlow)
{
    auto store = std::make_shared<SqliteStateStore>(path_);
    ASSERT_TRUE(store->ok());
    auto registry = std::make_shared<AgentRegistry>();
    auto clock = std::make_shared<ManualClock>(1000);
    Scheduler scheduler(store, registry, SchedulerConfig(), clock);

    Flow flow;
    flow.id = "flow-incomplete-jobs";
    flow.spec.name = "incomplete-jobs";
    flow.spec.nodes = {
        FlowNode{"a", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0},
        FlowNode{"b", "agent-1", {"a"}, "fake://input", {}, {}, {}, 0, 0}};
    flow.status = FlowStatus::Queued;
    flow.createdAtMs = 1000;
    flow.updatedAtMs = 1000;
    store->createFlow(flow);
    Job job = makeJob("job-left", flow.id);
    job.nodeId = "a";
    store->createJob(job);

    scheduler.tick();

    const auto jobs = store->listJobs(flow.id);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(JobStatus::Canceled, jobs[0].status);
    EXPECT_EQ("incomplete flow", jobs[0].error);
    EXPECT_EQ(FlowStatus::Failed, store->getFlow(flow.id)->status);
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
    spec.nodes.push_back(FlowNode{"node-1", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});

    const Flow flow = scheduler.submitFlow(spec, {agent});
    const auto claimed = scheduler.claim("runner-1", 1);
    ASSERT_EQ(1u, claimed.size());
    EXPECT_TRUE(scheduler.complete(
        claimed[0].id, "runner-1", claimed[0].leaseId,
        true, "artifact://result", "").accepted);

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
            FlowNode{"node-1", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});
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

namespace takt::agent {
namespace {

TEST_F(SqliteStoreTest, IdempotencyDigestIsPersisted)
{
    Flow flow;
    flow.id = "flow-1";
    flow.spec.name = "digest";
    flow.spec.nodes.push_back(
        FlowNode{"node-1", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});
    {
        SqliteStateStore store(path_);
        ASSERT_TRUE(store.ok());
        store.createFlowBundle(
            flow, {makeJob("job-1")}, {}, "key-1", "digest-1");
    }
    SqliteStateStore reopened(path_);
    Flow loaded;
    std::string digest;
    ASSERT_TRUE(reopened.findFlowRequest("key-1", loaded, digest));
    EXPECT_EQ("flow-1", loaded.id);
    EXPECT_EQ("digest-1", digest);
}

} // namespace

TEST_F(SqliteStoreTest, StatusQueriesUseIndexesInsteadOfFullScans)
{
    {
        SqliteStateStore store(path_);
        ASSERT_TRUE(store.ok());
        Flow flow;
        flow.id = "flow-1";
        flow.spec.name = "index";
        flow.spec.nodes.push_back(
            FlowNode{"node-1", "agent-1", {}, "fake://input", {}, {}, {}, 0, 0});
        store.createFlow(flow);
        store.createJob(makeJob("job-1"));
    }
    sqlite3* db = nullptr;
    ASSERT_EQ(SQLITE_OK, sqlite3_open(path_.c_str(), &db));
    const char* queries[] = {
        "EXPLAIN QUERY PLAN SELECT job_json FROM job WHERE status='running'",
        "EXPLAIN QUERY PLAN SELECT job_json FROM job WHERE status='failed'",
        "EXPLAIN QUERY PLAN SELECT job_json FROM job WHERE status='queued' AND available_at_ms <= 100",
        "EXPLAIN QUERY PLAN SELECT flow_json FROM flow WHERE status IN ('queued','running')",
    };
    for (const char* sql : queries) {
        sqlite3_stmt* stmt = nullptr;
        ASSERT_EQ(SQLITE_OK, sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr));
        bool usedIndex = false;
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            const unsigned char* detail = sqlite3_column_text(stmt, 3);
            if (detail && std::string(reinterpret_cast<const char*>(detail))
                              .find("USING INDEX") != std::string::npos)
                usedIndex = true;
        }
        sqlite3_finalize(stmt);
        EXPECT_TRUE(usedIndex) << sql;
    }
    sqlite3_close(db);
}
} // namespace takt::agent
