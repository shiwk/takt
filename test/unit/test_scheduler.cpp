#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <stdexcept>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "takt/agent/scheduler.hpp"

namespace {

using namespace takt::agent;

AgentSpec makeAgent(const std::string& id,
                    const std::string& runtime = "fake",
                    const std::string& model = "model")
{
    AgentSpec spec;
    spec.id = id;
    spec.runtime = runtime;
    spec.model = model;
    return spec;
}

FlowNode makeNode(const std::string& id,
                  const std::string& agentId,
                  std::vector<std::string> dependsOn = {},
                  const std::string& inputUri = "fake://ok",
                  int priority = 0)
{
    FlowNode node;
    node.id = id;
    node.agentId = agentId;
    node.dependsOn = std::move(dependsOn);
    node.inputUri = inputUri;
    node.priority = priority;
    return node;
}

SchedulerConfig defaultConfig()
{
    SchedulerConfig config;
    config.maxConcurrency = 4;
    config.leaseMs = 1000;
    config.maxAttempts = 2;
    config.retryBackoffMs = 100;
    config.maxBackoffMs = 1000;
    return config;
}

struct Fixture {
    std::shared_ptr<ManualClock> clock = std::make_shared<ManualClock>(1700000000000LL);
    std::shared_ptr<InMemoryStore> store = std::make_shared<InMemoryStore>();
    std::shared_ptr<AgentRegistry> registry = std::make_shared<AgentRegistry>();
    SchedulerConfig config;
    std::unique_ptr<Scheduler> scheduler;

    explicit Fixture(SchedulerConfig schedulerConfig = defaultConfig())
        : config(std::move(schedulerConfig))
    {
        scheduler = std::make_unique<Scheduler>(store, registry, config, clock);
    }

    Flow submit(const FlowSpec& spec,
                const std::vector<AgentSpec>& agents,
                const std::string& key = {})
    {
        return scheduler->submitFlow(spec, agents, key);
    }

    std::vector<Job> claim(const std::string& runner, int slots = 1)
    {
        return scheduler->claim(runner, slots);
    }

    void complete(const Job& job,
                  bool success,
                  const std::string& runner = "runner",
                  const std::string& error = "boom")
    {
        const CompleteResult result = scheduler->complete(
            job.id, runner, job.leaseId, success,
            success ? "artifact://result" : std::string{}, error);
        ASSERT_TRUE(result.accepted) << result.reason;
    }
};

std::optional<Job> findByNode(const std::vector<Job>& jobs, const std::string& nodeId)
{
    for (const Job& job : jobs) {
        if (job.nodeId == nodeId)
            return job;
    }
    return std::nullopt;
}

std::size_t countEvents(const std::vector<Event>& events, const std::string& type)
{
    std::size_t count = 0;
    for (const Event& event : events) {
        if (event.type == type)
            ++count;
    }
    return count;
}

FlowSpec twoNodeFlow()
{
    FlowSpec spec;
    spec.name = "two-node";
    spec.nodes.push_back(makeNode("root", "worker"));
    spec.nodes.push_back(makeNode("child", "worker", {"root"}));
    return spec;
}

} // namespace

TEST(SchedulerTest, SubmitQueuesRootsAndBlocksDependents)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});

    const auto jobs = fixture.scheduler->listJobs(flow.id);
    ASSERT_EQ(2u, jobs.size());

    const auto root = findByNode(jobs, "root");
    const auto child = findByNode(jobs, "child");
    ASSERT_TRUE(root.has_value());
    ASSERT_TRUE(child.has_value());
    EXPECT_EQ(JobStatus::Queued, root->status);
    EXPECT_EQ(JobStatus::Blocked, child->status);
    EXPECT_EQ(FlowStatus::Queued, flow.status);

    const auto events = fixture.scheduler->listEvents(flow.id);
    EXPECT_EQ(1u, countEvents(events, "flow.submitted"));
    EXPECT_EQ(1u, countEvents(events, "job.queued"));
}

TEST(SchedulerTest, ClaimingAJobMovesTheFlowToRunning)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});

    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ(FlowStatus::Running, fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, SuccessfulCompletionPromotesDependents)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});

    auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("root", claimed[0].nodeId);
    fixture.complete(claimed[0], true);

    auto jobs = fixture.scheduler->listJobs(flow.id);
    ASSERT_TRUE(findByNode(jobs, "child").has_value());
    EXPECT_EQ(JobStatus::Queued, findByNode(jobs, "child")->status);

    claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("child", claimed[0].nodeId);
    fixture.complete(claimed[0], true);

    jobs = fixture.scheduler->listJobs(flow.id);
    EXPECT_EQ(JobStatus::Succeeded, findByNode(jobs, "root")->status);
    EXPECT_EQ(JobStatus::Succeeded, findByNode(jobs, "child")->status);
    EXPECT_EQ(FlowStatus::Succeeded, fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, GlobalConcurrencyCapIsEnforced)
{
    SchedulerConfig config = defaultConfig();
    config.maxConcurrency = 1;
    Fixture capped(config);

    FlowSpec spec;
    spec.name = "parallel";
    spec.nodes.push_back(makeNode("one", "worker"));
    spec.nodes.push_back(makeNode("two", "worker"));
    const Flow flow = capped.submit(spec, {makeAgent("worker")});

    const auto first = capped.claim("runner", 10);
    ASSERT_EQ(1u, first.size());

    auto jobs = capped.scheduler->listJobs(flow.id);
    int running = 0;
    int queued = 0;
    for (const Job& job : jobs) {
        if (job.status == JobStatus::Running)
            ++running;
        if (job.status == JobStatus::Queued)
            ++queued;
    }
    EXPECT_EQ(1, running);
    EXPECT_EQ(1, queued);

    capped.complete(first[0], true);
    const auto second = capped.claim("runner", 10);
    ASSERT_EQ(1u, second.size());
    EXPECT_NE(first[0].id, second[0].id);
}

TEST(SchedulerTest, PerRuntimeCapIsEnforced)
{
    SchedulerConfig config = defaultConfig();
    config.maxConcurrency = 10;
    config.runtimeCaps["fast"] = 1;
    Fixture fixture(config);

    FlowSpec spec;
    spec.name = "runtime-caps";
    spec.nodes.push_back(makeNode("fast-one", "fast-agent"));
    spec.nodes.push_back(makeNode("fast-two", "fast-agent"));
    spec.nodes.push_back(makeNode("slow-one", "slow-agent"));

    const Flow flow = fixture.submit(
        spec, {makeAgent("fast-agent", "fast"), makeAgent("slow-agent", "slow")});

    const auto claimed = fixture.claim("runner", 10);
    ASSERT_EQ(2u, claimed.size());

    int fast = 0;
    int slow = 0;
    for (const Job& job : claimed) {
        if (job.runtime == "fast")
            ++fast;
        if (job.runtime == "slow")
            ++slow;
    }
    EXPECT_EQ(1, fast);
    EXPECT_EQ(1, slow);

    const auto jobs = fixture.scheduler->listJobs(flow.id);
    int queuedFast = 0;
    for (const Job& job : jobs) {
        if (job.runtime == "fast" && job.status == JobStatus::Queued)
            ++queuedFast;
    }
    EXPECT_EQ(1, queuedFast);
}

TEST(SchedulerTest, PerModelCapIsEnforced)
{
    SchedulerConfig config = defaultConfig();
    config.maxConcurrency = 10;
    config.modelCaps["m1"] = 1;
    Fixture fixture(config);

    FlowSpec spec;
    spec.name = "model-caps";
    spec.nodes.push_back(makeNode("m1-one", "m1-agent"));
    spec.nodes.push_back(makeNode("m1-two", "m1-agent"));
    spec.nodes.push_back(makeNode("m2-one", "m2-agent"));

    fixture.submit(spec,
                   {makeAgent("m1-agent", "fake", "m1"),
                    makeAgent("m2-agent", "fake", "m2")});

    const auto claimed = fixture.claim("runner", 10);
    ASSERT_EQ(2u, claimed.size());

    int m1 = 0;
    int m2 = 0;
    for (const Job& job : claimed) {
        if (job.model == "m1")
            ++m1;
        if (job.model == "m2")
            ++m2;
    }
    EXPECT_EQ(1, m1);
    EXPECT_EQ(1, m2);
}

TEST(SchedulerTest, PerFlowCapIsEnforcedAcrossFlows)
{
    SchedulerConfig config = defaultConfig();
    config.maxConcurrency = 10;
    Fixture fixture(config);

    FlowSpec firstSpec;
    firstSpec.name = "first";
    firstSpec.maxConcurrency = 1;
    firstSpec.nodes.push_back(makeNode("a1", "worker"));
    firstSpec.nodes.push_back(makeNode("a2", "worker"));

    FlowSpec secondSpec;
    secondSpec.name = "second";
    secondSpec.maxConcurrency = 1;
    secondSpec.nodes.push_back(makeNode("b1", "worker"));
    secondSpec.nodes.push_back(makeNode("b2", "worker"));

    const Flow first = fixture.submit(firstSpec, {makeAgent("worker")});
    const Flow second = fixture.submit(secondSpec, {makeAgent("worker")});

    const auto claimed = fixture.claim("runner", 10);
    ASSERT_EQ(2u, claimed.size());

    int firstCount = 0;
    int secondCount = 0;
    for (const Job& job : claimed) {
        if (job.flowId == first.id)
            ++firstCount;
        if (job.flowId == second.id)
            ++secondCount;
    }
    EXPECT_EQ(1, firstCount);
    EXPECT_EQ(1, secondCount);
}

TEST(SchedulerTest, HigherPriorityIsClaimedFirst)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "priority";
    spec.nodes.push_back(makeNode("low", "worker", {}, "fake://ok", 0));
    spec.nodes.push_back(makeNode("high", "worker", {}, "fake://ok", 10));

    const Flow flow = fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner", 1);
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("high", claimed[0].nodeId);
}

TEST(SchedulerTest, FailureRetriesAfterBackoff)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "retry";
    spec.nodes.push_back(makeNode("only", "worker"));
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    const auto first = fixture.claim("runner");
    ASSERT_EQ(1u, first.size());
    fixture.complete(first[0], false);

    auto jobs = fixture.scheduler->listJobs(flow.id);
    ASSERT_EQ(JobStatus::Queued, jobs[0].status);
    EXPECT_EQ(1, jobs[0].attempts);
    EXPECT_EQ(fixture.clock->nowMs() + 100, jobs[0].availableAtMs);

    EXPECT_TRUE(fixture.claim("runner").empty());
    fixture.clock->advance(99);
    EXPECT_TRUE(fixture.claim("runner").empty());
    fixture.clock->advance(1);

    const auto second = fixture.claim("runner");
    ASSERT_EQ(1u, second.size());
    EXPECT_EQ(2, second[0].attempts);
    fixture.complete(second[0], true);

    jobs = fixture.scheduler->listJobs(flow.id);
    EXPECT_EQ(JobStatus::Succeeded, jobs[0].status);
    EXPECT_EQ(FlowStatus::Succeeded, fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, ExhaustedRetriesFailTheFlowAndCancelDependents)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});

    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    // The default budget in this fixture is 2; fail both attempts.
    fixture.complete(claimed[0], false);
    fixture.clock->advance(100);
    const auto retried = fixture.claim("runner");
    ASSERT_EQ(1u, retried.size());
    fixture.complete(retried[0], false);

    const auto jobs = fixture.scheduler->listJobs(flow.id);
    EXPECT_EQ(JobStatus::Failed, findByNode(jobs, "root")->status);
    EXPECT_EQ(JobStatus::Canceled, findByNode(jobs, "child")->status);
    EXPECT_EQ(FlowStatus::Failed, fixture.scheduler->getFlow(flow.id)->status);
    EXPECT_TRUE(fixture.claim("runner").empty());

    const auto events = fixture.scheduler->listEvents(flow.id);
    EXPECT_EQ(1u, countEvents(events, "job.failed"));
    EXPECT_EQ(1u, countEvents(events, "job.canceled"));
    EXPECT_EQ(1u, countEvents(events, "flow.failed"));
}

TEST(SchedulerTest, ExpiredLeaseIsReclaimedAndCanBeCompletedByANewRunner)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "lease-retry";
    spec.nodes.push_back(makeNode("only", "worker"));
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    const auto first = fixture.claim("runner-a");
    ASSERT_EQ(1u, first.size());

    fixture.clock->advance(1001);
    fixture.scheduler->tick();

    auto jobs = fixture.scheduler->listJobs(flow.id);
    const auto root = findByNode(jobs, "only");
    ASSERT_TRUE(root.has_value());
    EXPECT_EQ(JobStatus::Queued, root->status);
    EXPECT_EQ(1, root->attempts);
    EXPECT_TRUE(root->leaseOwner.empty());

    const auto second = fixture.claim("runner-b");
    ASSERT_EQ(1u, second.size());
    EXPECT_EQ(first[0].id, second[0].id);

    const auto stale = fixture.scheduler->complete(
        first[0].id, "runner-a", first[0].leaseId, true,
        "artifact://stale", {});
    EXPECT_FALSE(stale.accepted);

    fixture.complete(second[0], true, "runner-b");
    jobs = fixture.scheduler->listJobs(flow.id);
    EXPECT_EQ(JobStatus::Succeeded, findByNode(jobs, "only")->status);
    EXPECT_EQ(FlowStatus::Succeeded, fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, OldLeaseCannotCompleteAfterReclaim)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "attempt-fence";
    spec.nodes.push_back(makeNode("only", "worker"));
    fixture.submit(spec, {makeAgent("worker")});

    const auto first = fixture.claim("runner");
    ASSERT_EQ(1u, first.size());
    fixture.clock->advance(1001);
    fixture.scheduler->tick();

    const auto second = fixture.claim("runner");
    ASSERT_EQ(1u, second.size());
    ASSERT_NE(first[0].leaseId, second[0].leaseId);

    const auto stale = fixture.scheduler->complete(
        first[0].id, "runner", first[0].leaseId, true,
        "artifact://stale", {});
    EXPECT_FALSE(stale.accepted);

    fixture.complete(second[0], true, "runner");
}

TEST(SchedulerTest, ExpiredLeaseWithoutRetriesFailsTheJob)
{
    SchedulerConfig config = defaultConfig();
    config.maxAttempts = 1;
    Fixture fixture(config);

    FlowSpec spec;
    spec.name = "lease-failure";
    spec.nodes.push_back(makeNode("only", "worker"));
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    fixture.clock->advance(1001);
    fixture.scheduler->tick();

    const auto jobs = fixture.scheduler->listJobs(flow.id);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ(JobStatus::Failed, jobs[0].status);
    EXPECT_EQ("lease expired", jobs[0].error);
    EXPECT_EQ(FlowStatus::Failed, fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, DuplicateCompletionIsRejected)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    fixture.complete(claimed[0], true);
    const auto duplicate = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://again", {});
    EXPECT_FALSE(duplicate.accepted);
    EXPECT_EQ(FlowStatus::Running, fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, ClaimMatchesRegisteredRuntime)
{
    Fixture fixture;
    RunnerInfo fakeRunner;
    fakeRunner.id = "fake-runner";
    fakeRunner.runtime = "fake";
    fixture.store->upsertRunner(fakeRunner);
    RunnerInfo capsuleRunner;
    capsuleRunner.id = "capsule-runner";
    capsuleRunner.runtime = "capsule";
    fixture.store->upsertRunner(capsuleRunner);

    FlowSpec spec;
    spec.name = "capabilities";
    spec.nodes = {
        makeNode("fake-node", "fake-agent"),
        makeNode("capsule-node", "capsule-agent"),
    };
    const Flow flow = fixture.submit(
        spec, {makeAgent("fake-agent", "fake"),
               makeAgent("capsule-agent", "capsule")});

    const auto fakeJobs = fixture.claim("fake-runner", 5);
    ASSERT_EQ(1u, fakeJobs.size());
    EXPECT_EQ("fake-node", fakeJobs[0].nodeId);

    auto jobs = fixture.scheduler->listJobs(flow.id);
    const auto capsuleJob = findByNode(jobs, "capsule-node");
    ASSERT_TRUE(capsuleJob.has_value());
    EXPECT_EQ(JobStatus::Queued, capsuleJob->status);
    EXPECT_EQ(0, capsuleJob->attempts);

    const auto capsuleJobs = fixture.claim("capsule-runner", 5);
    ASSERT_EQ(1u, capsuleJobs.size());
    EXPECT_EQ("capsule-node", capsuleJobs[0].nodeId);
}

TEST(SchedulerTest, CompletionReceiptIsIdempotent)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "receipt";
    spec.nodes.push_back(makeNode("only", "worker"));
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    const auto first = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://result", "");
    ASSERT_TRUE(first.accepted) << first.reason;
    const auto eventsBefore = fixture.scheduler->listEvents(flow.id);
    const auto replay = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://result", "");
    EXPECT_TRUE(replay.accepted) << replay.reason;
    const auto eventsAfter = fixture.scheduler->listEvents(flow.id);
    EXPECT_EQ(eventsBefore.size(), eventsAfter.size());

    const auto conflict = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://different", "");
    EXPECT_FALSE(conflict.accepted);
}

TEST(SchedulerTest, IdempotencyKeyReturnsTheOriginalFlow)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "idempotent";
    spec.nodes.push_back(makeNode("only", "worker"));

    const Flow first = fixture.submit(spec, {makeAgent("worker")}, "client-key");
    const Flow second = fixture.submit(spec, {makeAgent("worker")}, "client-key");

    EXPECT_EQ(first.id, second.id);
    EXPECT_EQ(1u, fixture.scheduler->listJobs(first.id).size());
}

TEST(SchedulerTest, CancelStopsJobsAndRejectsLateCompletion)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    EXPECT_TRUE(fixture.scheduler->cancelFlow(flow.id));

    const auto jobs = fixture.scheduler->listJobs(flow.id);
    for (const Job& job : jobs)
        EXPECT_EQ(JobStatus::Canceled, job.status);
    EXPECT_EQ(FlowStatus::Canceled, fixture.scheduler->getFlow(flow.id)->status);

    const auto late = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://late", {});
    EXPECT_FALSE(late.accepted);
    EXPECT_TRUE(fixture.claim("runner").empty());
    EXPECT_FALSE(fixture.scheduler->cancelFlow(flow.id));
}

TEST(SchedulerTest, EventCursorResumesAfterASequence)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});

    const auto initial = fixture.scheduler->listEvents(flow.id);
    ASSERT_FALSE(initial.empty());
    const std::uint64_t cursor = initial.back().seq;
    EXPECT_TRUE(fixture.scheduler->listEvents(flow.id, cursor).empty());

    EXPECT_TRUE(fixture.scheduler->cancelFlow(flow.id));
    const auto after = fixture.scheduler->listEvents(flow.id, cursor);
    ASSERT_FALSE(after.empty());
    EXPECT_NE(std::string::npos, after.front().type.find("canceled"));
    EXPECT_EQ(1u, countEvents(after, "flow.canceled"));
}
TEST(SchedulerTest, SubmitCopiesAgentSpecPolicyToJob)
{
    Fixture fixture;
    AgentSpec agent = makeAgent("worker");
    agent.promptRef = "file:///prompts/worker.md";
    agent.policy.sandbox = "read-only";
    agent.policy.network = "proxy";
    agent.policy.tools = {"Read"};
    agent.policy.maxTurns = 5;
    agent.policy.wallSeconds = 45;
    agent.policy.maxChildren = 2;
    agent.policy.maxDepth = 2;

    FlowSpec spec;
    spec.name = "policy-flow";
    spec.nodes.push_back(makeNode("root", "worker"));

    const Flow flow = fixture.submit(spec, {agent});
    const auto jobs = fixture.scheduler->listJobs(flow.id);
    ASSERT_EQ(1u, jobs.size());
    EXPECT_EQ("file:///prompts/worker.md", jobs[0].promptRef);
    EXPECT_EQ("read-only", jobs[0].policy.sandbox);
    EXPECT_EQ("proxy", jobs[0].policy.network);
    ASSERT_EQ(1u, jobs[0].policy.tools.size());
    EXPECT_EQ("Read", jobs[0].policy.tools[0]);
    EXPECT_EQ(5, jobs[0].policy.maxTurns);
    EXPECT_EQ(45, jobs[0].policy.wallSeconds);
    EXPECT_EQ(2, jobs[0].policy.maxChildren);
    EXPECT_EQ(2, jobs[0].policy.maxDepth);
}

TEST(SchedulerTest, ResolvesNamedInputsFromAdoptedPredecessorOutput)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "document-validation";

    FlowNode extract;
    extract.id = "extract";
    extract.agentId = "worker";
    extract.inputUri = "fake://ok";
    extract.outputs = {"fields"};

    FlowNode validate;
    validate.id = "validate";
    validate.agentId = "worker";
    validate.dependsOn = {"extract"};
    validate.inputs["fields"] = FlowInputRef{"", "extract", "fields"};
    validate.outputs = {"validation"};

    spec.nodes = {extract, validate};
    spec.outputs["final"] = FlowOutputRef{"validate", "validation"};

    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("extract", claimed[0].nodeId);
    EXPECT_EQ("fake://ok", claimed[0].inputs.at("input"));

    const CompleteResult first = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://jobs/extract/result", "");
    ASSERT_TRUE(first.accepted) << first.reason;

    const auto afterFirst = fixture.scheduler->listJobs(flow.id);
    const auto extractJob = findByNode(afterFirst, "extract");
    ASSERT_TRUE(extractJob.has_value());
    EXPECT_EQ("artifact://jobs/extract/result", extractJob->outputs.at("fields"));

    claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("validate", claimed[0].nodeId);
    ASSERT_EQ(1u, claimed[0].inputs.size());
    EXPECT_EQ("artifact://jobs/extract/result",
              claimed[0].inputs.at("fields"));

    const CompleteResult second = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://jobs/validate/result", "");
    ASSERT_TRUE(second.accepted) << second.reason;

    const auto finalJobs = fixture.scheduler->listJobs(flow.id);
    const auto validateJob = findByNode(finalJobs, "validate");
    ASSERT_TRUE(validateJob.has_value());
    EXPECT_EQ("artifact://jobs/validate/result",
              validateJob->outputs.at("validation"));
    EXPECT_EQ(FlowStatus::Succeeded,
              fixture.scheduler->getFlow(flow.id)->status);
}

TEST(SchedulerTest, BackfillsAdoptedOutputsForALegacyCompletion)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "legacy-output";

    FlowNode root;
    root.id = "root";
    root.agentId = "worker";
    root.outputs = {"fields"};

    FlowNode child;
    child.id = "child";
    child.agentId = "worker";
    child.dependsOn = {"root"};
    child.inputs["fields"] = FlowInputRef{"", "root", "fields"};

    spec.nodes = {root, child};
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    // A writer that predates named outputs records success without an output
    // map. Reconcile adopts its result URI under the declared names.
    ASSERT_TRUE(fixture.store->tryCompleteJob(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://jobs/root/result", "", -1, {}, {}, {}, "", 0, "", 1700000000100, Event{}, false));
    fixture.scheduler->recover();

    const auto jobs = fixture.scheduler->listJobs(flow.id);
    const auto rootJob = findByNode(jobs, "root");
    ASSERT_TRUE(rootJob.has_value());
    EXPECT_EQ("artifact://jobs/root/result", rootJob->outputs.at("fields"));

    claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("child", claimed[0].nodeId);
    EXPECT_EQ("artifact://jobs/root/result", claimed[0].inputs.at("fields"));
}

TEST(SchedulerTest, RecoveryDoesNotInventMissingHistoricalMultiOutputs)
{
    auto runCase = [](const std::map<std::string, std::string>& initialOutputs,
                      const bool clearDeclared) {
        Fixture fixture;
        FlowSpec spec;
        spec.name = "historical-multi";
        FlowNode root;
        root.id = "root";
        root.agentId = "worker";
        root.outputs = {"fields", "warnings"};
        spec.nodes = {root};
        const Flow flow = fixture.submit(spec, {makeAgent("worker")});
        auto claimed = fixture.claim("runner");
        EXPECT_EQ(1u, claimed.size());
        if (claimed.size() != 1)
            throw std::runtime_error("root was not claimed");
        EXPECT_TRUE(fixture.store->tryCompleteJob(
            claimed[0].id, "runner", claimed[0].leaseId, true,
            "artifact://whole", "hash-whole", 3,
            initialOutputs, {}, {}, "digest", 0, "", 1700000000100,
            Event{}, false));
        auto job = fixture.store->getJob(claimed[0].id);
        EXPECT_TRUE(job.has_value());
        if (!job)
            throw std::runtime_error("job missing");
        if (clearDeclared) {
            job->declaredOutputs.clear();
            fixture.store->updateJob(*job);
        }
        fixture.scheduler->recover();
        const auto after = fixture.scheduler->getFlow(flow.id);
        EXPECT_TRUE(after.has_value());
        const auto jobs = fixture.scheduler->listJobs(flow.id);
        return jobs.front();
    };

    // Whole-result-only historical multi-output job: no names are invented.
    {
        const auto job = runCase({}, true);
        EXPECT_TRUE(job.outputs.empty());
        EXPECT_EQ("artifact://whole", job.resultUri);
        EXPECT_EQ(3, job.resultSize);
    }
    // Partial manifest keeps only the recorded name; missing warnings stays
    // pending (no derivation from artifact://whole).
    {
        const auto job = runCase({{"fields", "artifact://fields"}}, true);
        ASSERT_EQ(1u, job.outputs.size());
        EXPECT_EQ("artifact://fields", job.outputs.at("fields"));
        EXPECT_FALSE(job.outputs.count("warnings"));
    }
    // Complete manifest is preserved untouched.
    {
        const auto job = runCase(
            {{"fields", "artifact://fields"}, {"warnings", "artifact://warnings"}},
            false);
        EXPECT_EQ("artifact://fields", job.outputs.at("fields"));
        EXPECT_EQ("artifact://warnings", job.outputs.at("warnings"));
    }
}

TEST(SchedulerTest, LeavesADependentUnclaimedWhileItsInputIsMissing)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "missing-output";

    FlowNode root;
    root.id = "root";
    root.agentId = "worker";
    root.outputs = {"fields"};

    FlowNode child;
    child.id = "child";
    child.agentId = "worker";
    child.dependsOn = {"root"};
    child.inputs["fields"] = FlowInputRef{"", "root", "fields"};

    spec.nodes = {root, child};
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    // Corrupted state: success without a result URI and without outputs.
    ASSERT_TRUE(fixture.store->tryCompleteJob(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "", "", -1, {}, {}, {}, "", 0, "", 1700000000100, Event{}, false));
    fixture.scheduler->tick();

    EXPECT_TRUE(fixture.claim("runner").empty());
    const auto jobs = fixture.scheduler->listJobs(flow.id);
    const auto childJob = findByNode(jobs, "child");
    ASSERT_TRUE(childJob.has_value());
    EXPECT_EQ(JobStatus::Queued, childJob->status);
}

TEST(SchedulerTest, RejectsSuccessWithoutDeclaredOutputs)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "declared-output";

    FlowNode root;
    root.id = "root";
    root.agentId = "worker";
    root.outputs = {"fields"};
    spec.nodes = {root};

    fixture.submit(spec, {makeAgent("worker")});
    auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    const CompleteResult result = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "");
    EXPECT_FALSE(result.accepted);
    EXPECT_NE(std::string::npos, result.reason.find("result_uri"));
}

TEST(SchedulerTest, RunnerWithoutRequiredCapabilityCannotClaim)
{
    Fixture fixture;
    fixture.store->upsertRunner(
        {"plain-runner", 1, "fake", 1, {"task-envelope.v1"}, 0});

    FlowSpec spec;
    spec.name = "capability-gated";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.requiredCapabilities = {"gpu"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    EXPECT_TRUE(fixture.claim("plain-runner").empty());

    fixture.store->upsertRunner(
        {"plain-runner", 1, "fake", 1, {"task-envelope.v1", "gpu"}, 0});
    const auto claimed = fixture.claim("plain-runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("root", claimed[0].nodeId);
}

TEST(SchedulerTest, LegacyInputUriBecomesTheDefaultInput)
{
    Fixture fixture;
    const Flow flow = fixture.submit(twoNodeFlow(), {makeAgent("worker")});

    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("fake://ok", claimed[0].inputs.at("input"));
    EXPECT_TRUE(claimed[0].outputs.empty());
    EXPECT_TRUE(claimed[0].requiredCapabilities.empty());
    const auto root = findByNode(fixture.scheduler->listJobs(flow.id), "root");
    ASSERT_TRUE(root.has_value());
    EXPECT_EQ(JobStatus::Running, root->status);
}

TEST(SchedulerTest, OldProtocolRunnerCannotClaimEnvelopeTasks)
{
    Fixture fixture;
    fixture.store->upsertRunner(
        {"old-runner", 1, "fake", 0, {"task-envelope.v1"}, 0});

    FlowSpec spec;
    spec.name = "envelope-gated";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.requiredCapabilities = {"task-envelope.v1"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    EXPECT_TRUE(fixture.claim("old-runner").empty());

    fixture.store->upsertRunner(
        {"old-runner", 1, "fake", 1, {"task-envelope.v1"}, 0});
    ASSERT_EQ(1u, fixture.claim("old-runner").size());
}

TEST(SchedulerTest, IdempotencyKeyRejectsADifferentRequest)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "idempotent";
    spec.nodes.push_back(makeNode("root", "worker"));

    const Flow first = fixture.submit(spec, {makeAgent("worker")}, "business-key");
    const Flow repeated = fixture.submit(spec, {makeAgent("worker")}, "business-key");
    EXPECT_EQ(first.id, repeated.id);

    FlowSpec changed = spec;
    changed.name = "different";
    EXPECT_THROW(
        fixture.submit(changed, {makeAgent("worker")}, "business-key"),
        std::invalid_argument);
}

TEST(SchedulerTest, ResolvesStaticAndAdoptedInputHashes)
{
    Fixture fixture;
    fixture.scheduler->setArtifactDigestResolver(
        [](const std::string& uri, std::string& sha, std::int64_t& size) {
            if (uri != "artifact://inputs/source")
                return false;
            sha = "hash-source";
            size = 7;
            return true;
        });

    FlowSpec spec;
    spec.name = "hashes";

    FlowNode extract;
    extract.id = "extract";
    extract.agentId = "worker";
    extract.inputs["source"] = FlowInputRef{"artifact://inputs/source", "", "", ""};
    extract.outputs = {"fields"};

    FlowNode validate;
    validate.id = "validate";
    validate.agentId = "worker";
    validate.dependsOn = {"extract"};
    validate.inputs["fields"] = FlowInputRef{"", "extract", "fields", ""};

    spec.nodes = {extract, validate};
    const Flow flow = fixture.submit(spec, {makeAgent("worker")});

    auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("hash-source", claimed[0].inputHashes.at("source"));

    const CompleteResult completed = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://jobs/extract/result", "hash-fields", "");
    ASSERT_TRUE(completed.accepted) << completed.reason;

    claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ("hash-fields", claimed[0].inputHashes.at("fields"));
}

TEST(SchedulerTest, RejectsAnUnreadableStaticArtifact)
{
    Fixture fixture;
    fixture.scheduler->setArtifactDigestResolver(
        [](const std::string&, std::string&, std::int64_t&) { return false; });

    FlowSpec spec;
    spec.name = "missing-input";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.inputs["source"] = FlowInputRef{"artifact://inputs/missing", "", "", ""};
    spec.nodes = {node};

    EXPECT_THROW(fixture.submit(spec, {makeAgent("worker")}), std::invalid_argument);
}

TEST(SchedulerTest, AdoptsNamedCompletionArtifacts)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "named-outputs";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.outputs = {"fields", "meta"};
    spec.nodes = {node};

    const Flow flow = fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    std::map<std::string, CompletionOutput> outputs;
    outputs["fields"] = {"artifact://jobs/root/fields", "hash-fields", 10};
    outputs["meta"] = {"artifact://jobs/root/meta", "hash-meta", 5};
    const CompleteResult result = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "",
        outputs, "");
    ASSERT_TRUE(result.accepted) << result.reason;

    const auto job = findByNode(fixture.scheduler->listJobs(flow.id), "root");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ("artifact://jobs/root/fields", job->outputs.at("fields"));
    EXPECT_EQ("hash-meta", job->outputHashes.at("meta"));
}

TEST(SchedulerTest, RejectsMissingOrUndeclaredNamedOutputs)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "named-required";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.outputs = {"fields"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    std::map<std::string, CompletionOutput> missing;
    missing["other"] = {"artifact://jobs/root/other", "h", 1};
    const CompleteResult undeclared = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "",
        missing, "");
    EXPECT_FALSE(undeclared.accepted);
    EXPECT_NE(std::string::npos, undeclared.reason.find("undeclared"));

    std::map<std::string, CompletionOutput> incomplete;
    const CompleteResult missingDeclared = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "",
        incomplete, "");
    EXPECT_FALSE(missingDeclared.accepted);
}

TEST(SchedulerTest, EnforcesDeclaredIsolationPolicy)
{
    Fixture fixture;
    fixture.store->upsertRunner(
        {"restricted-runner", 1, "fake", 1,
         {"task-envelope.v1", "sandbox:read-only", "network:none"}, 0});

    AgentSpec agent = makeAgent("worker");
    agent.policy.sandbox = "workspace-write";
    agent.policy.network = "none";
    FlowSpec spec;
    spec.name = "policy";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    spec.nodes = {node};

    fixture.submit(spec, {agent});
    EXPECT_TRUE(fixture.claim("restricted-runner").empty());
    const auto waiting = fixture.scheduler->waitingJobs("restricted-runner");
    ASSERT_EQ(1u, waiting.size());
    EXPECT_NE(std::string::npos, waiting[0].reason.find("sandbox workspace-write"));

    fixture.store->upsertRunner(
        {"restricted-runner", 1, "fake", 1,
         {"task-envelope.v1", "sandbox:read-only", "sandbox:workspace-write",
          "network:none"}, 0});
    ASSERT_EQ(1u, fixture.claim("restricted-runner").size());
}

TEST(SchedulerTest, RejectsLegacyCompletionForMultipleDeclaredOutputs)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "split";
    FlowNode node;
    node.id = "split";
    node.agentId = "worker";
    node.outputs = {"alpha", "beta"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());
    EXPECT_EQ(2u, claimed[0].declaredOutputs.size());

    const CompleteResult legacy = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://jobs/split/result", "hash", "");
    EXPECT_FALSE(legacy.accepted);
    EXPECT_NE(std::string::npos, legacy.reason.find("named outputs"));

    std::map<std::string, CompletionOutput> outputs;
    outputs["alpha"] = {"artifact://jobs/split/alpha", "hash-a", 2};
    outputs["beta"] = {"artifact://jobs/split/beta", "hash-b", 2};
    const CompleteResult named = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "", outputs, "");
    ASSERT_TRUE(named.accepted) << named.reason;
}

TEST(SchedulerTest, ReplayingChangedNamedOutputReturnsConflict)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "single-named";
    FlowNode node;
    node.id = "single";
    node.agentId = "worker";
    node.outputs = {"report"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    std::map<std::string, CompletionOutput> first;
    first["report"] = {"artifact://jobs/single/a", "hash-a", 10};
    ASSERT_TRUE(fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "", first, "").accepted);

    const CompleteResult same = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "", first, "");
    EXPECT_TRUE(same.accepted);

    std::map<std::string, CompletionOutput> changed;
    changed["report"] = {"artifact://jobs/single/b", "hash-b", 12};
    const CompleteResult conflict = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true, "", "", changed, "");
    EXPECT_FALSE(conflict.accepted);
    EXPECT_NE(std::string::npos, conflict.reason.find("conflict"));
}

TEST(SchedulerTest, RejectedSubmitDoesNotChangeTheRegistry)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "registry";
    FlowNode node;
    node.id = "root";
    node.agentId = "shared";
    spec.nodes = {node};

    AgentSpec first = makeAgent("shared", "fake", "first");
    const Flow original = fixture.submit(spec, {first}, "key-1");

    AgentSpec second = makeAgent("shared", "fake", "second");
    EXPECT_THROW(fixture.submit(spec, {second}, "key-1"), std::invalid_argument);
    EXPECT_THROW(fixture.submit(FlowSpec{}, {second}, "bad-key"), std::invalid_argument);
    ASSERT_TRUE(fixture.registry->get("shared").has_value());
    EXPECT_EQ("first", fixture.registry->get("shared")->model);

    const Flow next = fixture.submit(spec, {second}, "key-2");
    EXPECT_FALSE(next.id.empty());
    EXPECT_EQ("second", fixture.registry->get("shared")->model);
    const auto originalJobs = fixture.scheduler->listJobs(original.id);
    ASSERT_FALSE(originalJobs.empty());
    EXPECT_EQ("first", originalJobs[0].model);
}

TEST(SchedulerTest, StrictIsolationRequiresMatchingCapabilities)
{
    Fixture fixture;
    fixture.store->upsertRunner(
        {"legacy-runner", 1, "fake", 1,
         {"task-envelope.v1", "named-outputs.v1"}, 0});
    AgentSpec agent = makeAgent("worker");
    agent.policy.sandbox = "read-only";
    agent.policy.network = "none";
    FlowSpec spec;
    spec.name = "isolated";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    spec.nodes = {node};

    fixture.submit(spec, {agent});
    EXPECT_TRUE(fixture.claim("legacy-runner").empty());
    const auto waiting = fixture.scheduler->waitingJobs("legacy-runner");
    ASSERT_EQ(1u, waiting.size());
    EXPECT_NE(std::string::npos, waiting[0].reason.find("sandbox read-only"));

    fixture.store->upsertRunner(
        {"isolated-runner", 1, "fake", 1,
         {"task-envelope.v1", "sandbox:read-only", "network:none"}, 0});
    ASSERT_EQ(1u, fixture.claim("isolated-runner").size());
}

TEST(SchedulerTest, MultiOutputJobsRequireNamedOutputCapability)
{
    Fixture fixture;
    fixture.store->upsertRunner(
        {"old-runner", 1, "fake", 1, {"task-envelope.v1"}, 0});

    FlowSpec spec;
    spec.name = "split";
    FlowNode node;
    node.id = "split";
    node.agentId = "worker";
    node.outputs = {"alpha", "beta"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    EXPECT_TRUE(fixture.claim("old-runner").empty());
    const auto waiting = fixture.scheduler->waitingJobs("old-runner");
    ASSERT_EQ(1u, waiting.size());
    EXPECT_NE(std::string::npos, waiting[0].reason.find("named-outputs.v1"));

    fixture.store->upsertRunner(
        {"new-runner", 1, "fake", 1,
         {"task-envelope.v1", "named-outputs.v1"}, 0});
    ASSERT_EQ(1u, fixture.claim("new-runner").size());
}

TEST(SchedulerTest, HeartbeatReturnsIncreasingRenewSequence)
{
    Fixture fixture;
    fixture.submit(twoNodeFlow(), {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    Timestamp firstExpiry = 0;
    int firstSeq = 0;
    ASSERT_TRUE(fixture.scheduler->heartbeatJob(
        claimed[0].id, "runner", claimed[0].leaseId, &firstExpiry, &firstSeq));
    EXPECT_GT(firstSeq, 0);
    EXPECT_GT(firstExpiry, 0);

    fixture.clock->advance(100);
    Timestamp secondExpiry = 0;
    int secondSeq = 0;
    ASSERT_TRUE(fixture.scheduler->heartbeatJob(
        claimed[0].id, "runner", claimed[0].leaseId, &secondExpiry, &secondSeq));
    EXPECT_EQ(firstSeq + 1, secondSeq);
    EXPECT_GT(secondExpiry, firstExpiry);
}

TEST(SchedulerTest, RejectsResultUriConflictingWithNamedOutput)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "conflict";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    node.outputs = {"report"};
    spec.nodes = {node};

    fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    std::map<std::string, CompletionOutput> outputs;
    outputs["report"] = {"artifact://jobs/root/two", "hash-two", 3};
    const CompleteResult result = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, true,
        "artifact://jobs/root/one", "hash-one", outputs, "");
    EXPECT_FALSE(result.accepted);
    EXPECT_NE(std::string::npos, result.reason.find("result_uri conflicts"));
}

TEST(SchedulerTest, FailedCompletionReplayReturnsOriginalDecision)
{
    Fixture fixture;
    FlowSpec spec;
    spec.name = "retry-replay";
    FlowNode node;
    node.id = "root";
    node.agentId = "worker";
    spec.nodes = {node};

    const Flow flow = fixture.submit(spec, {makeAgent("worker")});
    const auto claimed = fixture.claim("runner");
    ASSERT_EQ(1u, claimed.size());

    const CompleteResult first = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, false, "", "transient");
    ASSERT_TRUE(first.accepted) << first.reason;
    const auto retryEvents = fixture.scheduler->listEvents(flow.id);
    const std::size_t retryCount = countEvents(retryEvents, "job.retry_scheduled");
    EXPECT_EQ(1u, retryCount);

    const CompleteResult replay = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, false, "", "transient");
    EXPECT_TRUE(replay.accepted) << replay.reason;
    EXPECT_EQ(1u, countEvents(fixture.scheduler->listEvents(flow.id), "job.retry_scheduled"));

    const CompleteResult conflict = fixture.scheduler->complete(
        claimed[0].id, "runner", claimed[0].leaseId, false, "", "different");
    EXPECT_FALSE(conflict.accepted);
    EXPECT_NE(std::string::npos, conflict.reason.find("conflict"));

    const auto job = findByNode(fixture.scheduler->listJobs(flow.id), "root");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(JobStatus::Queued, job->status);
    EXPECT_EQ(1, job->attempts);
}
