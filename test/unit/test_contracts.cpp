#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "takt/agent/json.hpp"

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
    spec.promptRef = "file:///prompts/test.md";
    spec.policy.sandbox = "workspace-write";
    spec.policy.network = "none";
    spec.policy.tools = {"read", "write"};
    spec.policy.maxTurns = 4;
    spec.policy.wallSeconds = 30;
    spec.policy.maxChildren = 2;
    spec.policy.maxDepth = 1;
    return spec;
}

FlowNode makeNode(const std::string& id,
                  const std::string& agentId,
                  std::vector<std::string> dependsOn = {})
{
    FlowNode node;
    node.id = id;
    node.agentId = agentId;
    node.dependsOn = std::move(dependsOn);
    node.inputUri = "fake://ok";
    return node;
}

} // namespace

TEST(ContractsTest, PolicyDefaultsRoundTrip)
{
    const Policy original;
    const auto document = parseJsonObject(toJson(original));
    const Policy restored = policyFromJson(document);

    EXPECT_EQ(original.sandbox, restored.sandbox);
    EXPECT_EQ(original.network, restored.network);
    EXPECT_TRUE(restored.tools.empty());
    EXPECT_EQ(0, restored.maxTurns);
    EXPECT_EQ(0, restored.wallSeconds);
    EXPECT_EQ(0, restored.maxChildren);
    EXPECT_EQ(0, restored.maxDepth);
}

TEST(ContractsTest, AgentSpecRoundTrip)
{
    const AgentSpec original = makeAgent("planner");
    const auto document = parseJsonObject(toJson(original));
    const AgentSpec restored = agentSpecFromJson(document);

    EXPECT_EQ(original.id, restored.id);
    EXPECT_EQ(original.runtime, restored.runtime);
    EXPECT_EQ(original.model, restored.model);
    EXPECT_EQ(original.promptRef, restored.promptRef);
    EXPECT_EQ(original.policy.sandbox, restored.policy.sandbox);
    EXPECT_EQ(original.policy.network, restored.policy.network);
    EXPECT_EQ(original.policy.tools, restored.policy.tools);
    EXPECT_EQ(original.policy.maxTurns, restored.policy.maxTurns);
    EXPECT_EQ(original.policy.maxDepth, restored.policy.maxDepth);
}

TEST(ContractsTest, JobRoundTrip)
{
    Job original;
    original.id = "job_1";
    original.flowId = "flow_1";
    original.nodeId = "root";
    original.parentJobId = "job_0";
    original.agentSpecId = "planner";
    original.runtime = "fake";
    original.model = "model";
    original.promptRef = "file:///prompts/job.md";
    original.policy.sandbox = "workspace-write";
    original.policy.network = "none";
    original.policy.tools = {"read", "write"};
    original.policy.maxTurns = 8;
    original.policy.wallSeconds = 60;
    original.policy.maxChildren = 1;
    original.policy.maxDepth = 1;
    original.status = JobStatus::Running;
    original.priority = 7;
    original.attempts = 2;
    original.maxAttempts = 3;
    original.availableAtMs = 100;
    original.createdAtMs = 200;
    original.updatedAtMs = 300;
    original.startedAtMs = 400;
    original.finishedAtMs = 0;
    original.leaseOwner = "runner-a";
    original.leaseExpiresAtMs = 900;
    original.inputUri = "fake://sleep/10";
    original.resultUri = "artifact://flow_1/job_1/result";
    original.error = "";
    original.idempotencyKey = "flow_1/root";

    const auto document = parseJsonObject(toJson(original));
    const Job restored = jobFromJson(document);

    EXPECT_EQ(original.id, restored.id);
    EXPECT_EQ(original.flowId, restored.flowId);
    EXPECT_EQ(original.nodeId, restored.nodeId);
    EXPECT_EQ(original.parentJobId, restored.parentJobId);
    EXPECT_EQ(original.agentSpecId, restored.agentSpecId);
    EXPECT_EQ(original.runtime, restored.runtime);
    EXPECT_EQ(original.model, restored.model);
    EXPECT_EQ(original.promptRef, restored.promptRef);
    EXPECT_EQ(original.policy.sandbox, restored.policy.sandbox);
    EXPECT_EQ(original.policy.network, restored.policy.network);
    EXPECT_EQ(original.policy.tools, restored.policy.tools);
    EXPECT_EQ(original.policy.maxTurns, restored.policy.maxTurns);
    EXPECT_EQ(original.policy.wallSeconds, restored.policy.wallSeconds);
    EXPECT_EQ(original.policy.maxChildren, restored.policy.maxChildren);
    EXPECT_EQ(original.policy.maxDepth, restored.policy.maxDepth);
    EXPECT_EQ(original.status, restored.status);
    EXPECT_EQ(original.priority, restored.priority);
    EXPECT_EQ(original.attempts, restored.attempts);
    EXPECT_EQ(original.maxAttempts, restored.maxAttempts);
    EXPECT_EQ(original.availableAtMs, restored.availableAtMs);
    EXPECT_EQ(original.createdAtMs, restored.createdAtMs);
    EXPECT_EQ(original.updatedAtMs, restored.updatedAtMs);
    EXPECT_EQ(original.startedAtMs, restored.startedAtMs);
    EXPECT_EQ(original.leaseOwner, restored.leaseOwner);
    EXPECT_EQ(original.leaseExpiresAtMs, restored.leaseExpiresAtMs);
    EXPECT_EQ(original.inputUri, restored.inputUri);
    EXPECT_EQ(original.resultUri, restored.resultUri);
    EXPECT_EQ(original.idempotencyKey, restored.idempotencyKey);
}

TEST(ContractsTest, FlowRoundTrip)
{
    Flow flow;
    flow.id = "flow_1";
    flow.spec.name = "example";
    flow.spec.maxConcurrency = 2;
    flow.spec.nodes.push_back(makeNode("root", "planner"));
    flow.spec.nodes.push_back(makeNode("child", "planner", {"root"}));
    flow.status = FlowStatus::Running;
    flow.createdAtMs = 100;
    flow.updatedAtMs = 200;

    const auto document = parseJsonObject(toJson(flow));
    const Flow restored = flowFromJson(document);

    EXPECT_EQ(flow.id, restored.id);
    EXPECT_EQ(flow.spec.name, restored.spec.name);
    EXPECT_EQ(flow.spec.maxConcurrency, restored.spec.maxConcurrency);
    ASSERT_EQ(2u, restored.spec.nodes.size());
    EXPECT_EQ("root", restored.spec.nodes[0].id);
    EXPECT_EQ("child", restored.spec.nodes[1].id);
    ASSERT_EQ(1u, restored.spec.nodes[1].dependsOn.size());
    EXPECT_EQ("root", restored.spec.nodes[1].dependsOn[0]);
    EXPECT_EQ(flow.status, restored.status);
    EXPECT_EQ(flow.createdAtMs, restored.createdAtMs);
    EXPECT_EQ(flow.updatedAtMs, restored.updatedAtMs);
}

TEST(ContractsTest, EventRoundTrip)
{
    Event event;
    event.seq = 42;
    event.id = "evt_1";
    event.source = "takt/controller";
    event.type = "job.succeeded";
    event.subject = "jobs/job_1";
    event.timeMs = 1234;
    event.flowId = "flow_1";
    event.jobId = "job_1";
    event.correlationId = "flow_1";
    event.causationId = "evt_0";
    event.traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    event.dataJson = "{\"answer\":42}";

    const auto document = parseJsonObject(toJson(event));
    const Event restored = eventFromJson(document);

    EXPECT_EQ(event.seq, restored.seq);
    EXPECT_EQ(event.id, restored.id);
    EXPECT_EQ(event.source, restored.source);
    EXPECT_EQ(event.type, restored.type);
    EXPECT_EQ(event.subject, restored.subject);
    EXPECT_EQ(event.timeMs, restored.timeMs);
    EXPECT_EQ(event.flowId, restored.flowId);
    EXPECT_EQ(event.jobId, restored.jobId);
    EXPECT_EQ(event.correlationId, restored.correlationId);
    EXPECT_EQ(event.causationId, restored.causationId);
    EXPECT_EQ(event.traceParent, restored.traceParent);
    EXPECT_EQ(event.dataJson, restored.dataJson);
}

TEST(ContractsTest, SubmitRequestParsesAgentsAndFlow)
{
    const std::string body = R"({
        "idempotency_key": "submit-1",
        "flow": {
            "name": "example",
            "max_concurrency": 2,
            "nodes": [
                {"id": "root", "agent_id": "planner", "input_uri": "fake://ok"},
                {"id": "child", "agent_id": "writer", "depends_on": ["root"]}
            ]
        },
        "agents": [
            {"id": "planner", "runtime": "fake", "model": "m1"},
            {"id": "writer", "runtime": "fake", "model": "m2"}
        ]
    })";

    const auto document = parseJsonObject(body);
    const SubmitRequest request = submitRequestFromJson(document);

    EXPECT_EQ("submit-1", request.idempotencyKey);
    EXPECT_EQ("example", request.flow.name);
    EXPECT_EQ(2, request.flow.maxConcurrency);
    ASSERT_EQ(2u, request.flow.nodes.size());
    ASSERT_EQ(2u, request.agents.size());
    EXPECT_EQ("planner", request.agents[0].id);
    EXPECT_EQ("m2", request.agents[1].model);
}

TEST(ContractsTest, RejectsMalformedJson)
{
    EXPECT_THROW(parseJsonObject("{not json"), JsonError);
    EXPECT_THROW(parseJsonObject("[]"), JsonError);
}

TEST(ContractsTest, ValidatesAcyclicFlow)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.name = "valid";
    spec.nodes.push_back(makeNode("root", "planner"));
    spec.nodes.push_back(makeNode("child", "planner", {"root"}));

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_TRUE(result.ok) << result.error;
}

TEST(ContractsTest, RejectsEmptyFlow)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    const ValidationResult result = validateFlow(FlowSpec{}, registry);
    EXPECT_FALSE(result.ok);
}

TEST(ContractsTest, RejectsDuplicateNodeIds)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.nodes.push_back(makeNode("same", "planner"));
    spec.nodes.push_back(makeNode("same", "planner"));

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("duplicate"));
}

TEST(ContractsTest, RejectsUnknownDependency)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.nodes.push_back(makeNode("root", "planner", {"missing"}));

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("unknown node"));
}

TEST(ContractsTest, RejectsCycles)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.nodes.push_back(makeNode("a", "planner", {"b"}));
    spec.nodes.push_back(makeNode("b", "planner", {"a"}));

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("cycle"));
}

TEST(ContractsTest, RejectsUnknownAgent)
{
    AgentRegistry registry;

    FlowSpec spec;
    spec.nodes.push_back(makeNode("root", "missing"));

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("unknown agent"));
}

TEST(ContractsTest, StatusNamesAreStable)
{
    EXPECT_STREQ("blocked", jobStatusName(JobStatus::Blocked));
    EXPECT_STREQ("queued", jobStatusName(JobStatus::Queued));
    EXPECT_STREQ("running", jobStatusName(JobStatus::Running));
    EXPECT_STREQ("succeeded", jobStatusName(JobStatus::Succeeded));
    EXPECT_STREQ("failed", jobStatusName(JobStatus::Failed));
    EXPECT_STREQ("canceled", jobStatusName(JobStatus::Canceled));
    EXPECT_TRUE(isTerminal(JobStatus::Succeeded));
    EXPECT_TRUE(isTerminal(JobStatus::Failed));
    EXPECT_TRUE(isTerminal(JobStatus::Canceled));
    EXPECT_FALSE(isTerminal(JobStatus::Running));
}
TEST(ContractsTest, RejectsUnknownPredecessorOutputReference)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.name = "bad-input";
    FlowNode root = makeNode("root", "planner");
    root.outputs = {"fields"};
    FlowNode child = makeNode("child", "planner", {"root"});
    child.inputs["fields"] = FlowInputRef{"", "root", "missing"};
    spec.nodes = {root, child};

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("unknown output"));
}

TEST(ContractsTest, RejectsInputFromANonDependency)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.name = "bad-dependency";
    FlowNode root = makeNode("root", "planner");
    root.outputs = {"fields"};
    FlowNode other = makeNode("other", "planner");
    other.outputs = {"fields"};
    FlowNode child = makeNode("child", "planner");
    child.inputs["fields"] = FlowInputRef{"", "other", "fields"};
    spec.nodes = {root, other, child};

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("non-dependency"));
}

TEST(ContractsTest, RejectsAmbiguousLegacyAndNamedInput)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.name = "ambiguous-input";
    FlowNode node = makeNode("root", "planner");
    node.inputs["input"] = FlowInputRef{"artifact://static", "", ""};
    spec.nodes = {node};

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("input_uri"));
}

TEST(ContractsTest, RejectsFlowOutputForAnUndeclaredNodeOutput)
{
    AgentRegistry registry;
    registry.add(makeAgent("planner"));

    FlowSpec spec;
    spec.name = "bad-flow-output";
    spec.nodes = {makeNode("root", "planner")};
    spec.outputs["final"] = FlowOutputRef{"root", "missing"};

    const ValidationResult result = validateFlow(spec, registry);
    EXPECT_FALSE(result.ok);
    EXPECT_NE(std::string::npos, result.error.find("unknown node output"));
}

TEST(ContractsTest, TaskEnvelopeRoundTripsExecutionFields)
{
    Job job;
    job.id = "job-1";
    job.flowId = "flow-1";
    job.nodeId = "validate";
    job.agentSpecId = "field-validator";
    job.leaseId = "lease-1";
    job.attempts = 2;
    job.runtime = "fake";
    job.model = "model";
    job.promptRef = "artifact://inputs/document-a";
    job.policy.sandbox = "read-only";
    job.policy.wallSeconds = 30;
    job.inputs["fields"] = "artifact://jobs/extract/result";
    job.inputHashes["fields"] = "hash-fields";
    job.inputUri = "artifact://inputs/document-a";
    job.leaseExpiresAtMs = 1700000060000LL;
    job.declaredOutputs = {"validation"};

    const TaskEnvelope task = taskEnvelopeFromJob(job);
    EXPECT_EQ(kTaskProtocolVersion, task.protocolVersion);
    EXPECT_EQ("validate", task.goal);
    EXPECT_EQ("flow-1", task.correlationId);
    EXPECT_EQ("artifact://jobs/extract/result", task.inputs.at("fields"));
    EXPECT_EQ("artifact://inputs/document-a", task.inputs.at("input"));
    EXPECT_EQ(1700000060000LL, task.deadlineAtMs);

    const TaskEnvelope restored =
        taskEnvelopeFromJson(parseJsonObject(toJson(task)));
    EXPECT_EQ(task.protocolVersion, restored.protocolVersion);
    EXPECT_EQ(task.jobId, restored.jobId);
    EXPECT_EQ(task.nodeId, restored.nodeId);
    EXPECT_EQ(task.leaseId, restored.leaseId);
    EXPECT_EQ(task.inputs, restored.inputs);
    EXPECT_EQ("hash-fields", restored.inputHashes.at("fields"));
    ASSERT_EQ(1u, restored.outputs.size());
    EXPECT_EQ("validation", restored.outputs[0]);
    EXPECT_EQ(30, restored.policy.wallSeconds);
    EXPECT_EQ(task.deadlineAtMs, restored.deadlineAtMs);
}
