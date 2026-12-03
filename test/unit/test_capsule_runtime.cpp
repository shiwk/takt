#include <gtest/gtest.h>

#include "capsule/agent.hpp"
#include "capsule/artifact.hpp"
#include "takt/runner/capsule_runtime.hpp"

#include <memory>
#include <string>

namespace {

class EchoRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask& task,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = task.input_json;
        return result;
    }
};

class FailingRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        result.error = "agent failed";
        return result;
    }
};

class CapturingRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec& spec,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        lastSpec = spec;
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = "{}";
        return result;
    }

    capsule::sdk::AgentSpec lastSpec;
};

takt::agent::Job makeJob()
{
    takt::agent::Job job;
    job.id = "job-1";
    job.flowId = "flow-1";
    job.nodeId = "node-1";
    job.agentSpecId = "agent-1";
    job.runtime = "fake";
    job.model = "model";
    job.promptRef = "file:///prompts/job.md";
    job.policy.sandbox = "workspace-write";
    job.policy.network = "none";
    job.policy.tools = {"read", "write"};
    job.policy.maxTurns = 8;
    job.policy.wallSeconds = 60;
    job.policy.maxChildren = 1;
    job.policy.maxDepth = 1;
    return job;
}

} // namespace

TEST(TaktCapsuleRuntimeTest, MapsJobAndStoresResultArtifact)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EchoRuntime>(), artifacts);

    const auto result = runtime.run(makeJob(), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    EXPECT_EQ("artifact://jobs/job-1/result.json", result.resultUri);

    capsule::sdk::Artifact artifact;
    ASSERT_TRUE(artifacts->get("jobs/job-1/result.json", artifact));
    EXPECT_NE(std::string::npos, artifact.data.find("job-1"));
    EXPECT_EQ("application/json", artifact.content_type);
}

TEST(TaktCapsuleRuntimeTest, PropagatesAgentSpecAndPolicy)
{
    auto capturing = std::make_shared<CapturingRuntime>();
    takt::runner::CapsuleRuntime runtime(capturing);

    const auto result = runtime.run(makeJob(), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;

    EXPECT_EQ("agent-1", capturing->lastSpec.id);
    EXPECT_EQ("node-1", capturing->lastSpec.role);
    EXPECT_EQ("file:///prompts/job.md", capturing->lastSpec.prompt_ref);
    EXPECT_EQ("workspace-write", capturing->lastSpec.policy.sandbox);
    EXPECT_EQ("none", capturing->lastSpec.policy.network);
    ASSERT_EQ(2u, capturing->lastSpec.policy.tools.size());
    EXPECT_EQ("read", capturing->lastSpec.policy.tools[0]);
    EXPECT_EQ("write", capturing->lastSpec.policy.tools[1]);
    EXPECT_EQ(8, capturing->lastSpec.policy.max_turns);
    EXPECT_EQ(60, capturing->lastSpec.policy.wall_seconds);
    EXPECT_EQ(1, capturing->lastSpec.policy.max_children);
    EXPECT_EQ(1, capturing->lastSpec.policy.max_depth);
    EXPECT_EQ(8, capturing->lastSpec.budget.max_steps);
    EXPECT_EQ(60, capturing->lastSpec.budget.max_seconds);
}

TEST(TaktCapsuleRuntimeTest, PropagatesAgentFailure)
{
    takt::runner::CapsuleRuntime runtime(std::make_shared<FailingRuntime>());
    const auto result = runtime.run(makeJob(), []() { return false; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ("agent failed", result.error);
}

TEST(TaktCapsuleRuntimeTest, HonorsAbortBeforeRun)
{
    takt::runner::CapsuleRuntime runtime(std::make_shared<EchoRuntime>());
    const auto result = runtime.run(makeJob(), []() { return true; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ("aborted", result.error);
}