#include <gtest/gtest.h>

#include "capsule/agent.hpp"
#include "capsule/artifact.hpp"
#include "takt/http/sha256.hpp"
#include "takt/runner/capsule_runtime.hpp"

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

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

class EmptyRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        result.ok = true;
        return result;
    }
};

class ThrowingRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        throw std::runtime_error("runtime exploded");
    }
};

class AbortingRuntime final : public capsule::sdk::AgentRuntime {
public:
    explicit AbortingRuntime(bool* flag) : flag_(flag) {}

    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        *flag_ = true;
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = "{}";
        return result;
    }

private:
    bool* flag_;
};

class FailingArtifactStore final : public capsule::sdk::ArtifactStore {
public:
    bool put(const capsule::sdk::Artifact&) override { return false; }
    bool get(const std::string&, capsule::sdk::Artifact&) const override
    {
        return false;
    }
    bool exists(const std::string&) const override { return false; }
    bool remove(const std::string&) override { return false; }
    std::vector<std::string> list(const std::string&) const override
    {
        return {};
    }
};

class TimeoutStore final : public capsule::sdk::MemoryArtifactStore {
public:
    bool put(const capsule::sdk::Artifact& artifact, int timeoutMs) override
    {
        lastTimeoutMs = timeoutMs;
        return MemoryArtifactStore::put(artifact);
    }

    int lastTimeoutMs = -1;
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

class FixedOutputRuntime final : public capsule::sdk::AgentRuntime {
public:
    explicit FixedOutputRuntime(std::string output) : output_(std::move(output)) {}
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = output_;
        return result;
    }
private:
    std::string output_;
};

class MultiOutputRuntime final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask&,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        result.ok = true;
        result.output_json = "{\"fields\":{\"revenue\":1},\"meta\":\"ok\"}";
        return result;
    }
};

TEST(TaktCapsuleRuntimeTest, StoresOneArtifactPerDeclaredOutput)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<MultiOutputRuntime>(), artifacts);
    takt::agent::TaskEnvelope task =
        takt::agent::taskEnvelopeFromJob(makeJob());
    task.outputs = {"fields", "meta"};
    task.strictNamedOutputs = true;

    const auto result = runtime.run(task, []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    ASSERT_EQ(2u, result.outputs.size());
    EXPECT_TRUE(result.resultUri.empty());
    EXPECT_EQ("artifact://jobs/job-1/fields.json",
              result.outputs.at("fields").uri);
    EXPECT_EQ("artifact://jobs/job-1/meta.json", result.outputs.at("meta").uri);
    EXPECT_EQ(result.outputs.at("fields").sha256,
              takt::http::sha256Hex("{\"revenue\":1}"));
    EXPECT_TRUE(artifacts->exists("jobs/job-1/fields.json"));
    EXPECT_TRUE(artifacts->exists("jobs/job-1/meta.json"));
}

} // namespace

TEST(TaktCapsuleRuntimeTest, MapsJobAndStoresResultArtifact)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EchoRuntime>(), artifacts);

    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    EXPECT_EQ("artifact://jobs/job-1/result.json", result.resultUri);

    capsule::sdk::Artifact artifact;
    ASSERT_TRUE(artifacts->get("jobs/job-1/result.json", artifact));
    EXPECT_NE(std::string::npos, artifact.data.find("job-1"));
    EXPECT_EQ("application/json", artifact.content_type);
    EXPECT_EQ(takt::http::sha256Hex(artifact.data), result.sha256);
    EXPECT_EQ(static_cast<std::int64_t>(artifact.data.size()), result.size);
}

TEST(TaktCapsuleRuntimeTest, ResultKeyIncludesLeaseId)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EchoRuntime>(), artifacts);
    auto job = makeJob();
    job.leaseId = "lease-1";
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(job), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    EXPECT_EQ("artifact://jobs/job-1/lease-1/result.json", result.resultUri);
}

TEST(TaktCapsuleRuntimeTest, PropagatesAgentSpecAndPolicy)
{
    auto capturing = std::make_shared<CapturingRuntime>();
    takt::runner::CapsuleRuntime runtime(capturing);

    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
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
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ("agent failed", result.error);
}

TEST(TaktCapsuleRuntimeTest, HonorsAbortBeforeRun)
{
    takt::runner::CapsuleRuntime runtime(std::make_shared<EchoRuntime>());
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return true; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ("aborted", result.error);
}

TEST(TaktCapsuleRuntimeTest, NoArtifactStoreUsesCapsuleUri)
{
    takt::runner::CapsuleRuntime runtime(std::make_shared<EchoRuntime>());
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    EXPECT_EQ("capsule://jobs/job-1/result.json", result.resultUri);
}

TEST(TaktCapsuleRuntimeTest, ArtifactStoreFailureFailsJob)
{
    auto artifacts = std::make_shared<FailingArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EchoRuntime>(), artifacts);
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
    EXPECT_FALSE(result.success);
    EXPECT_NE(std::string::npos, result.error.find("artifact"));
}

TEST(TaktCapsuleRuntimeTest, EmptyOutputStoresEmptyObject)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EmptyRuntime>(), artifacts);
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;

    capsule::sdk::Artifact artifact;
    ASSERT_TRUE(artifacts->get("jobs/job-1/result.json", artifact));
    EXPECT_EQ("{}", artifact.data);
}

TEST(TaktCapsuleRuntimeTest, RuntimeExceptionFailsJob)
{
    takt::runner::CapsuleRuntime runtime(std::make_shared<ThrowingRuntime>());
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(makeJob()), []() { return false; });
    EXPECT_FALSE(result.success);
    EXPECT_NE(std::string::npos, result.error.find("runtime exploded"));
}

TEST(TaktCapsuleRuntimeTest, AbortAfterRunFailsJob)
{
    bool aborted = false;
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<AbortingRuntime>(&aborted));
    const auto result = runtime.run(
        takt::agent::taskEnvelopeFromJob(makeJob()),
        [&aborted]() { return aborted; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ("aborted", result.error);
}

TEST(TaktCapsuleRuntimeTest, EmptyPolicyUsesDefaultBudget)
{
    auto capturing = std::make_shared<CapturingRuntime>();
    takt::runner::CapsuleRuntime runtime(capturing);

    takt::agent::Job job = makeJob();
    job.policy = takt::agent::Policy{};
    const auto result = runtime.run(takt::agent::taskEnvelopeFromJob(job), []() { return false; });
    ASSERT_TRUE(result.success) << result.error;

    EXPECT_EQ(16, capturing->lastSpec.budget.max_steps);
    EXPECT_EQ(300, capturing->lastSpec.budget.max_seconds);
    EXPECT_TRUE(capturing->lastSpec.policy.tools.empty());
}
TEST(TaktCapsuleRuntimeTest, BoundsTheResultUploadByTheLeaseDeadline)
{
    auto artifacts = std::make_shared<TimeoutStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EchoRuntime>(), artifacts);

    auto job = makeJob();
    const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    job.leaseExpiresAtMs = nowMs + 5000;
    const auto result = runtime.run(
        takt::agent::taskEnvelopeFromJob(job), []() { return false; });

    ASSERT_TRUE(result.success) << result.error;
    EXPECT_GT(artifacts->lastTimeoutMs, 0);
    EXPECT_LE(artifacts->lastTimeoutMs, 5000);
}

TEST(TaktCapsuleRuntimeTest, AnExpiredDeadlineFailsBeforeUploading)
{
    auto artifacts = std::make_shared<TimeoutStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<EchoRuntime>(), artifacts);

    auto job = makeJob();
    const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    job.leaseExpiresAtMs = nowMs - 1000;
    const auto result = runtime.run(
        takt::agent::taskEnvelopeFromJob(job), []() { return false; });

    EXPECT_FALSE(result.success);
    EXPECT_NE(std::string::npos, result.error.find("deadline"));
    EXPECT_EQ(-1, artifacts->lastTimeoutMs);
}

TEST(TaktCapsuleRuntimeTest, RejectsStrictOutputContractViolationsBeforeUpload)
{
    const std::vector<std::pair<std::string, std::string>> cases = {
        {"{\"fields\":{\"n\":1},\"meta\":\"ok\",\"extra\":42}", "unexpected output"},
        {"{\"fields\":{\"n\":1}}", "missing output"},
        {"{\"fields\":{\"n\":1},\"fields\":{},\"meta\":\"ok\"}", "duplicate output"},
        {"{\"fields\":{\"n\":1}", "invalid JSON"},
        {"[1,2]", "JSON object"},
    };
    for (const auto& item : cases) {
        auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
        takt::runner::CapsuleRuntime runtime(
            std::make_shared<FixedOutputRuntime>(item.first), artifacts);
        takt::agent::TaskEnvelope task =
            takt::agent::taskEnvelopeFromJob(makeJob());
        task.outputs = {"fields", "meta"};
        task.strictNamedOutputs = true;
        const auto result = runtime.run(task, []() { return false; });
        EXPECT_FALSE(result.success) << item.first;
        EXPECT_NE(std::string::npos, result.error.find("output contract")) << result.error;
        EXPECT_NE(std::string::npos, result.error.find(item.second)) << result.error;
        EXPECT_TRUE(artifacts->list("").empty()) << item.first;
    }
}

TEST(TaktCapsuleRuntimeTest, MultiOutputOrderDoesNotChooseImplicitPrimary)
{
    std::string firstFields;
    std::string secondFields;
    for (int reversed = 0; reversed < 2; ++reversed) {
        auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
        takt::runner::CapsuleRuntime runtime(
            std::make_shared<FixedOutputRuntime>(
                "{\"fields\":{\"revenue\":1},\"meta\":\"ok\"}"),
            artifacts);
        takt::agent::TaskEnvelope task =
            takt::agent::taskEnvelopeFromJob(makeJob());
        task.outputs = reversed ? std::vector<std::string>{"meta", "fields"}
                                : std::vector<std::string>{"fields", "meta"};
        task.strictNamedOutputs = true;
        const auto result = runtime.run(task, []() { return false; });
        ASSERT_TRUE(result.success) << result.error;
        EXPECT_TRUE(result.resultUri.empty());
        EXPECT_TRUE(result.sha256.empty());
        ASSERT_EQ(2u, result.outputs.size());
        if (!reversed)
            firstFields = result.outputs.at("fields").sha256;
        else
            secondFields = result.outputs.at("fields").sha256;
    }
    EXPECT_EQ(firstFields, secondFields);
}

TEST(TaktCapsuleRuntimeTest, LegacySingleDeclarationKeepsWholeBody)
{
    const std::string body = "{\"report\":{\"output\":\"ok\"},\"source\":\"A\"}";
    for (const std::string& output : {body, std::string("{\"output\":\"ok\"}")}) {
        auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
        takt::runner::CapsuleRuntime runtime(
            std::make_shared<FixedOutputRuntime>(output), artifacts);
        auto job = makeJob();
        job.declaredOutputs = {"report"};
        takt::agent::TaskEnvelope task =
            takt::agent::taskEnvelopeFromJob(job);
        ASSERT_FALSE(task.strictNamedOutputs);
        const auto result = runtime.run(task, []() { return false; });
        ASSERT_TRUE(result.success) << result.error;
        EXPECT_EQ("artifact://jobs/job-1/result.json", result.resultUri);
        EXPECT_TRUE(result.outputs.empty());
        capsule::sdk::Artifact stored;
        ASSERT_TRUE(artifacts->get("jobs/job-1/result.json", stored));
        EXPECT_EQ(output, stored.data);
        EXPECT_EQ(takt::http::sha256Hex(output), result.sha256);
    }
}

TEST(TaktCapsuleRuntimeTest, StrictSingleDeclarationSplitsOnlyWhenNegotiated)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<FixedOutputRuntime>(
            "{\"report\":{\"output\":\"ok\"}}"),
        artifacts);
    auto job = makeJob();
    job.declaredOutputs = {"report"};
    job.requiredCapabilities = {"task-envelope.v1", "named-outputs.v1"};
    takt::agent::TaskEnvelope task = takt::agent::taskEnvelopeFromJob(job);
    ASSERT_TRUE(task.strictNamedOutputs);
    const auto result = runtime.run(task, []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    ASSERT_EQ(1u, result.outputs.size());
    EXPECT_EQ("artifact://jobs/job-1/report.json", result.resultUri);
    capsule::sdk::Artifact stored;
    ASSERT_TRUE(artifacts->get("jobs/job-1/report.json", stored));
    EXPECT_EQ("{\"output\":\"ok\"}", stored.data);
}

TEST(TaktCapsuleRuntimeTest, RejectsCollidingDeclarationsBeforeUpload)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<FixedOutputRuntime>("{\"r 1\":1,\"r_1\":2}"),
        artifacts);
    takt::agent::TaskEnvelope task =
        takt::agent::taskEnvelopeFromJob(makeJob());
    task.outputs = {"r 1", "r_1"};
    task.strictNamedOutputs = true;
    const auto result = runtime.run(task, []() { return false; });
    EXPECT_FALSE(result.success);
    EXPECT_NE(std::string::npos, result.error.find("r 1")) << result.error;
    EXPECT_NE(std::string::npos, result.error.find("r_1")) << result.error;
    EXPECT_NE(std::string::npos, result.error.find("collide")) << result.error;
    EXPECT_TRUE(artifacts->list("").empty());
}

TEST(TaktCapsuleRuntimeTest, DistinctNamesWithSameContentAreValid)
{
    auto artifacts = std::make_shared<capsule::sdk::MemoryArtifactStore>();
    takt::runner::CapsuleRuntime runtime(
        std::make_shared<FixedOutputRuntime>("{\"a\":{\"x\":1},\"b\":{\"x\":1}}"),
        artifacts);
    takt::agent::TaskEnvelope task =
        takt::agent::taskEnvelopeFromJob(makeJob());
    task.outputs = {"a", "b"};
    task.strictNamedOutputs = true;
    const auto result = runtime.run(task, []() { return false; });
    ASSERT_TRUE(result.success) << result.error;
    ASSERT_EQ(2u, result.outputs.size());
    EXPECT_NE(result.outputs.at("a").uri, result.outputs.at("b").uri);
    EXPECT_EQ(result.outputs.at("a").sha256, result.outputs.at("b").sha256);
}
