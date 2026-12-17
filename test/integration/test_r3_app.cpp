#include <gtest/gtest.h>

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>

#include "capsule/agent.hpp"
#include "takt/agent/json.hpp"
#ifdef TAKT_HAS_SQLITE
#include "takt/agent/sqlite_store.hpp"
#endif
#include "takt/client.hpp"
#include "takt/controller/controller.hpp"
#include "takt/runner/capsule_runtime.hpp"
#include "takt/runner/controller_artifact_store.hpp"
#include "takt/runner/runner.hpp"

namespace {

using namespace takt;

std::string readFile(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    return std::string((std::istreambuf_iterator<char>(in)),
                       std::istreambuf_iterator<char>());
}

std::string filePath(const std::string& uri)
{
    return uri.rfind("file://", 0) == 0 ? uri.substr(7) : uri;
}

// Business computation only: reads the materialized inputs named in the
// standard task envelope and returns one value per declared output.
class ValidationWorker final : public capsule::sdk::AgentRuntime {
public:
    capsule::sdk::AgentResult run(const capsule::sdk::AgentSpec&,
                                  const capsule::sdk::AgentTask& task,
                                  capsule::sdk::AgentContext&) override
    {
        capsule::sdk::AgentResult result;
        rapidjson::Document taskDoc;
        taskDoc.Parse(task.input_json.c_str());
        if (taskDoc.HasParseError() || !taskDoc.IsObject()) {
            result.error = "invalid task envelope";
            return result;
        }
        const std::string node = taskDoc["node_id"].GetString();
        const auto inputs = taskDoc["inputs"].GetObject();

        if (node == "extract") {
            const auto source = inputs["source"].GetString();
            rapidjson::Document record;
            record.Parse(readFile(filePath(source)).c_str());
            if (record.HasParseError() || !record.IsObject()) {
                result.error = "invalid record";
                return result;
            }
            rapidjson::Document out;
            out.SetObject();
            auto& alloc = out.GetAllocator();
            rapidjson::Value fields(rapidjson::kObjectType);
            rapidjson::Value warnings(rapidjson::kArrayType);
            for (auto it = record.MemberBegin(); it != record.MemberEnd(); ++it) {
                if (it->value.IsNumber())
                    fields.AddMember(it->name, it->value, alloc);
                else
                    warnings.PushBack(it->name, alloc);
            }
            out.AddMember("fields", fields, alloc);
            out.AddMember("warnings", warnings, alloc);
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            out.Accept(writer);
            result.output_json.assign(buffer.GetString(), buffer.GetSize());
        } else if (node == "validate") {
            if (!inputs.HasMember("fields") || inputs.MemberCount() != 1) {
                result.error = "validate received unexpected inputs";
                return result;
            }
            const auto fields = inputs["fields"].GetString();
            rapidjson::Document parsed;
            parsed.Parse(readFile(filePath(fields)).c_str());
            if (parsed.HasParseError() || !parsed.IsObject()) {
                result.error = "invalid fields";
                return result;
            }
            rapidjson::Document out;
            out.SetObject();
            auto& alloc = out.GetAllocator();
            rapidjson::Value verdict(rapidjson::kObjectType);
            verdict.AddMember("valid", true, alloc);
            verdict.AddMember("count", parsed.MemberCount(), alloc);
            out.AddMember("verdict", verdict, alloc);
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            out.Accept(writer);
            result.output_json.assign(buffer.GetString(), buffer.GetSize());
        } else {
            result.error = "unknown node";
            return result;
        }
        result.ok = true;
        return result;
    }
};

} // namespace

TEST(R3StandaloneAppTest, TwoStepFlowUsesPublicSdkAndNamedOutputs)
{
    const std::string root = "/tmp/takt_r3_app_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root + "/prompts");

    controller::Controller::Config config;
    config.port = 0;
    config.maxConcurrency = 4;
    config.leaseSeconds = 5;
    config.tickMs = 20;
    config.artifactDir = root + "/artifacts";
#ifdef TAKT_HAS_SQLITE
    auto store = std::make_shared<agent::SqliteStateStore>(root + "/state.sqlite");
#endif
    controller::Controller controller(
        config, std::make_shared<agent::SystemClock>()
#ifdef TAKT_HAS_SQLITE
        , store
#endif
    );
    controller.start();

    sdk::ClientConfig clientConfig;
    clientConfig.host = "127.0.0.1";
    clientConfig.port = controller.port();
    clientConfig.runtime = "capsule";
    clientConfig.pollMs = 10;
    clientConfig.flowTimeoutSeconds = 20;
    sdk::Client client(clientConfig);

    // An old runner that cannot deliver named outputs must not claim the
    // multi-output extract node.
    auto oldRuntime = std::make_shared<runner::CapsuleRuntime>(
        std::make_shared<ValidationWorker>(),
        std::make_shared<runner::ControllerArtifactStore>(
            "127.0.0.1", controller.port()));
    runner::Runner::Config oldConfig;
    oldConfig.id = "old-runner";
    oldConfig.host = "127.0.0.1";
    oldConfig.port = controller.port();
    oldConfig.slots = 2;
    oldConfig.leaseSeconds = 5;
    oldConfig.pollMs = 10;
    oldConfig.runtime = "capsule";
    oldConfig.promptHostDir = root + "/prompts";
    oldConfig.capabilities = {"task-envelope.v1", "sandbox:read-only", "network:none"};
    runner::Runner oldRunner(oldConfig, oldRuntime);
    oldRunner.start();

    const auto uploaded = client.putArtifact(
        "inputs/record", "{\"revenue\":100,\"cost\":40,\"note\":\"x\"}");
    ASSERT_TRUE(uploaded.ok) << uploaded.error;

    sdk::FlowSpec spec;
    spec.name = "validation";
    sdk::FlowNodeSpec extract;
    extract.id = "extract";
    extract.agentId = "worker";
    extract.inputs["source"] = sdk::FlowInputSpec{
        "artifact://inputs/record", "", ""};
    extract.outputs = {"fields", "warnings"};
    sdk::FlowNodeSpec validate;
    validate.id = "validate";
    validate.agentId = "worker";
    validate.dependsOn = {"extract"};
    validate.inputs["fields"] = sdk::FlowInputSpec{"", "extract", "fields"};
    validate.outputs = {"verdict"};
    validate.requires = {"named-outputs.v1"};
    spec.nodes = {extract, validate};
    spec.outputs["final"] = sdk::FlowOutputSpec{"validate", "verdict"};
    spec.outputs["diagnostics"] = sdk::FlowOutputSpec{"extract", "warnings"};

    const auto submitted = client.submitFlow(spec, "r3-app-a");
    ASSERT_TRUE(submitted.ok) << submitted.error;
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    const auto queued = client.get("/v1/flows/" + submitted.flowId);
    ASSERT_TRUE(queued.ok);
    EXPECT_NE(std::string::npos, queued.body.find("\"status\":\"queued\""));

    auto newRuntime = std::make_shared<runner::CapsuleRuntime>(
        std::make_shared<ValidationWorker>(),
        std::make_shared<runner::ControllerArtifactStore>(
            "127.0.0.1", controller.port()));
    runner::Runner::Config newConfig = oldConfig;
    newConfig.id = "new-runner";
    newConfig.capabilities = {"task-envelope.v1", "named-outputs.v1",
                              "sandbox:read-only", "network:none"};
    runner::Runner newRunner(newConfig, newRuntime);
    newRunner.start();

    const auto finished = client.wait(submitted.flowId);
    ASSERT_TRUE(finished.ok) << finished.error;
    ASSERT_EQ(2u, finished.outputs.size());
    const std::string finalUri = finished.outputs.at("final");
    const std::string diagnosticsUri = finished.outputs.at("diagnostics");

    auto fetch = [&](const std::string& uri) {
        const std::string body =
            client.getArtifact(sdk::Client::artifactKey(uri)).body;
        rapidjson::Document doc;
        doc.Parse(body.c_str());
        EXPECT_FALSE(doc.HasParseError()) << body;
        return body;
    };
    const std::string finalBody = fetch(finalUri);
    const std::string diagnosticsBody = fetch(diagnosticsUri);
    EXPECT_NE(std::string::npos, finalBody.find("\"valid\":true"));
    EXPECT_NE(std::string::npos, finalBody.find("\"count\":2"));
    EXPECT_NE(std::string::npos, diagnosticsBody.find("note"));

    // Reversed node submission order yields the same bytes.
    sdk::FlowSpec reversed = spec;
    reversed.nodes = {validate, extract};
    const auto second = client.submitFlow(reversed, "r3-app-b");
    ASSERT_TRUE(second.ok) << second.error;
    // New runner cannot claim reversed spec until order-independent IDs remain;
    // dependencies still reference extract. Wait and compare bytes.
    const auto secondFinished = client.wait(second.flowId);
    ASSERT_TRUE(secondFinished.ok) << secondFinished.error;
    EXPECT_EQ(finalBody, fetch(secondFinished.outputs.at("final")));
    EXPECT_EQ(diagnosticsBody, fetch(secondFinished.outputs.at("diagnostics")));

    newRunner.stop();
    oldRunner.stop();
    controller.stop();
    std::filesystem::remove_all(root);
}
