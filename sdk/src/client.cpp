#include "takt/client.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address_v4.hpp>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <thread>

#include "takt/http/http.hpp"

namespace
{
    std::string loopbackHost()
    {
        return boost::asio::ip::address_v4::loopback().to_string();
    }

    rapidjson::Value stringValue(const std::string &value,
                                 rapidjson::Document::AllocatorType &allocator)
    {
        rapidjson::Value result;
        result.SetString(value.c_str(),
                         static_cast<rapidjson::SizeType>(value.size()),
                         allocator);
        return result;
    }

    void addString(rapidjson::Value &object,
                   const char *key,
                   const std::string &value,
                   rapidjson::Document::AllocatorType &allocator)
    {
        rapidjson::Value name;
        name.SetString(key, allocator);
        object.AddMember(name, stringValue(value, allocator), allocator);
    }

    void addInt(rapidjson::Value &object,
                const char *key,
                int value,
                rapidjson::Document::AllocatorType &allocator)
    {
        rapidjson::Value name;
        name.SetString(key, allocator);
        object.AddMember(name, value, allocator);
    }

    void addPolicy(rapidjson::Value &object,
                   const takt::sdk::ClientConfig &config,
                   rapidjson::Document::AllocatorType &allocator)
    {
        rapidjson::Value policy(rapidjson::kObjectType);
        addString(policy, "sandbox", config.sandbox, allocator);
        addString(policy, "network", config.network, allocator);
        addInt(policy, "max_turns", config.maxTurns, allocator);
        addInt(policy, "wall_seconds", config.wallSeconds, allocator);
        addInt(policy, "max_children", 0, allocator);
        addInt(policy, "max_depth", 0, allocator);

        rapidjson::Value tools(rapidjson::kArrayType);
        std::size_t start = 0;
        while (start <= config.tools.size() && !config.tools.empty())
        {
            const std::size_t comma = config.tools.find(',', start);
            const std::string tool = config.tools.substr(
                start, comma == std::string::npos
                           ? std::string::npos
                           : comma - start);
            if (!tool.empty())
                tools.PushBack(stringValue(tool, allocator), allocator);
            if (comma == std::string::npos)
                break;
            start = comma + 1;
        }
        policy.AddMember("tools", tools, allocator);
        rapidjson::Value policyName("policy", allocator);
        object.AddMember(policyName, policy, allocator);
    }

    void addAgent(rapidjson::Value &agents,
                  const takt::sdk::ClientConfig &config,
                  const std::string &agentId,
                  const std::string &promptRef,
                  rapidjson::Document::AllocatorType &allocator)
    {
        rapidjson::Value agent(rapidjson::kObjectType);
        addString(agent, "id", agentId, allocator);
        addString(agent, "runtime", config.runtime, allocator);
        addString(agent, "model", config.model, allocator);
        addString(agent, "prompt_ref", promptRef, allocator);
        addPolicy(agent, config, allocator);
        agents.PushBack(agent, allocator);
    }

    std::string stringMember(const rapidjson::Value &object, const char *key)
    {
        if (!object.IsObject())
            return "";
        const auto it = object.FindMember(key);
        if (it == object.MemberEnd() || !it->value.IsString())
            return "";
        return std::string(it->value.GetString(), it->value.GetStringLength());
    }

    std::map<std::string, std::string> stringMapMember(
        const rapidjson::Value &object, const char *key)
    {
        std::map<std::string, std::string> result;
        if (!object.IsObject())
            return result;
        const auto it = object.FindMember(key);
        if (it == object.MemberEnd() || !it->value.IsObject())
            return result;
        for (auto entry = it->value.MemberBegin(); entry != it->value.MemberEnd();
             ++entry)
        {
            if (entry->value.IsString())
                result.emplace(
                    std::string(entry->name.GetString(), entry->name.GetStringLength()),
                    std::string(entry->value.GetString(),
                                entry->value.GetStringLength()));
        }
        return result;
    }

    bool parseJson(const std::string &text, rapidjson::Document &document)
    {
        document.Parse(text.c_str(), text.size());
        return !document.HasParseError() && document.IsObject();
    }

    bool definitiveSubmitRejection(int status)
    {
        return status >= 400 && status < 500 && status != 408 && status != 429;
    }

    bool uncertainSubmitStatus(int status)
    {
        return status == 0 || status >= 500 || status == 408 || status == 429;
    }

    takt::sdk::FlowResult parseSubmitResponse(const takt::sdk::HttpResult &response)
    {
        takt::sdk::FlowResult result;
        result.httpStatus = response.status;
        if (!response.ok)
        {
            result.error = response.error.empty()
                               ? "submit failed: HTTP " + std::to_string(response.status)
                               : response.error;
            return result;
        }
        rapidjson::Document document;
        if (!parseJson(response.body, document))
        {
            result.error = "invalid submit response";
            return result;
        }
        result.flowId = stringMember(document, "id");
        if (result.flowId.empty())
        {
            result.error = "submit response has no flow id";
            return result;
        }
        result.ok = true;
        result.status = "queued";
        return result;
    }
} // namespace


namespace takt
{
    namespace sdk
    {
    Client::Client(ClientConfig config)
        : config_(std::move(config))
    {
        if (config_.host.empty())
            config_.host = loopbackHost();
        if (config_.pollMs < 1)
            config_.pollMs = 1;
        if (config_.flowTimeoutSeconds < 1)
            config_.flowTimeoutSeconds = 1;
        if (config_.requestTimeoutSeconds < 1)
            config_.requestTimeoutSeconds = 1;
    }

    HttpResult Client::request(const std::string &method,
                               const std::string &path,
                               const std::string &body,
                               int timeoutMs)
    {
        boost::asio::io_context io;
        const int effectiveTimeout = timeoutMs > 0
            ? timeoutMs
            : config_.requestTimeoutSeconds * 1000;
        http::AsyncHttpClient client(
            io, config_.host, config_.port, effectiveTimeout, false);
        HttpResult result;
        client.request(
            method, path, body,
            [&result](http::AsyncHttpClient::Result response) {
                result.status = response.status;
                result.body = response.body;
                result.error = response.error;
                result.ok = response.ok && response.status >= 200
                    && response.status < 300;
                if (!result.ok && result.error.empty())
                    result.error = "HTTP " + std::to_string(response.status);
            });
        io.run();
        return result;
    }

    HttpResult Client::get(const std::string &path)
    {
        return request("GET", path, "");
    }

    HttpResult Client::post(const std::string &path, const std::string &body)
    {
        return request("POST", path, body);
    }

    HttpResult Client::putArtifact(const std::string &key,
                                  const std::string &body)
    {
        if (key.empty() || key.front() == '/' || key.find("..") != std::string::npos)
        {
            HttpResult result;
            result.error = "invalid artifact key";
            return result;
        }
        return request("PUT", "/v1/artifacts/" + key, body);
    }

    HttpResult Client::getArtifact(const std::string &key)
    {
        if (key.empty() || key.front() == '/' || key.find("..") != std::string::npos)
        {
            HttpResult result;
            result.error = "invalid artifact key";
            return result;
        }
        return get("/v1/artifacts/" + key);
    }

    HttpResult Client::reportUsage(const std::string &jobId,
                                   const std::string &leaseId,
                                   const std::string &runnerId,
                                   const UsageInput &usage)
    {
        auto hasControl = [](const std::string &value) {
            for (unsigned char c : value) {
                if (c < 0x20 || c == 0x7f)
                    return true;
            }
            return false;
        };
        bool invalidText = hasControl(usage.source) || hasControl(usage.eventId)
            || hasControl(usage.unit) || hasControl(usage.measure)
            || hasControl(usage.model) || hasControl(usage.currency);
        for (const auto &entry : usage.details)
            invalidText = invalidText || hasControl(entry.first);
        if (invalidText) {
            HttpResult invalid;
            invalid.status = 400;
            invalid.error = "usage identifiers and detail keys must not contain control characters";
            return invalid;
        }
        rapidjson::Document document;
        document.SetObject();
        auto &allocator = document.GetAllocator();
        addString(document, "runner_id", runnerId, allocator);
        addString(document, "lease_id", leaseId, allocator);
        rapidjson::Value usageJson(rapidjson::kObjectType);
        addString(usageJson, "source", usage.source, allocator);
        addString(usageJson, "event_id", usage.eventId, allocator);
        addString(usageJson, "model", usage.model, allocator);
        addString(usageJson, "unit", usage.unit, allocator);
        addString(usageJson, "measure", usage.measure, allocator);
        if (usage.hasTotal) {
            rapidjson::Value totalName("total", allocator);
            usageJson.AddMember(totalName, usage.total, allocator);
        }
        rapidjson::Value details(rapidjson::kObjectType);
        for (const auto &entry : usage.details) {
            rapidjson::Value name(
                entry.first.c_str(),
                static_cast<rapidjson::SizeType>(entry.first.size()), allocator);
            details.AddMember(name, entry.second, allocator);
        }
        rapidjson::Value detailsName("details", allocator);
        usageJson.AddMember(detailsName, details, allocator);
        rapidjson::Value occurredName("occurred_at_ms", allocator);
        usageJson.AddMember(occurredName, usage.occurredAtMs, allocator);
        if (!usage.currency.empty())
            addString(usageJson, "currency", usage.currency, allocator);
        rapidjson::Value usageName("usage", allocator);
        document.AddMember(usageName, usageJson, allocator);
        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        document.Accept(writer);
        return post("/v1/jobs/" + jobId + "/usage",
                    std::string(buffer.GetString(), buffer.GetSize()));
    }

    FlowUsageResult Client::flowUsage(const std::string &flowId)
    {
        FlowUsageResult result;
        if (flowId.empty()) {
            result.error = "flow id is required";
            return result;
        }
        const HttpResult response = get("/v1/flows/" + flowId + "/usage");
        result.status = response.status;
        result.body = response.body;
        if (!response.ok) {
            result.error = response.error.empty()
                ? "usage query failed: HTTP " + std::to_string(response.status)
                : response.error;
            return result;
        }
        rapidjson::Document document;
        if (!parseJson(response.body, document)) {
            result.error = "invalid usage response";
            return result;
        }
        const auto summaryIt = document.FindMember("summary");
        if (summaryIt == document.MemberEnd() || !summaryIt->value.IsObject()) {
            result.error = "usage response has no summary";
            return result;
        }
        const auto &summary = summaryIt->value;
        auto intField = [&summary](const char *key) -> int {
            const auto it = summary.FindMember(key);
            return it != summary.MemberEnd() && it->value.IsInt()
                ? it->value.GetInt() : 0;
        };
        auto boolField = [&summary](const char *key, bool fallback) -> bool {
            const auto it = summary.FindMember(key);
            return it != summary.MemberEnd() && it->value.IsBool()
                ? it->value.GetBool() : fallback;
        };
        result.attemptCount = intField("attempt_count");
        result.reportedAttempts = intField("reported_attempts");
        result.missingAttempts = intField("missing_attempts");
        result.unreadableAttempts = intField("unreadable_attempts");
        result.unknownMeasureAttempts = intField("unknown_measure_attempts");
        result.measuredAttempts = intField("measured_attempts");
        result.estimatedAttempts = intField("estimated_attempts");
        result.partialAttempts = intField("partial_attempts");
        result.conflictCount = intField("conflict_count");
        result.complete = boolField("complete", false);
        result.needsReview = boolField("needs_review", false);
        result.denominatorComplete = boolField("denominator_complete", false);
        result.historicalUnrecordedAttempts =
            intField("historical_unrecorded_attempts");
        result.comparable = boolField("comparable", true);
        result.statusLabel = stringMember(summary, "status");
        result.usageStatus = stringMember(summary, "usage_status");
        result.currency = stringMember(summary, "currency");
        const auto known = summary.FindMember("known_total");
        if (known != summary.MemberEnd() && known->value.IsInt64()) {
            result.hasKnownTotal = true;
            result.knownTotal = known->value.GetInt64();
        }
        const auto totals = summary.FindMember("totals");
        if (totals != summary.MemberEnd() && totals->value.IsArray()) {
            for (const auto &entry : totals->value.GetArray()) {
                if (!entry.IsObject())
                    continue;
                UsageGroup group;
                group.model = stringMember(entry, "model");
                group.unit = stringMember(entry, "unit");
                group.measure = stringMember(entry, "measure");
                group.currency = stringMember(entry, "currency");
                const auto total = entry.FindMember("total");
                if (total != entry.MemberEnd() && total->value.IsInt64())
                    group.total = total->value.GetInt64();
                const auto attempts = entry.FindMember("attempts");
                if (attempts != entry.MemberEnd() && attempts->value.IsInt())
                    group.attempts = attempts->value.GetInt();
                result.totals.push_back(std::move(group));
            }
        }
        const auto attempts = document.FindMember("attempts");
        if (attempts != document.MemberEnd() && attempts->value.IsArray()) {
            for (const auto &entry : attempts->value.GetArray()) {
                if (!entry.IsObject())
                    continue;
                UsageAttemptInfo info;
                info.jobId = stringMember(entry, "job_id");
                info.leaseId = stringMember(entry, "lease_id");
                info.nodeId = stringMember(entry, "node_id");
                info.runnerId = stringMember(entry, "runner_id");
                info.runtime = stringMember(entry, "runtime");
                info.model = stringMember(entry, "model");
                info.state = stringMember(entry, "state");
                info.decision = stringMember(entry, "decision");
                const auto usage = entry.FindMember("usage");
                if (usage != entry.MemberEnd() && usage->value.IsObject()) {
                    info.usageStatus = stringMember(usage->value, "status");
                    info.source = stringMember(usage->value, "source");
                    info.eventId = stringMember(usage->value, "event_id");
                    info.unit = stringMember(usage->value, "unit");
                    info.measure = stringMember(usage->value, "measure");
                    const auto total = usage->value.FindMember("total");
                    if (total != usage->value.MemberEnd()
                        && total->value.IsInt64()) {
                        info.hasTotal = true;
                        info.total = total->value.GetInt64();
                    }
                }
                const auto conflicts = entry.FindMember("conflicts");
                if (conflicts != entry.MemberEnd() && conflicts->value.IsArray())
                    info.conflictCount = static_cast<int>(conflicts->value.Size());
                result.attempts.push_back(std::move(info));
            }
        }
        result.ok = true;
        return result;
    }

    std::string Client::buildFlow(const std::string &flowName,
                                  const std::string &promptRef,
                                  const takt::sdk::ClientConfig &config,
                                  const std::string &idempotencyKey)
    {
        rapidjson::Document document;
        document.SetObject();
        auto &allocator = document.GetAllocator();

        if (!idempotencyKey.empty())
            addString(document, "idempotency_key", idempotencyKey, allocator);

        rapidjson::Value flow(rapidjson::kObjectType);
        addString(flow, "name", flowName, allocator);

        rapidjson::Value nodes(rapidjson::kArrayType);
        rapidjson::Value node(rapidjson::kObjectType);
        addString(node, "id", "task", allocator);
        addString(node, "agent_id", config.agentId, allocator);
        addString(node, "input_uri", promptRef, allocator);
        nodes.PushBack(node, allocator);
        flow.AddMember("nodes", nodes, allocator);
        document.AddMember("flow", flow, allocator);

        rapidjson::Value agents(rapidjson::kArrayType);
        addAgent(agents, config, config.agentId, promptRef, allocator);
        document.AddMember("agents", agents, allocator);

        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        document.Accept(writer);
        return std::string(buffer.GetString(), buffer.GetSize());
    }

    FlowResult Client::submit(const std::string &flowName,
                              const std::string &promptRef,
                              const std::string &idempotencyKey)
    {
        return submitRequest(buildFlow(flowName, promptRef, config_, idempotencyKey),
                             idempotencyKey);
    }

    FlowResult Client::submitRequest(const std::string &body,
                                     const std::string &idempotencyKey)
    {
        const HttpResult first = post("/v1/flows", body);
        FlowResult result = parseSubmitResponse(first);
        const bool uncertain = uncertainSubmitStatus(first.status)
            || (first.ok && !result.ok);
        if (!result.ok && !idempotencyKey.empty() && uncertain)
        {
            // Retry the exact request once: the server enforces same-key
            // same-digest and returns the original flow or a conflict.
            const HttpResult retry = post("/v1/flows", body);
            FlowResult retried = parseSubmitResponse(retry);
            if (retried.ok) {
                return retried;
            }
            if (definitiveSubmitRejection(retry.status)) {
                retried.rejected = true;
                return retried;
            }
            // A key lookup cannot prove this request matches the stored flow.
            // Keep the submission unconfirmed instead of adopting old results.
            retried.unconfirmed = true;
            if (retried.error.empty())
                retried.error = "submission unconfirmed";
            return retried;
        }
        if (!result.ok) {
            result.rejected = definitiveSubmitRejection(first.status);
            result.unconfirmed = !result.rejected;
        }
        return result;
    }

    std::string Client::buildFlow(const FlowSpec &spec,
                                  const takt::sdk::ClientConfig &config,
                                  const std::string &idempotencyKey)
    {
        rapidjson::Document document;
        document.SetObject();
        auto &allocator = document.GetAllocator();

        if (!idempotencyKey.empty())
            addString(document, "idempotency_key", idempotencyKey, allocator);

        rapidjson::Value flow(rapidjson::kObjectType);
        addString(flow, "name", spec.name, allocator);
        if (spec.maxConcurrency > 0)
            addInt(flow, "max_concurrency", spec.maxConcurrency, allocator);

        rapidjson::Value outputs(rapidjson::kObjectType);
        for (const auto &output : spec.outputs)
        {
            rapidjson::Value ref(rapidjson::kObjectType);
            addString(ref, "from_node", output.second.fromNode, allocator);
            addString(ref, "output", output.second.output, allocator);
            rapidjson::Value name(output.first.c_str(), allocator);
            outputs.AddMember(name, ref, allocator);
        }
        rapidjson::Value outputsName("outputs", allocator);
        flow.AddMember(outputsName, outputs, allocator);

        rapidjson::Value nodes(rapidjson::kArrayType);
        for (const auto &nodeSpec : spec.nodes)
        {
            rapidjson::Value node(rapidjson::kObjectType);
            addString(node, "id", nodeSpec.id, allocator);
            addString(node, "agent_id", nodeSpec.agentId, allocator);

            rapidjson::Value dependsOn(rapidjson::kArrayType);
            for (const auto &dependency : nodeSpec.dependsOn)
                dependsOn.PushBack(stringValue(dependency, allocator), allocator);
            rapidjson::Value dependsName("depends_on", allocator);
            node.AddMember(dependsName, dependsOn, allocator);

            if (!nodeSpec.inputUri.empty())
                addString(node, "input_uri", nodeSpec.inputUri, allocator);

            rapidjson::Value inputs(rapidjson::kObjectType);
            for (const auto &input : nodeSpec.inputs)
            {
                rapidjson::Value ref(rapidjson::kObjectType);
                if (!input.second.uri.empty())
                    addString(ref, "uri", input.second.uri, allocator);
                if (!input.second.fromNode.empty())
                    addString(ref, "from_node", input.second.fromNode, allocator);
                if (!input.second.output.empty())
                    addString(ref, "output", input.second.output, allocator);
                rapidjson::Value name(input.first.c_str(), allocator);
                inputs.AddMember(name, ref, allocator);
            }
            rapidjson::Value inputsName("inputs", allocator);
            node.AddMember(inputsName, inputs, allocator);

            rapidjson::Value nodeOutputs(rapidjson::kArrayType);
            for (const auto &output : nodeSpec.outputs)
                nodeOutputs.PushBack(stringValue(output, allocator), allocator);
            rapidjson::Value nodeOutputsName("outputs", allocator);
            node.AddMember(nodeOutputsName, nodeOutputs, allocator);

            rapidjson::Value requires(rapidjson::kArrayType);
            for (const auto &capability : nodeSpec.requires)
                requires.PushBack(stringValue(capability, allocator), allocator);
            rapidjson::Value requiresName("requires", allocator);
            node.AddMember(requiresName, requires, allocator);

            nodes.PushBack(node, allocator);
        }
        rapidjson::Value nodesName("nodes", allocator);
        flow.AddMember(nodesName, nodes, allocator);
        document.AddMember("flow", flow, allocator);

        rapidjson::Value agents(rapidjson::kArrayType);
        std::vector<std::string> seenAgents;
        for (const auto &nodeSpec : spec.nodes)
        {
            if (std::find(seenAgents.begin(), seenAgents.end(), nodeSpec.agentId)
                != seenAgents.end())
                continue;
            seenAgents.push_back(nodeSpec.agentId);
            addAgent(agents, config, nodeSpec.agentId, nodeSpec.inputUri, allocator);
        }
        document.AddMember("agents", agents, allocator);

        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        document.Accept(writer);
        return std::string(buffer.GetString(), buffer.GetSize());
    }

    FlowResult Client::submitFlow(const FlowSpec &spec,
                                  const std::string &idempotencyKey)
    {
        return submitRequest(buildFlow(spec, config_, idempotencyKey),
                             idempotencyKey);
    }

    FlowResult Client::lookup(const std::string &idempotencyKey)
    {
        FlowResult result;
        if (idempotencyKey.empty())
        {
            result.error = "idempotency key is required";
            return result;
        }
        std::string encoded;
        for (unsigned char c : idempotencyKey)
        {
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9') || c == '-' || c == '_'
                || c == '.' || c == '~')
                encoded.push_back(static_cast<char>(c));
            else
            {
                char buffer[4];
                std::snprintf(buffer, sizeof(buffer), "%%%02X", c);
                encoded += buffer;
            }
        }
        const HttpResult response = get("/v1/flows?key=" + encoded);
        if (!response.ok)
        {
            result.error = response.error.empty()
                ? "lookup failed: HTTP " + std::to_string(response.status)
                : response.error;
            return result;
        }
        rapidjson::Document document;
        if (!parseJson(response.body, document))
        {
            result.error = "invalid lookup response";
            return result;
        }
        result.flowId = stringMember(document, "id");
        result.status = stringMember(document, "status");
        if (result.flowId.empty())
        {
            result.error = "lookup response has no flow id";
            return result;
        }
        result.ok = true;
        return result;
    }

    FlowResult Client::wait(const std::string &flowId)
    {
        FlowResult result;
        result.flowId = flowId;
        if (flowId.empty())
        {
            result.error = "flow id is required";
            return result;
        }

        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::seconds(config_.flowTimeoutSeconds);
        for (;;)
        {
            const auto now = std::chrono::steady_clock::now();
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - now);
            if (remaining.count() <= 0)
            {
                if (result.error.empty())
                    result.error = "flow timeout";
                return result;
            }
            const int requestTimeout = static_cast<int>(
                std::min<long long>(remaining.count(),
                                    config_.requestTimeoutSeconds * 1000LL));
            const HttpResult response = request(
                "GET", "/v1/flows/" + flowId, "", std::max(1, requestTimeout));
            if (!response.ok)
            {
                result.error = response.error.empty()
                                   ? "status request failed: HTTP " +
                                         std::to_string(response.status)
                                   : response.error;
            }
            else
            {
                rapidjson::Document document;
                if (!parseJson(response.body, document))
                {
                    result.error = "invalid flow response";
                }
                else
                {
                    const auto flow = document.FindMember("flow");
                    if (flow != document.MemberEnd())
                        result.status = stringMember(flow->value, "status");

                    if (result.status == "succeeded")
                    {
                        const auto jobs = document.FindMember("jobs");
                        std::map<std::string, std::map<std::string, std::string>>
                            outputsByNode;
                        if (jobs != document.MemberEnd() && jobs->value.IsArray())
                        {
                            for (const auto &job : jobs->value.GetArray())
                            {
                                outputsByNode[stringMember(job, "node_id")] =
                                    stringMapMember(job, "outputs");
                                if (result.resultUri.empty())
                                    result.resultUri =
                                        stringMember(job, "result_uri");
                                const std::string status =
                                    stringMember(job, "artifact_status");
                                auto rank = [](const std::string &value) {
                                    if (value == "missing") return 4;
                                    if (value == "corrupt") return 3;
                                    if (value == "unverified") return 2;
                                    if (value == "available") return 1;
                                    return 0;
                                };
                                if (rank(status) > rank(result.artifactStatus))
                                    result.artifactStatus = status;
                            }
                        }

                        // Resolve the flow's declared outputs by node and
                        // output name so job ordering cannot affect the result.
                        const auto flowIt = document.FindMember("flow");
                        if (flowIt != document.MemberEnd())
                        {
                            const auto spec = flowIt->value.FindMember("spec");
                            if (spec != flowIt->value.MemberEnd())
                            {
                                const auto declared =
                                    spec->value.FindMember("outputs");
                                if (declared != spec->value.MemberEnd()
                                    && declared->value.IsObject())
                                {
                                    for (auto it = declared->value.MemberBegin();
                                         it != declared->value.MemberEnd(); ++it)
                                    {
                                        const std::string fromNode =
                                            stringMember(it->value, "from_node");
                                        const std::string output =
                                            stringMember(it->value, "output");
                                        const auto node =
                                            outputsByNode.find(fromNode);
                                        if (node == outputsByNode.end())
                                            continue;
                                        const auto uri =
                                            node->second.find(output);
                                        if (uri == node->second.end())
                                            continue;
                                        result.outputs.emplace(
                                            std::string(it->name.GetString(),
                                                        it->name.GetStringLength()),
                                            uri->second);
                                    }
                                }
                            }
                        }
                        if (result.artifactStatus == "missing"
                            || result.artifactStatus == "corrupt") {
                            result.ok = false;
                            result.error = "artifact_status: " + result.artifactStatus;
                            return result;
                        }
                        result.ok = true;
                        return result;
                    }
                    if (result.status == "failed" || result.status == "canceled")
                    {
                        const auto jobs = document.FindMember("jobs");
                        if (jobs != document.MemberEnd() && jobs->value.IsArray())
                        {
                            for (const auto &job : jobs->value.GetArray())
                            {
                                const std::string error = stringMember(job, "error");
                                if (!error.empty())
                                {
                                    result.error = error;
                                    break;
                                }
                            }
                        }
                        if (result.error.empty())
                            result.error = "flow " + result.status;
                        return result;
                    }
                }
            }

            const auto after = std::chrono::steady_clock::now();
            if (after >= deadline)
            {
                if (result.error.empty())
                    result.error = "flow timeout";
                return result;
            }
            const auto sleepMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - after);
            std::this_thread::sleep_for(std::chrono::milliseconds(
                std::min<long long>(config_.pollMs, sleepMs.count())));
        }
    }

    std::string Client::artifactKey(const std::string &resultUri)
    {
        static const std::string PREFIX = "artifact://";
        if (resultUri.rfind(PREFIX, 0) != 0)
            return "";
        std::string key = resultUri.substr(PREFIX.size());
        while (!key.empty() && key.front() == '/')
            key.erase(key.begin());
        return key;
    }

    std::string Client::artifactPath(const std::string &artifactDir,
                                     const std::string &resultUri)
    {
        const std::string key = artifactKey(resultUri);
        if (key.empty())
            return "";
        if (!artifactDir.empty() && artifactDir.back() != '/')
            return artifactDir + "/" + key;
        return artifactDir + key;
    }

    std::string Client::extractOutput(const std::string &resultJson)
    {
        rapidjson::Document document;
        if (!parseJson(resultJson, document))
            return "";
        return stringMember(document, "output");
    }
    } // namespace sdk
} // namespace takt