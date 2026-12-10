#include "takt/client.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address_v4.hpp>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <chrono>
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

    std::string stringMember(const rapidjson::Value &object, const char *key)
    {
        if (!object.IsObject())
            return "";
        const auto it = object.FindMember(key);
        if (it == object.MemberEnd() || !it->value.IsString())
            return "";
        return std::string(it->value.GetString(), it->value.GetStringLength());
    }

    bool parseJson(const std::string &text, rapidjson::Document &document)
    {
        document.Parse(text.c_str(), text.size());
        return !document.HasParseError() && document.IsObject();
    }
}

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

    std::string Client::buildFlow(const std::string &flowName,
                                  const std::string &promptRef,
                                  const ClientConfig &config,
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

        rapidjson::Value agent(rapidjson::kObjectType);
        addString(agent, "id", config.agentId, allocator);
        addString(agent, "runtime", config.runtime, allocator);
        addString(agent, "model", config.model, allocator);
        addString(agent, "prompt_ref", promptRef, allocator);
        agent.AddMember("policy", policy, allocator);

        rapidjson::Value agents(rapidjson::kArrayType);
        agents.PushBack(agent, allocator);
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
        FlowResult result;
        const std::string body =
            buildFlow(flowName, promptRef, config_, idempotencyKey);
        const HttpResult response = post("/v1/flows", body);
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
                        if (jobs != document.MemberEnd() && jobs->value.IsArray())
                        {
                            for (const auto &job : jobs->value.GetArray())
                            {
                                result.resultUri = stringMember(job, "result_uri");
                                if (!result.resultUri.empty())
                                    break;
                            }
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