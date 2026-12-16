#include "takt/controller/controller.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <set>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/http/sha256.hpp"

namespace takt::controller {
namespace {

using agent::Job;
using agent::RunnerInfo;

std::string quote(const std::string& value)
{
    rapidjson::Document document;
    document.SetString(value.c_str(),
                       static_cast<rapidjson::SizeType>(value.size()),
                       document.GetAllocator());
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

http::Response errorResponse(int status, const std::string& message)
{
    return {status, "{\"error\":" + quote(message) + "}", "application/json"};
}

http::Response jsonResponse(int status, const std::string& body)
{
    return {status, body, "application/json"};
}

std::pair<std::string, std::string> splitTarget(const std::string& target)
{
    const auto position = target.find('?');
    if (position == std::string::npos)
        return {target, {}};
    return {target.substr(0, position), target.substr(position + 1)};
}

std::vector<std::string> splitPath(const std::string& path)
{
    std::vector<std::string> segments;
    std::size_t start = 0;
    while (start < path.size()) {
        const std::size_t slash = path.find('/', start);
        const std::size_t end = slash == std::string::npos ? path.size() : slash;
        if (end > start)
            segments.push_back(path.substr(start, end - start));
        if (slash == std::string::npos)
            break;
        start = slash + 1;
    }
    return segments;
}

std::string queryParam(const std::string& query, const std::string& key)
{
    std::size_t start = 0;
    while (start <= query.size()) {
        const std::size_t end = query.find('&', start);
        const std::string part = query.substr(
            start, end == std::string::npos ? std::string::npos : end - start);
        const std::size_t equals = part.find('=');
        if (equals != std::string::npos && part.substr(0, equals) == key)
            return part.substr(equals + 1);
        if (end == std::string::npos)
            break;
        start = end + 1;
    }
    return {};
}

std::string jobsArray(const std::vector<Job>& jobs)
{
    std::string body = "[";
    for (std::size_t i = 0; i < jobs.size(); ++i) {
        if (i > 0)
            body += ',';
        body += agent::toJson(jobs[i]);
    }
    body += ']';
    return body;
}

std::string waitingArray(const std::vector<agent::WaitingJob>& waiting)
{
    std::string body = "[";
    for (std::size_t i = 0; i < waiting.size(); ++i) {
        if (i > 0)
            body += ',';
        body += "{\"job_id\":" + quote(waiting[i].jobId)
            + ",\"flow_id\":" + quote(waiting[i].flowId)
            + ",\"node_id\":" + quote(waiting[i].nodeId)
            + ",\"reason\":" + quote(waiting[i].reason) + "}";
    }
    body += ']';
    return body;
}

std::string eventsArray(const std::vector<agent::Event>& events)
{
    std::string body = "[";
    for (std::size_t i = 0; i < events.size(); ++i) {
        if (i > 0)
            body += ',';
        body += agent::toJson(events[i]);
    }
    body += ']';
    return body;
}

bool artifactKey(const std::vector<std::string>& segments, std::string& key)
{
    key.clear();
    for (std::size_t i = 2; i < segments.size(); ++i) {
        const std::string& segment = segments[i];
        if (segment.empty() || segment == "." || segment == "..")
            return false;
        if (segment.find('\\') != std::string::npos)
            return false;
        if (!key.empty())
            key += '/';
        key += segment;
    }
    return !key.empty();
}

std::string artifactPath(const std::string& root, const std::string& key)
{
    if (root.empty() || key.empty())
        return {};
    if (root.back() == '/')
        return root + key;
    return root + "/" + key;
}

bool artifactDigest(const std::string& root,
                    const std::string& uri,
                    std::string& sha256,
                    std::int64_t& size)
{
    static const std::string prefix = "artifact://";
    if (uri.rfind(prefix, 0) != 0 || root.empty())
        return false;
    const std::string key = uri.substr(prefix.size());
    if (key.empty() || key.front() == '/' || key.find("..") != std::string::npos
        || key.find('\\') != std::string::npos)
        return false;
    std::ifstream input(artifactPath(root, key), std::ios::binary);
    if (!input)
        return false;
    const std::string body((std::istreambuf_iterator<char>(input)),
                           std::istreambuf_iterator<char>());
    sha256 = http::sha256Hex(body);
    size = static_cast<std::int64_t>(body.size());
    return true;
}

// Returns an empty string when the stored bytes match the report, or a
// human-readable reason otherwise. Non-artifact URIs have no stored bytes to
// verify and are accepted.
std::string verifyArtifact(const std::string& root,
                           const std::string& uri,
                           const std::string& expectedSha,
                           std::int64_t expectedSize,
                           const std::string& jobId,
                           const std::string& leaseId)
{
    static const std::string prefix = "artifact://";
    if (uri.rfind(prefix, 0) != 0)
        return {};
    const std::string key = uri.substr(prefix.size());
    if (key.empty() || key.front() == '/' || key.find("..") != std::string::npos
        || key.find('\\') != std::string::npos)
        return "invalid artifact uri";
    if (root.empty())
        return "artifact storage is disabled";

    // Result keys written by the runner are jobs/<job>/<lease>/result.json.
    // Do not let one job adopt another job's artifact under that layout.
    static const std::string jobsPrefix = "jobs/";
    if (key.rfind(jobsPrefix, 0) == 0) {
        const std::string rest = key.substr(jobsPrefix.size());
        const std::size_t firstSlash = rest.find('/');
        const std::string ownerJob = rest.substr(0, firstSlash);
        if (ownerJob.rfind("job", 0) == 0 && ownerJob != jobId)
            return "artifact does not belong to this job";
        if (firstSlash != std::string::npos) {
            const std::string afterJob = rest.substr(firstSlash + 1);
            const std::size_t secondSlash = afterJob.find('/');
            const std::string ownerLease = afterJob.substr(0, secondSlash);
            if (ownerLease.rfind("lease", 0) == 0 && ownerLease != leaseId)
                return "artifact does not belong to this lease";
        }
    }

    std::ifstream input(artifactPath(root, key), std::ios::binary);
    if (!input)
        return "artifact is not stored";
    const std::string body((std::istreambuf_iterator<char>(input)),
                           std::istreambuf_iterator<char>());
    if (expectedSize >= 0
        && static_cast<std::int64_t>(body.size()) != expectedSize)
        return "artifact size does not match the report";
    if (!expectedSha.empty() && http::sha256Hex(body) != expectedSha)
        return "artifact hash does not match the report";
    return {};
}

const RunnerInfo* findRunner(const std::vector<RunnerInfo>& runners, const std::string& id)
{
    for (const RunnerInfo& runner : runners) {
        if (runner.id == id)
            return &runner;
    }
    return nullptr;
}

} // namespace

Controller::Controller(Config config,
                       std::shared_ptr<agent::Clock> clock,
                       std::shared_ptr<agent::StateStore> store)
    : config_(config)
    , clock_(std::move(clock))
    , store_(std::move(store))
    , registry_(std::make_shared<agent::AgentRegistry>())
{
    if (!clock_)
        clock_ = std::make_shared<agent::SystemClock>();
    if (!store_)
        store_ = std::make_shared<agent::InMemoryStore>();

    agent::SchedulerConfig schedulerConfig;
    schedulerConfig.maxConcurrency = config_.maxConcurrency;
    schedulerConfig.leaseMs = static_cast<agent::Timestamp>(config_.leaseSeconds) * 1000;
    schedulerConfig.maxAttempts = config_.maxAttempts;
    schedulerConfig.retryBackoffMs = config_.retryBackoffMs;
    schedulerConfig.maxBackoffMs = config_.maxBackoffMs;
    schedulerConfig.runtimeCaps = config_.runtimeCaps;
    schedulerConfig.modelCaps = config_.modelCaps;

    scheduler_ = std::make_shared<agent::Scheduler>(
        store_, registry_, schedulerConfig, clock_);
    scheduler_->setArtifactDigestResolver(
        [this](const std::string& uri, std::string& sha256, std::int64_t& size) {
            return artifactDigest(config_.artifactDir, uri, sha256, size);
        });

    if (!config_.artifactDir.empty()) {
        std::error_code error;
        std::filesystem::create_directories(config_.artifactDir, error);
        if (error || !std::filesystem::is_directory(config_.artifactDir))
            throw std::runtime_error(
                "cannot create artifact directory: " + config_.artifactDir);
    }

    http::ServerOptions serverOptions;
    serverOptions.maxBodyBytes = config_.maxBodyBytes;
    server_ = std::make_unique<http::HttpServer>(
        config_.host,
        config_.port,
        [this](const http::Request& request) { return handle(request); },
        serverOptions);
}

Controller::~Controller()
{
    stop();
}

void Controller::start()
{
    if (running_.load())
        return;

    server_->start();
    running_.store(true);
    for (const std::string& issue : verifyAdoptedArtifacts())
        std::cerr << "takt_controller: " << issue << '\n';

    if (config_.tickMs > 0) {
        ticker_ = std::thread([this, lastPrune = std::chrono::steady_clock::now()]() mutable {
            while (running_.load()) {
                for (int slept = 0; slept < config_.tickMs && running_.load(); slept += 10) {
                    const int slice = std::min(10, config_.tickMs - slept);
                    std::this_thread::sleep_for(std::chrono::milliseconds(slice));
                }
                if (!running_.load())
                    break;
                scheduler_->tick();
                if (config_.artifactRetentionSeconds > 0) {
                    const auto now = std::chrono::steady_clock::now();
                    if (now - lastPrune >= std::chrono::seconds(60)) {
                        pruneArtifacts(std::chrono::seconds(
                            config_.artifactRetentionSeconds));
                        lastPrune = now;
                    }
                }
            }
        });
    }
}

std::vector<std::string> Controller::verifyAdoptedArtifacts() const
{
    std::vector<std::string> issues;
    if (config_.artifactDir.empty())
        return issues;
    struct ExpectedArtifact {
        std::string uri;
        std::set<std::string> names;
        std::set<std::string> hashes;
    };
    for (const Job& job : store_->listJobs()) {
        std::map<std::string, ExpectedArtifact> byUri;
        if (!job.resultUri.empty()) {
            ExpectedArtifact& entry = byUri[job.resultUri];
            entry.uri = job.resultUri;
            entry.names.insert("result");
        }
        for (const auto& output : job.outputs) {
            ExpectedArtifact& entry = byUri[output.second];
            entry.uri = output.second;
            entry.names.insert(output.first);
            const auto hash = job.outputHashes.find(output.first);
            if (hash != job.outputHashes.end() && !hash->second.empty())
                entry.hashes.insert(hash->second);
        }
        for (const auto& item : byUri) {
            const std::string& uri = item.first;
            static const std::string prefix = "artifact://";
            if (uri.rfind(prefix, 0) != 0)
                continue;
            const std::string key = uri.substr(prefix.size());
            if (key.empty() || key.find("..") != std::string::npos)
                continue;
            std::string label;
            for (const std::string& name : item.second.names)
                label += (label.empty() ? "" : ",") + name;
            if (item.second.hashes.size() > 1) {
                issues.push_back("conflicting expected hashes for adopted artifact "
                                 + uri + " (job " + job.id + ", output " + label + ")");
                continue;
            }
            std::ifstream input(artifactPath(config_.artifactDir, key),
                                std::ios::binary);
            if (!input) {
                issues.push_back("missing adopted artifact " + uri
                                 + " (job " + job.id + ", output " + label + ")");
                continue;
            }
            if (!item.second.hashes.empty()) {
                const std::string body((std::istreambuf_iterator<char>(input)),
                                       std::istreambuf_iterator<char>());
                if (http::sha256Hex(body) != *item.second.hashes.begin())
                    issues.push_back("corrupt adopted artifact " + uri
                                     + " (job " + job.id + ", output " + label + ")");
            }
        }
    }
    return issues;
}

std::size_t Controller::pruneArtifacts(std::chrono::seconds retention)
{
    if (config_.artifactDir.empty())
        return 0;
    const std::filesystem::path root(config_.artifactDir);
    std::error_code error;
    if (!std::filesystem::is_directory(root, error))
        return 0;

    std::set<std::string> referenced;
    const auto addReference = [&referenced](const std::string& uri) {
        static const std::string prefix = "artifact://";
        if (uri.rfind(prefix, 0) == 0)
            referenced.insert(uri.substr(prefix.size()));
    };
    for (const Job& job : store_->listJobs()) {
        addReference(job.resultUri);
        addReference(job.inputUri);
        addReference(job.promptRef);
        for (const auto& output : job.outputs)
            addReference(output.second);
        for (const auto& input : job.inputs)
            addReference(input.second);
    }

    const auto now = std::filesystem::file_time_type::clock::now();
    std::vector<std::filesystem::path> emptyDirectories;
    std::size_t removed = 0;
    for (std::filesystem::recursive_directory_iterator it(root, error), end;
         it != end; it.increment(error)) {
        if (error)
            break;
        const std::filesystem::path path = it->path();
        if (it->is_directory()) {
            emptyDirectories.push_back(path);
            continue;
        }
        if (!it->is_regular_file())
            continue;
        const std::string key = std::filesystem::relative(path, root).generic_string();
        if (referenced.count(key))
            continue;

        const auto age = now - it->last_write_time();
        const bool temporary =
            path.filename().string().find(".tmp.") != std::string::npos;
        if (!temporary && age < retention)
            continue;
        if (std::filesystem::remove(path, error))
            ++removed;
        error.clear();
    }

    std::sort(emptyDirectories.begin(), emptyDirectories.end(),
              [](const std::filesystem::path& left,
                 const std::filesystem::path& right) {
                  return left.string().size() > right.string().size();
              });
    for (const auto& directory : emptyDirectories) {
        std::error_code ignored;
        std::filesystem::remove(directory, ignored);
    }
    return removed;
}

void Controller::stop()
{
    if (!running_.exchange(false))
        return;
    if (ticker_.joinable())
        ticker_.join();
    server_->stop();
}

std::uint16_t Controller::port() const
{
    return server_->port();
}

const std::string& Controller::host() const
{
    return server_->host();
}

http::Response Controller::handle(const http::Request& request)
{
    try {
        const auto target = splitTarget(request.target);
        const std::vector<std::string> segments = splitPath(target.first);

        if (segments.size() >= 3 && segments[0] == "v1"
            && segments[1] == "artifacts") {
            std::string key;
            if (!artifactKey(segments, key))
                return errorResponse(400, "invalid artifact key");
            if (config_.artifactDir.empty())
                return errorResponse(503, "artifact storage is disabled");
            const std::string path = artifactPath(config_.artifactDir, key);

            if (request.method == "PUT") {
                std::error_code error;
                std::filesystem::create_directories(
                    std::filesystem::path(path).parent_path(), error);
                if (error)
                    return errorResponse(500, "cannot create artifact directory");

                const std::string temporary = path + ".tmp." + agent::newId("upload");
                {
                    std::ofstream output(
                        temporary, std::ios::binary | std::ios::trunc);
                    if (!output)
                        return errorResponse(500, "cannot open artifact");
                    output.write(request.body.data(),
                                 static_cast<std::streamsize>(request.body.size()));
                    if (!output) {
                        std::filesystem::remove(temporary, error);
                        return errorResponse(500, "cannot write artifact");
                    }
                }
                if (::link(temporary.c_str(), path.c_str()) == 0) {
                    std::filesystem::remove(temporary, error);
                    return jsonResponse(
                        200,
                        "{\"uri\":" + quote("artifact://" + key)
                            + ",\"sha256\":" + quote(http::sha256Hex(request.body))
                            + ",\"size\":" + std::to_string(request.body.size()) + "}");
                }
                const int linkError = errno;
                std::filesystem::remove(temporary, error);
                if (linkError != EEXIST)
                    return errorResponse(500, "cannot commit artifact");

                std::ifstream existing(path, std::ios::binary);
                if (!existing)
                    return errorResponse(500, "cannot read existing artifact");
                const std::string existingBody(
                    (std::istreambuf_iterator<char>(existing)),
                    std::istreambuf_iterator<char>());
                if (existingBody == request.body)
                    return jsonResponse(
                        200,
                        "{\"uri\":" + quote("artifact://" + key)
                            + ",\"sha256\":"
                            + quote(http::sha256Hex(request.body))
                            + ",\"size\":" + std::to_string(request.body.size())
                            + "}");
                return errorResponse(409, "artifact already exists with different content");
            }

            if (request.method == "GET") {
                std::ifstream input(path, std::ios::binary);
                if (!input)
                    return errorResponse(404, "artifact not found");
                const std::string body(
                    (std::istreambuf_iterator<char>(input)),
                    std::istreambuf_iterator<char>());
                return {200, body, "application/octet-stream", true};
            }

            return errorResponse(405, "method not allowed");
        }

        if (segments.size() == 2 && segments[0] == "v1" && segments[1] == "health"
            && request.method == "GET") {
            const std::string body = "{\"status\":\"ok\",\"jobs\":"
                + std::to_string(store_->listJobs().size())
                + ",\"agents\":" + std::to_string(registry_->list().size())
                + ",\"runners\":" + std::to_string(store_->listRunners().size()) + "}";
            return jsonResponse(200, body);
        }

        if (segments.size() == 2 && segments[0] == "v1" && segments[1] == "agents"
            && request.method == "GET") {
            std::string body = "{\"agents\":[";
            const auto agents = registry_->list();
            for (std::size_t i = 0; i < agents.size(); ++i) {
                if (i > 0)
                    body += ',';
                body += agent::toJson(agents[i]);
            }
            body += "]}";
            return jsonResponse(200, body);
        }

        if (segments.size() == 2 && segments[0] == "v1" && segments[1] == "flows"
            && request.method == "POST") {
            const rapidjson::Document document = agent::parseJsonObject(request.body);
            const agent::SubmitRequest submit = agent::submitRequestFromJson(document);
            const agent::Flow flow = scheduler_->submitFlow(
                submit.flow, submit.agents, submit.idempotencyKey);
            return jsonResponse(201, agent::toJson(flow));
        }

        if (segments.size() >= 3 && segments[0] == "v1" && segments[1] == "flows") {
            const std::string& flowId = segments[2];

            if (segments.size() == 3 && request.method == "GET") {
                const auto flow = scheduler_->getFlow(flowId);
                if (!flow)
                    return errorResponse(404, "flow not found");
                return jsonResponse(
                    200,
                    "{\"flow\":" + agent::toJson(*flow)
                        + ",\"jobs\":" + jobsArray(scheduler_->listJobs(flowId)) + "}");
            }

            if (segments.size() == 4 && segments[3] == "events"
                && request.method == "GET") {
                if (!scheduler_->getFlow(flowId))
                    return errorResponse(404, "flow not found");

                std::uint64_t after = 0;
                const std::string afterText = queryParam(target.second, "after");
                if (!afterText.empty()) {
                    try {
                        std::size_t consumed = 0;
                        after = std::stoull(afterText, &consumed);
                        if (consumed != afterText.size())
                            throw std::invalid_argument("trailing characters");
                    } catch (const std::exception&) {
                        return errorResponse(400, "after must be an unsigned integer");
                    }
                }

                return jsonResponse(
                    200,
                    "{\"events\":" + eventsArray(scheduler_->listEvents(flowId, after)) + "}");
            }

            if (segments.size() == 4 && segments[3] == "cancel"
                && request.method == "POST") {
                const auto flow = scheduler_->getFlow(flowId);
                if (!flow)
                    return errorResponse(404, "flow not found");
                if (agent::isTerminal(flow->status))
                    return errorResponse(409, "flow is already terminal");
                if (!scheduler_->cancelFlow(flowId))
                    return errorResponse(409, "flow could not be canceled");
                return jsonResponse(200, "{\"canceled\":true}");
            }
        }

        if (segments.size() == 3 && segments[0] == "v1" && segments[1] == "runners"
            && segments[2] == "register" && request.method == "POST") {
            const rapidjson::Document document = agent::parseJsonObject(request.body);
            const std::string id = agent::jsonString(document, "id");
            if (id.empty())
                return errorResponse(400, "runner id is required");

            RunnerInfo runner;
            runner.id = id;
            runner.slots = std::max(1, agent::jsonInt(document, "slots", 1));
            runner.runtime = agent::jsonString(document, "runtime");
            runner.protocolVersion = agent::jsonInt(document, "protocol_version", 0);
            runner.capabilities = agent::jsonStringArray(document, "capabilities");
            runner.lastHeartbeatMs = clock_->nowMs();
            store_->upsertRunner(runner);
            return jsonResponse(200, agent::toJson(runner));
        }

        if (segments.size() == 2 && segments[0] == "v1" && segments[1] == "runners"
            && request.method == "GET") {
            std::string body = "{\"runners\":[";
            const auto runners = store_->listRunners();
            for (std::size_t i = 0; i < runners.size(); ++i) {
                if (i > 0)
                    body += ',';
                body += agent::toJson(runners[i]);
            }
            body += "]}";
            return jsonResponse(200, body);
        }

        if (segments.size() == 4 && segments[0] == "v1" && segments[1] == "runners"
            && segments[3] == "heartbeat" && request.method == "POST") {
            const std::string& runnerId = segments[2];
            const auto runners = store_->listRunners();
            const RunnerInfo* found = findRunner(runners, runnerId);
            if (!found)
                return errorResponse(404, "runner not found");

            RunnerInfo runner = *found;
            if (!request.body.empty()) {
                const rapidjson::Document document = agent::parseJsonObject(request.body);
                runner.slots = std::max(1, agent::jsonInt(document, "slots", runner.slots));
                const std::string runtime = agent::jsonString(document, "runtime");
                if (!runtime.empty())
                    runner.runtime = runtime;
                runner.protocolVersion =
                    agent::jsonInt(document, "protocol_version", runner.protocolVersion);
                if (document.HasMember("capabilities"))
                    runner.capabilities =
                        agent::jsonStringArray(document, "capabilities");
            }
            runner.lastHeartbeatMs = clock_->nowMs();
            store_->upsertRunner(runner);
            return jsonResponse(200, agent::toJson(runner));
        }

        if (segments.size() == 4 && segments[0] == "v1" && segments[1] == "runners"
            && segments[3] == "lease" && request.method == "POST") {
            const std::string& runnerId = segments[2];
            const auto runners = store_->listRunners();
            if (!findRunner(runners, runnerId))
                return errorResponse(404, "runner not found");

            int slots = 1;
            if (!request.body.empty()) {
                const rapidjson::Document document = agent::parseJsonObject(request.body);
                slots = std::max(1, agent::jsonInt(document, "slots", slots));
            }

            const auto jobs = scheduler_->claim(runnerId, slots);
            const auto waiting = scheduler_->waitingJobs(runnerId);
            return jsonResponse(
                200,
                "{\"jobs\":" + jobsArray(jobs)
                    + ",\"waiting\":" + waitingArray(waiting) + "}");
        }

        if (segments.size() == 4 && segments[0] == "v1" && segments[1] == "jobs"
            && segments[3] == "heartbeat" && request.method == "POST") {
            const rapidjson::Document document = agent::parseJsonObject(request.body);
            const std::string runnerId = agent::jsonString(document, "runner_id");
            if (runnerId.empty())
                return errorResponse(400, "runner_id is required");
            const std::string leaseId = agent::jsonString(document, "lease_id");
            if (leaseId.empty())
                return errorResponse(400, "lease_id is required");

            agent::Timestamp leaseExpiresAtMs = 0;
            if (!scheduler_->heartbeatJob(
                    segments[2], runnerId, leaseId, &leaseExpiresAtMs))
                return errorResponse(409, "lease is no longer valid");
            return jsonResponse(
                200,
                "{\"accepted\":true,\"lease_id\":" + quote(leaseId)
                    + ",\"lease_expires_at_ms\":"
                    + std::to_string(leaseExpiresAtMs) + "}");
        }

        if (segments.size() == 4 && segments[0] == "v1" && segments[1] == "jobs"
            && segments[3] == "complete" && request.method == "POST") {
            const rapidjson::Document document = agent::parseJsonObject(request.body);
            const std::string runnerId = agent::jsonString(document, "runner_id");
            if (runnerId.empty())
                return errorResponse(400, "runner_id is required");
            const std::string leaseId = agent::jsonString(document, "lease_id");
            if (leaseId.empty())
                return errorResponse(400, "lease_id is required");

            const std::string resultUri =
                agent::jsonString(document, "result_uri");
            const std::string expectedSha =
                agent::jsonString(document, "result_sha256");
            const std::int64_t expectedSize =
                agent::jsonInt64(document, "result_size", -1);
            if (!expectedSha.empty() || expectedSize >= 0) {
                const std::string mismatch = verifyArtifact(
                    config_.artifactDir, resultUri, expectedSha, expectedSize,
                    segments[2], leaseId);
                if (!mismatch.empty())
                    return errorResponse(409, mismatch);
            }

            std::map<std::string, agent::CompletionOutput> namedOutputs;
            const auto outputsIt = document.FindMember("outputs");
            if (outputsIt != document.MemberEnd()) {
                if (!outputsIt->value.IsObject())
                    return errorResponse(400, "outputs must be an object");
                for (auto it = outputsIt->value.MemberBegin();
                     it != outputsIt->value.MemberEnd(); ++it) {
                    if (!it->value.IsObject())
                        return errorResponse(400, "each output must be an object");
                    agent::CompletionOutput output;
                    output.uri = agent::jsonString(it->value, "uri");
                    output.sha256 = agent::jsonString(it->value, "sha256");
                    output.size = agent::jsonInt64(it->value, "size", -1);
                    const std::string mismatch = verifyArtifact(
                        config_.artifactDir, output.uri, output.sha256, output.size,
                        segments[2], leaseId);
                    if (!mismatch.empty())
                        return errorResponse(409, mismatch);
                    if (!namedOutputs.emplace(
                            std::string(it->name.GetString(),
                                        it->name.GetStringLength()),
                            std::move(output)).second)
                        return errorResponse(400, "duplicate output name");
                }
            }

            const agent::CompleteResult result = scheduler_->complete(
                segments[2],
                runnerId,
                leaseId,
                agent::jsonBool(document, "success", false),
                resultUri,
                expectedSha,
                namedOutputs,
                agent::jsonString(document, "error"));

            if (!result.accepted) {
                return jsonResponse(
                    409,
                    "{\"accepted\":false,\"reason\":" + quote(result.reason) + "}");
            }
            return jsonResponse(200, "{\"accepted\":true}");
        }

        return errorResponse(404, "not found");
    } catch (const agent::JsonError& error) {
        return errorResponse(400, error.what());
    } catch (const std::invalid_argument& error) {
        return errorResponse(400, error.what());
    } catch (const std::exception&) {
        return errorResponse(500, "internal error");
    }
}

} // namespace takt::controller