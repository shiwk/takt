#include "takt/controller/controller.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <limits>
#include <set>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <tuple>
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

std::string percentDecode(const std::string& value)
{
    std::string result;
    for (std::size_t i = 0; i < value.size(); ++i) {
        if (value[i] == '%' && i + 2 < value.size()) {
            const std::string hex = value.substr(i + 1, 2);
            char* end = nullptr;
            const long byte = std::strtol(hex.c_str(), &end, 16);
            if (end && *end == '\0') {
                result.push_back(static_cast<char>(byte));
                i += 2;
                continue;
            }
        }
        result.push_back(value[i]);
    }
    return result;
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

std::string jobsWithIntegrity(
    const std::vector<Job>& jobs,
    const std::function<std::string(const Job&)>& statusFor)
{
    std::string body = "[";
    for (std::size_t i = 0; i < jobs.size(); ++i) {
        if (i > 0)
            body += ',';
        rapidjson::Document parsed;
        parsed.Parse(agent::toJson(jobs[i]).c_str());
        if (!parsed.HasParseError() && parsed.IsObject()) {
            parsed.AddMember("artifact_status",
                             rapidjson::Value(statusFor(jobs[i]).c_str(),
                                              parsed.GetAllocator()),
                             parsed.GetAllocator());
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            parsed.Accept(writer);
            body.append(buffer.GetString(), buffer.GetSize());
        } else {
            body += agent::toJson(jobs[i]);
        }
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

std::string stringMapJson(const std::map<std::string, std::string>& values)
{
    std::string body = "{";
    bool first = true;
    for (const auto& entry : values) {
        if (!first)
            body += ',';
        first = false;
        body += quote(entry.first) + ":" + quote(entry.second);
    }
    return body + "}";
}

std::string int64MapJson(const std::map<std::string, std::int64_t>& values)
{
    std::string body = "{";
    bool first = true;
    for (const auto& entry : values) {
        if (!first)
            body += ',';
        first = false;
        body += quote(entry.first) + ":" + std::to_string(entry.second);
    }
    return body + "}";
}

std::string receiptDecision(const agent::Job& job)
{
    if (job.status == agent::JobStatus::Succeeded)
        return "accepted";
    if (job.status == agent::JobStatus::Queued)
        return "retry_scheduled";
    return "failed";
}

// Identical decision body for POST /complete and GET /receipt so the normal
// response and a later receipt lookup cannot disagree.
std::string receiptJson(const agent::Job& job,
                        const std::string& leaseId,
                        bool includeAccepted)
{
    std::string body = "{";
    if (includeAccepted)
        body += "\"accepted\":true,";
    body += "\"job_id\":" + quote(job.id)
        + ",\"lease_id\":" + quote(leaseId)
        + ",\"decision\":" + quote(receiptDecision(job))
        + ",\"status\":" + quote(agent::jobStatusName(job.status))
        + ",\"result_uri\":" + quote(job.resultUri)
        + ",\"result_sha256\":" + quote(job.resultSha256)
        + ",\"result_size\":" + std::to_string(job.resultSize)
        + ",\"outputs\":" + stringMapJson(job.outputs)
        + ",\"output_hashes\":" + stringMapJson(job.outputHashes)
        + ",\"output_sizes\":" + int64MapJson(job.outputSizes)
        + ",\"completion_digest\":" + quote(job.completionDigest)
        + ",\"error\":" + quote(job.error)
        + "}";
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
    if (!jobId.empty() && key.rfind(jobsPrefix, 0) == 0) {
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

std::string usageConflictJson(const agent::UsageConflict& c)
{
    return "{\"reason\":" + quote(c.reason)
        + ",\"job_id\":" + quote(c.jobId)
        + ",\"lease_id\":" + quote(c.leaseId)
        + ",\"existing_source\":" + quote(c.existingSource)
        + ",\"existing_event_id\":" + quote(c.existingEventId)
        + ",\"incoming_source\":" + quote(c.incomingSource)
        + ",\"incoming_event_id\":" + quote(c.incomingEventId)
        + ",\"incoming_total\":"
        + (c.incomingTotal >= 0 ? std::to_string(c.incomingTotal) : "null")
        + ",\"received_at_ms\":" + std::to_string(c.receivedAtMs) + "}";
}

std::string attemptDecision(const agent::Job* receipt,
                            const agent::AttemptDispatch& dispatch)
{
    if (receipt) {
        if (receipt->status == agent::JobStatus::Succeeded)
            return "accepted";
        if (receipt->status == agent::JobStatus::Queued)
            return "retry_scheduled";
        return "failed";
    }
    if (dispatch.state == "completed")
        return "unknown";
    return dispatch.state;
}

std::string buildFlowUsageJson(agent::StateStore& store,
                               const std::string& flowId,
                               std::string& error)
{
    error.clear();
    const auto jobs = store.listJobs(flowId);
    const auto attempts = store.listAttemptDispatches(flowId);
    const auto conflicts = store.listUsageConflicts(flowId);
    std::map<std::string, std::vector<const agent::UsageConflict*>> conflictsByAttempt;
    for (const auto& conflict : conflicts) {
        conflictsByAttempt[conflict.jobId + "\x1f" + conflict.leaseId]
            .push_back(&conflict);
    }

    struct Group {
        __int128 total = 0;
        int count = 0;
    };
    std::map<std::tuple<std::string, std::string, std::string, std::string>, Group> groups;
    std::set<std::string> currencies;
    int reported = 0;
    int missing = 0;
    int unreadableAttempts = 0;
    int unknownMeasure = 0;
    int measured = 0;
    int estimated = 0;
    int partial = 0;
    int attemptCount = static_cast<int>(attempts.size());
    int conflictCount = static_cast<int>(conflicts.size());

    std::string attemptsJson = "[";
    std::string pendingJson = "[";
    bool firstAttempt = true;
    bool firstPending = true;
    for (const auto& dispatch : attempts) {
        agent::UsageData usage;
        std::string usageReadError;
        const agent::UsageReadStatus readStatus = store.readAttemptUsage(
            dispatch.jobId, dispatch.leaseId, usage, &usageReadError);
        const bool hasUsage = readStatus == agent::UsageReadStatus::Recorded;
        const bool unreadable = readStatus == agent::UsageReadStatus::Unreadable;
        agent::Job receipt;
        const bool hasReceipt = store.findAttemptReceipt(
            dispatch.jobId, dispatch.leaseId, receipt);
        const std::string decision = attemptDecision(
            hasReceipt ? &receipt : nullptr, dispatch);
        std::string usageStatus = "missing";
        std::string measure = "unknown";
        bool hasTotal = false;
        std::int64_t total = 0;
        const std::string effectiveModel = usage.model.empty()
            ? dispatch.model : usage.model;
        if (unreadable) {
            ++unreadableAttempts;
            usageStatus = "unreadable";
        } else if (hasUsage) {
            ++reported;
            measure = usage.measure;
            if (measure == "unknown") {
                ++unknownMeasure;
                usageStatus = "unknown";
            } else {
                usageStatus = "reported";
                hasTotal = usage.hasTotal;
                total = usage.total;
                if (measure == "measured") ++measured;
                else if (measure == "estimated") ++estimated;
                else if (measure == "partial") ++partial;
                if (hasTotal) {
                    const std::string model = effectiveModel;
                    const std::string currency = usage.currency.empty()
                        ? "unknown" : usage.currency;
                    auto& group = groups[std::make_tuple(model, usage.unit,
                                                         measure, currency)];
                    group.total += static_cast<__int128>(total);
                    ++group.count;
                }
            }
            currencies.insert(usage.currency);
        } else if (!unreadable) {
            ++missing;
        }
        if (unreadable || !hasUsage || usage.measure == "unknown") {
            if (!firstPending)
                pendingJson += ',';
            firstPending = false;
            pendingJson += "{\"job_id\":" + quote(dispatch.jobId)
                + ",\"lease_id\":" + quote(dispatch.leaseId)
                + ",\"state\":" + quote(dispatch.state)
                + ",\"decision\":" + quote(decision)
                + ",\"reason\":"
                + quote(unreadable ? "usage_record_unreadable"
                                   : (hasUsage ? "unknown_measure" : "missing"))
                + "}";
        }
        if (!firstAttempt)
            attemptsJson += ',';
        firstAttempt = false;
        attemptsJson += "{\"job_id\":" + quote(dispatch.jobId)
            + ",\"lease_id\":" + quote(dispatch.leaseId)
            + ",\"flow_id\":" + quote(dispatch.flowId)
            + ",\"node_id\":" + quote(dispatch.nodeId)
            + ",\"runner_id\":" + quote(dispatch.runnerId)
            + ",\"runtime\":" + quote(dispatch.runtime)
            + ",\"model\":" + quote(dispatch.model)
            + ",\"state\":" + quote(dispatch.state)
            + ",\"decision\":" + quote(decision)
            + ",\"started_at_ms\":" + std::to_string(dispatch.startedAtMs)
            + ",\"usage\":{";
        if (unreadable) {
            attemptsJson += "\"status\":\"unreadable\","
                            "\"measure\":\"unknown\",\"total\":null,"
                            "\"error\":\"existing usage record is unreadable; "
                            "manual review required\","
                            "\"currency\":\"unknown\"";
        } else if (hasUsage) {
            attemptsJson += "\"status\":" + quote(usageStatus)
                + ",\"source\":" + quote(usage.source)
                + ",\"event_id\":" + quote(usage.eventId)
                + ",\"model\":" + quote(effectiveModel)
                + ",\"unit\":" + quote(usage.unit)
                + ",\"measure\":" + quote(usage.measure)
                + ",\"total\":"
                + (usage.hasTotal ? std::to_string(usage.total) : "null")
                + ",\"details\":" + int64MapJson(usage.details)
                + ",\"occurred_at_ms\":" + std::to_string(usage.occurredAtMs)
                + ",\"received_at_ms\":" + std::to_string(usage.receivedAtMs)
                + ",\"currency\":"
                + quote(usage.currency.empty() ? "unknown" : usage.currency);
        } else {
            attemptsJson += "\"status\":\"missing\",\"measure\":\"unknown\","
                            "\"total\":null,\"currency\":\"unknown\"";
        }
        attemptsJson += "},\"conflicts\":[";
        const auto foundConflicts = conflictsByAttempt.find(
            dispatch.jobId + "\x1f" + dispatch.leaseId);
        if (foundConflicts != conflictsByAttempt.end()) {
            bool firstConflict = true;
            for (const auto* conflict : foundConflicts->second) {
                if (!firstConflict)
                    attemptsJson += ',';
                firstConflict = false;
                attemptsJson += usageConflictJson(*conflict);
            }
        }
        attemptsJson += "]}";
    }
    attemptsJson += "]";
    pendingJson += "]";

    std::string totalsJson = "[";
    bool firstGroup = true;
    bool overflow = false;
    bool hasSingleTotal = groups.size() == 1;
    std::int64_t knownTotal = 0;
    for (const auto& entry : groups) {
        if (entry.second.total > static_cast<__int128>(
                std::numeric_limits<std::int64_t>::max())) {
            overflow = true;
            break;
        }
        if (!firstGroup)
            totalsJson += ',';
        firstGroup = false;
        const std::int64_t amount = static_cast<std::int64_t>(entry.second.total);
        if (hasSingleTotal)
            knownTotal = amount;
        totalsJson += "{\"model\":" + quote(std::get<0>(entry.first))
            + ",\"unit\":" + quote(std::get<1>(entry.first))
            + ",\"measure\":" + quote(std::get<2>(entry.first))
            + ",\"currency\":" + quote(std::get<3>(entry.first))
            + ",\"total\":" + std::to_string(amount)
            + ",\"attempts\":" + std::to_string(entry.second.count) + "}";
    }
    totalsJson += "]";
    if (overflow) {
        error = "usage summary overflow";
        return {};
    }

    long long jobAttempts = 0;
    for (const auto& job : jobs)
        jobAttempts += job.attempts;
    const long long unrecorded = std::max<long long>(
        0, jobAttempts - static_cast<long long>(attempts.size()));
    const bool denominatorComplete = unrecorded == 0;
    const bool comparable = groups.size() <= 1;
    const bool complete = attemptCount > 0 && denominatorComplete
        && missing == 0 && unreadableAttempts == 0 && unknownMeasure == 0
        && estimated == 0 && partial == 0 && conflictCount == 0 && !overflow;
    const bool needsReview = conflictCount > 0 || unreadableAttempts > 0;
    const std::string statusLabel = complete ? "complete"
        : (conflictCount > 0 ? "conflict"
            : (unreadableAttempts > 0 ? "needs_review" : "incomplete"));
    const std::string usageStatus = attemptCount == 0 ? "no_attempts"
        : (unreadableAttempts > 0 ? "needs_review"
            : (reported == 0 ? "unavailable"
                             : (complete ? "complete" : "partial")));
    std::set<std::string> groupCurrencies;
    for (const auto& entry : groups)
        groupCurrencies.insert(std::get<3>(entry.first));
    std::string currencyLabel = "unknown";
    if (groupCurrencies.size() == 1)
        currencyLabel = *groupCurrencies.begin();
    else if (groupCurrencies.size() > 1)
        currencyLabel = "mixed";

    std::string conflictsJson = "[";
    bool firstConflict = true;
    for (const auto& conflict : conflicts) {
        if (!firstConflict)
            conflictsJson += ',';
        firstConflict = false;
        conflictsJson += usageConflictJson(conflict);
    }
    conflictsJson += "]";

    return "{\"flow_id\":" + quote(flowId)
        + ",\"summary\":{"
        + "\"attempt_count\":" + std::to_string(attemptCount)
        + ",\"reported_attempts\":" + std::to_string(reported)
        + ",\"missing_attempts\":" + std::to_string(missing)
        + ",\"unreadable_attempts\":" + std::to_string(unreadableAttempts)
        + ",\"unknown_measure_attempts\":" + std::to_string(unknownMeasure)
        + ",\"measured_attempts\":" + std::to_string(measured)
        + ",\"estimated_attempts\":" + std::to_string(estimated)
        + ",\"partial_attempts\":" + std::to_string(partial)
        + ",\"conflict_count\":" + std::to_string(conflictCount)
        + ",\"complete\":" + (complete ? "true" : "false")
        + ",\"needs_review\":" + (needsReview ? "true" : "false")
        + ",\"status\":" + quote(statusLabel)
        + ",\"usage_status\":" + quote(usageStatus)
        + ",\"denominator_complete\":" + (denominatorComplete ? "true" : "false")
        + ",\"historical_unrecorded_attempts\":" + std::to_string(unrecorded)
        + ",\"comparable\":" + (comparable ? "true" : "false")
        + ",\"known_total\":"
        + (hasSingleTotal ? std::to_string(knownTotal) : "null")
        + ",\"totals\":" + totalsJson
        + ",\"currency\":" + quote(currencyLabel)
        + ",\"pending_attempts\":" + pendingJson
        + ",\"conflicts\":" + conflictsJson
        + "},\"attempts\":" + attemptsJson + "}";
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
    scheduler_->setArtifactInputValidator(
        [this](const std::string& uri, const std::string& sha256,
               std::int64_t size) -> std::string {
            if (uri.rfind("artifact://", 0) != 0)
                return {};
            if (sha256.empty())
                return "artifact has no verified hash";
            return verifyArtifact(config_.artifactDir, uri, sha256, size, "", "");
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

    scheduler_->recover();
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
        std::set<std::int64_t> sizes;
    };
    for (const Job& job : store_->listJobs()) {
        std::map<std::string, ExpectedArtifact> byUri;
        if (!job.resultUri.empty()) {
            ExpectedArtifact& entry = byUri[job.resultUri];
            entry.uri = job.resultUri;
            entry.names.insert("result");
            if (!job.resultSha256.empty())
                entry.hashes.insert(job.resultSha256);
            if (job.resultSize >= 0)
                entry.sizes.insert(job.resultSize);
        }
        for (const auto& output : job.outputs) {
            ExpectedArtifact& entry = byUri[output.second];
            entry.uri = output.second;
            entry.names.insert(output.first);
            const auto hash = job.outputHashes.find(output.first);
            if (hash != job.outputHashes.end() && !hash->second.empty())
                entry.hashes.insert(hash->second);
            const auto size = job.outputSizes.find(output.first);
            if (size != job.outputSizes.end() && size->second >= 0)
                entry.sizes.insert(size->second);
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
            if (item.second.hashes.size() > 1 || item.second.sizes.size() > 1) {
                issues.push_back("conflicting expected hashes or sizes for adopted artifact "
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
            if (!item.second.hashes.empty() || !item.second.sizes.empty()) {
                const std::string body((std::istreambuf_iterator<char>(input)),
                                       std::istreambuf_iterator<char>());
                const bool hashBad = !item.second.hashes.empty()
                    && http::sha256Hex(body) != *item.second.hashes.begin();
                const bool sizeBad = !item.second.sizes.empty()
                    && static_cast<std::int64_t>(body.size())
                        != *item.second.sizes.begin();
                if (hashBad || sizeBad)
                    issues.push_back("corrupt adopted artifact " + uri
                                     + " (job " + job.id + ", output " + label + ")");
            }
        }
    }
    return issues;
}

std::string Controller::artifactStatus(const agent::Job& job) const
{
    if (job.status != agent::JobStatus::Succeeded)
        return "checking";
    if (config_.artifactDir.empty())
        return "unverified";
    bool pendingOutputs = false;
    if (const auto flow = store_->getFlow(job.flowId)) {
        for (const auto& node : flow->spec.nodes) {
            if (node.id != job.nodeId)
                continue;
            for (const std::string& name : node.outputs) {
                if (!job.outputs.count(name))
                    pendingOutputs = true;
            }
            break;
        }
    }
    for (const std::string& name : job.declaredOutputs) {
        if (!job.outputs.count(name))
            pendingOutputs = true;
    }

    struct Expect {
        std::set<std::string> hashes;
        std::set<std::int64_t> sizes;
        bool unverified = false;
    };
    std::map<std::string, Expect> expected;
    std::set<std::string> uris;
    for (const auto& output : job.outputs) {
        uris.insert(output.second);
        Expect& entry = expected[output.second];
        const auto hash = job.outputHashes.find(output.first);
        if (hash == job.outputHashes.end() || hash->second.empty())
            entry.unverified = true;
        else
            entry.hashes.insert(hash->second);
        const auto size = job.outputSizes.find(output.first);
        if (size != job.outputSizes.end() && size->second >= 0)
            entry.sizes.insert(size->second);
    }
    if (!job.resultUri.empty()) {
        uris.insert(job.resultUri);
        Expect& entry = expected[job.resultUri];
        bool matchedOutput = false;
        for (const auto& output : job.outputs) {
            if (output.second == job.resultUri) {
                matchedOutput = true;
                break;
            }
        }
        if (!job.resultSha256.empty())
            entry.hashes.insert(job.resultSha256);
        else if (!matchedOutput)
            entry.unverified = true;
        if (job.resultSize >= 0)
            entry.sizes.insert(job.resultSize);
    }
    if (uris.empty())
        return pendingOutputs ? "unverified" : "available";
    std::string worst = pendingOutputs ? "unverified" : "available";
    auto rank = [](const std::string& status) {
        if (status == "missing") return 4;
        if (status == "corrupt") return 3;
        if (status == "unverified") return 2;
        return 1;
    };
    for (const std::string& uri : uris) {
        static const std::string prefix = "artifact://";
        std::string status = "available";
        const Expect& entry = expected[uri];
        if (uri.rfind(prefix, 0) != 0) {
            status = "unverified";
        } else if (entry.hashes.size() > 1 || entry.sizes.size() > 1) {
            status = "corrupt";
        } else if (entry.hashes.empty() || entry.unverified) {
            status = "unverified";
        } else {
            const std::string key = uri.substr(prefix.size());
            std::ifstream input(artifactPath(config_.artifactDir, key),
                                std::ios::binary);
            if (!input) {
                status = "missing";
            } else {
                const std::string body((std::istreambuf_iterator<char>(input)),
                                       std::istreambuf_iterator<char>());
                const bool sizeMismatch = !entry.sizes.empty()
                    && static_cast<std::int64_t>(body.size()) != *entry.sizes.begin();
                const bool hashMismatch =
                    http::sha256Hex(body) != *entry.hashes.begin();
                status = (sizeMismatch || hashMismatch) ? "corrupt" : "available";
            }
        }
        if (rank(status) > rank(worst))
            worst = status;
    }
    return worst;
}

std::string Controller::artifactAvailabilityError(const std::string& key) const
{
    const std::string uri = "artifact://" + key;
    bool adopted = false;
    bool unverified = false;
    std::set<std::string> hashes;
    std::set<std::int64_t> sizes;
    for (const Job& job : store_->listJobs()) {
        bool matchedOutput = false;
        for (const auto& output : job.outputs) {
            if (output.second != uri)
                continue;
            adopted = true;
            matchedOutput = true;
            const auto hash = job.outputHashes.find(output.first);
            if (hash == job.outputHashes.end() || hash->second.empty())
                unverified = true;
            else
                hashes.insert(hash->second);
            const auto size = job.outputSizes.find(output.first);
            if (size != job.outputSizes.end() && size->second >= 0)
                sizes.insert(size->second);
        }
        if (job.resultUri == uri) {
            adopted = true;
            if (!job.resultSha256.empty())
                hashes.insert(job.resultSha256);
            else if (!matchedOutput)
                unverified = true;
            if (job.resultSize >= 0)
                sizes.insert(job.resultSize);
        }
    }
    if (!adopted)
        return {};
    if (unverified || hashes.empty())
        return "artifact has no verified hash";
    if (hashes.size() > 1)
        return "artifact has conflicting recorded hashes";
    if (sizes.size() > 1)
        return "artifact has conflicting recorded sizes";
    std::ifstream input(artifactPath(config_.artifactDir, key), std::ios::binary);
    if (!input)
        return {};
    const std::string body((std::istreambuf_iterator<char>(input)),
                           std::istreambuf_iterator<char>());
    if (!sizes.empty()
        && static_cast<std::int64_t>(body.size()) != *sizes.begin())
        return "artifact corrupt";
    if (http::sha256Hex(body) != *hashes.begin())
        return "artifact corrupt";
    return {};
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
                const std::string integrity = artifactAvailabilityError(key);
                if (!integrity.empty())
                    return errorResponse(409, integrity);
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
            && request.method == "GET") {
            const std::string key = percentDecode(queryParam(target.second, "key"));
            if (key.empty())
                return errorResponse(400, "key is required");
            const auto flow = store_->findFlowByIdempotencyKey(key);
            if (!flow)
                return errorResponse(404, "flow not found for key");
            return jsonResponse(200, agent::toJson(*flow));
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
                        + ",\"jobs\":" + jobsWithIntegrity(
                            scheduler_->listJobs(flowId),
                            [this](const Job& job) { return artifactStatus(job); })
                        + "}");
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

            if (segments.size() == 4 && segments[3] == "usage"
                && request.method == "GET") {
                if (!scheduler_->getFlow(flowId))
                    return errorResponse(404, "flow not found");
                std::string error;
                const std::string body = buildFlowUsageJson(*store_, flowId, error);
                if (!error.empty())
                    return errorResponse(500, error);
                return jsonResponse(200, body);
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
            int renewSeq = 0;
            if (!scheduler_->heartbeatJob(
                    segments[2], runnerId, leaseId, &leaseExpiresAtMs, &renewSeq))
                return errorResponse(409, "lease is no longer valid");
            return jsonResponse(
                200,
                "{\"accepted\":true,\"lease_id\":" + quote(leaseId)
                    + ",\"lease_expires_at_ms\":"
                    + std::to_string(leaseExpiresAtMs)
                    + ",\"renew_seq\":" + std::to_string(renewSeq) + "}");
        }

        if (segments.size() == 4 && segments[0] == "v1" && segments[1] == "jobs"
            && segments[3] == "usage" && request.method == "POST") {
            std::string duplicateError;
            if (!agent::validateJsonNoDuplicateKeys(request.body, duplicateError))
                return errorResponse(400, duplicateError);
            const rapidjson::Document document = agent::parseJsonObject(request.body);
            const std::string runnerId = agent::jsonString(document, "runner_id");
            if (runnerId.empty())
                return errorResponse(400, "runner_id is required");
            const std::string leaseId = agent::jsonString(document, "lease_id");
            if (leaseId.empty())
                return errorResponse(400, "lease_id is required");
            const auto usageIt = document.FindMember("usage");
            if (usageIt == document.MemberEnd())
                return errorResponse(400, "usage is required");
            agent::UsageData usage;
            std::string usageError;
            if (!agent::parseUsageObject(usageIt->value, usage, usageError))
                return errorResponse(400, usageError);
            agent::UsageConflict conflict;
            std::string recordError;
            const agent::UsageRecordOutcome outcome = store_->recordAttemptUsage(
                segments[2], leaseId, runnerId, usage, clock_->nowMs(),
                &conflict, &recordError);
            if (outcome == agent::UsageRecordOutcome::Recorded) {
                return jsonResponse(
                    200,
                    "{\"accepted\":true,\"result\":\"recorded\",\"job_id\":"
                        + quote(segments[2]) + ",\"lease_id\":" + quote(leaseId)
                        + "}");
            }
            if (outcome == agent::UsageRecordOutcome::Duplicate) {
                return jsonResponse(
                    200,
                    "{\"accepted\":true,\"result\":\"duplicate\",\"job_id\":"
                        + quote(segments[2]) + ",\"lease_id\":" + quote(leaseId)
                        + ",\"deduplicated\":true}");
            }
            if (outcome == agent::UsageRecordOutcome::Conflict) {
                return jsonResponse(
                    409,
                    "{\"accepted\":false,\"result\":\"conflict\",\"reason\":"
                        + quote(conflict.reason) + ",\"job_id\":"
                        + quote(segments[2]) + ",\"lease_id\":" + quote(leaseId)
                        + "}");
            }
            if (outcome == agent::UsageRecordOutcome::WrongExecutor) {
                return jsonResponse(
                    409,
                    "{\"accepted\":false,\"result\":\"wrong_executor\","
                    "\"error\":\"runner_id does not own this attempt\"}");
            }
            if (outcome == agent::UsageRecordOutcome::Invalid) {
                return errorResponse(400, recordError.empty()
                    ? "usage is invalid" : recordError);
            }
            if (outcome == agent::UsageRecordOutcome::UnreadableExisting) {
                return jsonResponse(
                    409,
                    "{\"accepted\":false,\"result\":\"existing_usage_unreadable\","
                    "\"error\":\"existing usage record is unreadable; "
                    "manual review required\"}");
            }
            return errorResponse(404, "attempt not found");
        }

        if (segments.size() == 4 && segments[0] == "v1" && segments[1] == "jobs"
            && segments[3] == "receipt" && request.method == "GET") {
            const std::string leaseId = queryParam(target.second, "lease_id");
            if (leaseId.empty())
                return errorResponse(400, "lease_id is required");
            agent::Job receiptJob;
            bool foundReceipt = store_->findAttemptReceipt(
                segments[2], leaseId, receiptJob);
            if (!foundReceipt) {
                const auto current = store_->getJob(segments[2]);
                if (!current)
                    return errorResponse(404, "job not found");
                if (current->completedLeaseId != leaseId)
                    return errorResponse(404, "no receipt for this lease");
                receiptJob = *current;
            }

            return jsonResponse(200, receiptJson(receiptJob, leaseId, false));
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
                    if (!namedOutputs.emplace(
                            std::string(it->name.GetString(),
                                        it->name.GetStringLength()),
                            std::move(output)).second)
                        return errorResponse(400, "duplicate output name");
                }
            }
            // Replays compare the attempt identity and original request first;
            // the historical receipt decision is returned even if the adopted
            // artifact bytes were later damaged. Only a new completion checks
            // the current artifact files.
            agent::Job existingReceipt;
            if (!store_->findAttemptReceipt(segments[2], leaseId, existingReceipt)) {
                if (!expectedSha.empty() || expectedSize >= 0) {
                    const std::string mismatch = verifyArtifact(
                        config_.artifactDir, resultUri, expectedSha, expectedSize,
                        segments[2], leaseId);
                    if (!mismatch.empty())
                        return errorResponse(409, mismatch);
                }
                for (const auto& entry : namedOutputs) {
                    const std::string mismatch = verifyArtifact(
                        config_.artifactDir, entry.second.uri,
                        entry.second.sha256, entry.second.size,
                        segments[2], leaseId);
                    if (!mismatch.empty())
                        return errorResponse(409, mismatch);
                }
            }

            const agent::CompleteResult result = scheduler_->complete(
                segments[2],
                runnerId,
                leaseId,
                agent::jsonBool(document, "success", false),
                resultUri,
                expectedSha,
                expectedSize,
                namedOutputs,
                agent::jsonString(document, "error"));

            if (!result.accepted) {
                return jsonResponse(
                    409,
                    "{\"accepted\":false,\"reason\":" + quote(result.reason) + "}");
            }
            agent::Job receiptJob;
            if (!store_->findAttemptReceipt(segments[2], leaseId, receiptJob)) {
                const auto current = store_->getJob(segments[2]);
                if (current && current->completedLeaseId == leaseId)
                    receiptJob = *current;
                else
                    return jsonResponse(200, "{\"accepted\":true}");
            }
            return jsonResponse(200, receiptJson(receiptJob, leaseId, true));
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