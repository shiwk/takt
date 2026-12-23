#include "takt/agent/scheduler.hpp"

#include "takt/agent/json.hpp"
#include "takt/agent/task_envelope.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <set>
#include <stdexcept>

namespace takt::agent {
namespace {

std::string submissionDigest(const FlowSpec& spec, const AgentRegistry& registry)
{
    std::string canonical = toJson(spec);
    canonical += "\n";
    for (const FlowNode& node : spec.nodes) {
        const auto agent = registry.get(node.agentId);
        canonical += agent ? toJson(*agent) : std::string();
        canonical += "\n";
    }
    return canonical;
}

// Empty when the runner satisfies the job's capability and protocol floor.
bool hasCapabilityPrefix(const std::set<std::string>& capabilities,
                         const std::string& prefix)
{
    for (const std::string& capability : capabilities) {
        if (capability.rfind(prefix, 0) == 0)
            return true;
    }
    return false;
}

} // namespace

std::string completionRequestDigest(
    const std::string& jobId,
    const std::string& leaseId,
    const std::string& runnerId,
    bool success,
    const std::string& resultUri,
    const std::string& resultSha256,
    std::int64_t resultSize,
    const std::map<std::string, CompletionOutput>& outputs,
    const std::string& error)
{
    auto add = [](std::string& out, const std::string& value) {
        out += std::to_string(value.size());
        out += ':';
        out += value;
        out += ';';
    };
    std::string canonical = "completion.v1;";
    add(canonical, jobId);
    add(canonical, leaseId);
    add(canonical, runnerId);
    canonical += success ? "success;" : "failure;";
    add(canonical, resultUri);
    add(canonical, resultSha256);
    canonical += std::to_string(resultSize) + ";";
    add(canonical, error);
    canonical += std::to_string(outputs.size()) + ";";
    for (const auto& entry : outputs) {
        add(canonical, entry.first);
        add(canonical, entry.second.uri);
        add(canonical, entry.second.sha256);
        canonical += std::to_string(entry.second.size) + ";";
    }
    return canonical;
}

namespace {

std::string capabilityMismatch(const Job& job,
                               int runnerProtocolVersion,
                               const std::set<std::string>& runnerCapabilities)
{
    for (const std::string& required : job.requiredCapabilities) {
        if (!runnerCapabilities.count(required))
            return "missing capability " + required;
        if (required == "task-envelope.v1"
            && runnerProtocolVersion < kTaskProtocolVersion)
            return "runner protocol is older than task-envelope.v1";
    }
    const bool strictIsolation =
        (!job.policy.sandbox.empty() && job.policy.sandbox != "workspace-write")
        || (!job.policy.network.empty() && job.policy.network != "none");
    const bool declaresSandbox = hasCapabilityPrefix(runnerCapabilities, "sandbox:");
    const bool declaresNetwork = hasCapabilityPrefix(runnerCapabilities, "network:");
    if ((strictIsolation || declaresSandbox) && !job.policy.sandbox.empty()
        && !runnerCapabilities.count("sandbox:" + job.policy.sandbox))
        return "runner cannot enforce sandbox " + job.policy.sandbox;
    if ((strictIsolation || declaresNetwork) && !job.policy.network.empty()
        && !runnerCapabilities.count("network:" + job.policy.network))
        return "runner cannot enforce network " + job.policy.network;
    return {};
}

const FlowNode* findNode(const FlowSpec& spec, const std::string& nodeId)
{
    for (const FlowNode& node : spec.nodes) {
        if (node.id == nodeId)
            return &node;
    }
    return nullptr;
}

std::string jsonQuote(const std::string& value)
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

std::string queuedData(const std::string& nodeId)
{
    return "{\"node\":" + jsonQuote(nodeId) + "}";
}

std::string startedData(const std::string& runner, int attempt)
{
    return "{\"runner\":" + jsonQuote(runner) + ",\"attempt\":" + std::to_string(attempt) + "}";
}

std::string succeededData(const std::string& resultUri)
{
    return "{\"result_uri\":" + jsonQuote(resultUri) + "}";
}

std::string retryData(int attempt, Timestamp availableAtMs, const std::string& error)
{
    return "{\"attempt\":" + std::to_string(attempt)
        + ",\"available_at_ms\":" + std::to_string(availableAtMs)
        + ",\"error\":" + jsonQuote(error) + "}";
}

std::string failedData(const std::string& error)
{
    return "{\"error\":" + jsonQuote(error) + "}";
}

std::string leaseExpiredData(const std::string& previousRunner, int attempt)
{
    return "{\"previous_runner\":" + jsonQuote(previousRunner)
        + ",\"attempt\":" + std::to_string(attempt) + "}";
}

std::string canceledData(const std::string& reason)
{
    return "{\"reason\":" + jsonQuote(reason) + "}";
}

} // namespace

void Scheduler::recordLockWait(std::atomic<std::uint64_t>& calls,
                               std::atomic<std::uint64_t>& totalNs,
                               std::atomic<std::uint64_t>& maxNs,
                               const std::chrono::steady_clock::time_point& started)
{
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - started).count();
    const std::uint64_t value = elapsed > 0
        ? static_cast<std::uint64_t>(elapsed) : 0;
    calls.fetch_add(1);
    totalNs.fetch_add(value);
    std::uint64_t observed = maxNs.load();
    while (value > observed
           && !maxNs.compare_exchange_weak(observed, value)) {
    }
}

std::vector<std::string> Scheduler::reclaimedLeaseKeys() const
{
    std::lock_guard<std::mutex> lock(reclaimedMutex_);
    return std::vector<std::string>(reclaimedLeaseKeys_.begin(),
                                    reclaimedLeaseKeys_.end());
}

LockWaitSnapshot Scheduler::lockWaitSnapshot() const
{
    LockWaitSnapshot snapshot;
    snapshot.claimCalls = claimLockCalls_.load();
    snapshot.claimTotalNs = claimLockTotalNs_.load();
    snapshot.claimMaxNs = claimLockMaxNs_.load();
    snapshot.heartbeatCalls = heartbeatLockCalls_.load();
    snapshot.heartbeatTotalNs = heartbeatLockTotalNs_.load();
    snapshot.heartbeatMaxNs = heartbeatLockMaxNs_.load();
    snapshot.tickCalls = tickLockCalls_.load();
    snapshot.tickTotalNs = tickLockTotalNs_.load();
    snapshot.tickMaxNs = tickLockMaxNs_.load();
    return snapshot;
}

Scheduler::Scheduler(std::shared_ptr<StateStore> store,
                     std::shared_ptr<AgentRegistry> registry,
                     SchedulerConfig config,
                     std::shared_ptr<Clock> clock)
    : store_(std::move(store))
    , registry_(std::move(registry))
    , config_(std::move(config))
    , clock_(std::move(clock))
{
    if (!store_ || !registry_ || !clock_)
        throw std::invalid_argument("Scheduler dependencies must not be null");
    if (config_.maxAttempts < 1)
        config_.maxAttempts = 1;
    if (config_.leaseMs <= 0)
        config_.leaseMs = 60'000;
    if (config_.retryBackoffMs < 0)
        config_.retryBackoffMs = 0;
    if (config_.maxBackoffMs < config_.retryBackoffMs)
        config_.maxBackoffMs = config_.retryBackoffMs;
}

void Scheduler::setArtifactDigestResolver(ArtifactDigestResolver resolver)
{
    std::lock_guard<std::mutex> lock(mutex_);
    artifactResolver_ = std::move(resolver);
}

void Scheduler::setArtifactInputValidator(ArtifactInputValidator validator)
{
    std::lock_guard<std::mutex> lock(mutex_);
    artifactInputValidator_ = std::move(validator);
}

Flow Scheduler::submitFlow(const FlowSpec& spec,
                           const std::vector<AgentSpec>& agents,
                           const std::string& idempotencyKey)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const Timestamp now = clock_->nowMs();

    // Resolve this request against a read-only overlay: a rejected, conflicting
    // or replayed submission must not mutate the shared registry.
    AgentRegistry requestRegistry;
    for (const AgentSpec& existingAgent : registry_->list())
        requestRegistry.add(existingAgent);
    for (const AgentSpec& agent : agents)
        requestRegistry.add(agent);

    // The digest covers the flow definition and the resolved agent snapshot,
    // so reusing a key with different content is a conflict instead of a
    // silent return of the earlier flow.
    const std::string requestDigest = submissionDigest(spec, requestRegistry);
    if (!idempotencyKey.empty()) {
        Flow existing;
        std::string existingDigest;
        if (store_->findFlowRequest(idempotencyKey, existing, existingDigest)) {
            if (!existingDigest.empty() && existingDigest != requestDigest)
                throw std::invalid_argument(
                    "idempotency key was already used with a different request");
            return existing;
        }
    }

    const ValidationResult validation = validateFlow(spec, requestRegistry);
    if (!validation.ok)
        throw std::invalid_argument(validation.error);

    Flow flow;
    flow.id = newId("flow");
    flow.spec = spec;
    flow.status = FlowStatus::Queued;
    flow.createdAtMs = now;
    flow.updatedAtMs = now;
    std::vector<Job> jobs;
    jobs.reserve(spec.nodes.size());
    std::vector<Event> events;
    events.push_back(makeEvent(
        "flow.submitted", flow.id, "",
        "{\"nodes\":" + std::to_string(spec.nodes.size()) + "}"));

    for (const FlowNode& node : spec.nodes) {
        const auto agent = requestRegistry.get(node.agentId);
        if (!agent)
            throw std::invalid_argument("unknown agent: " + node.agentId);

        Job job;
        job.id = newId("job");
        job.flowId = flow.id;
        job.nodeId = node.id;
        job.agentSpecId = node.agentId;
        job.runtime = agent->runtime;
        job.model = agent->model;
        job.promptRef = agent->promptRef;
        job.policy = agent->policy;
        job.status = node.dependsOn.empty() ? JobStatus::Queued : JobStatus::Blocked;
        job.priority = node.priority;
        job.attempts = 0;
        job.maxAttempts = node.maxAttempts > 0 ? node.maxAttempts : config_.maxAttempts;
        job.availableAtMs = now;
        job.createdAtMs = now;
        job.updatedAtMs = now;
        job.inputUri = node.inputUri;
        job.requiredCapabilities = node.requiredCapabilities;
        if (node.outputs.size() > 1
            && std::find(job.requiredCapabilities.begin(),
                         job.requiredCapabilities.end(),
                         "named-outputs.v1") == job.requiredCapabilities.end())
            job.requiredCapabilities.push_back("named-outputs.v1");
        job.declaredOutputs = node.outputs;
        if (!node.inputUri.empty()) {
            job.inputs["input"] = node.inputUri;
            if (artifactResolver_
                && node.inputUri.rfind("artifact://", 0) == 0) {
                std::string digest;
                std::int64_t size = -1;
                if (!artifactResolver_(node.inputUri, digest, size))
                    throw std::invalid_argument(
                        "input artifact is not readable: " + node.inputUri);
                if (!digest.empty())
                    job.inputHashes["input"] = digest;
                if (size >= 0)
                    job.inputSizes["input"] = size;
            }
        }
        for (const auto& input : node.inputs) {
            if (input.second.uri.empty())
                continue;
            job.inputs[input.first] = input.second.uri;
            std::string digest = input.second.sha256;
            if (digest.empty() && artifactResolver_
                && input.second.uri.rfind("artifact://", 0) == 0) {
                std::int64_t size = -1;
                if (!artifactResolver_(input.second.uri, digest, size))
                    throw std::invalid_argument(
                        "input artifact is not readable: " + input.second.uri);
                if (size >= 0)
                    job.inputSizes[input.first] = size;
            } else if (digest.empty() && artifactResolver_) {
                // Non-artifact URIs have no stored bytes to resolve.
            }
            if (!digest.empty())
                job.inputHashes[input.first] = digest;
        }
        job.idempotencyKey = flow.id + "/" + node.id;
        jobs.push_back(job);

        if (job.status == JobStatus::Queued)
            events.push_back(makeEvent(
                "job.queued", flow.id, job.id, queuedData(node.id)));
    }

    store_->createFlowBundle(flow, jobs, events, idempotencyKey, requestDigest);
    // Only a successful new submission publishes its agent definitions.
    for (const AgentSpec& agent : agents)
        registry_->add(agent);
    return flow;
}

std::vector<Job> Scheduler::claim(const std::string& runnerId, int slots)
{
    const auto lockStarted = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(mutex_);
    recordLockWait(claimLockCalls_, claimLockTotalNs_, claimLockMaxNs_, lockStarted);
    reclaimExpiredLocked();

    const Timestamp now = clock_->nowMs();
    if (slots <= 0)
        return {};

    std::string runnerRuntime;
    int runnerProtocolVersion = 0;
    bool runnerFound = false;
    std::set<std::string> runnerCapabilities;
    for (const RunnerInfo& runner : store_->listRunners()) {
        if (runner.id == runnerId) {
            runnerFound = true;
            runnerRuntime = runner.runtime;
            runnerProtocolVersion = runner.protocolVersion;
            runnerCapabilities.insert(runner.capabilities.begin(),
                                      runner.capabilities.end());
            break;
        }
    }

    int runningTotal = 0;
    std::map<std::string, int> runningByRuntime;
    std::map<std::string, int> runningByModel;
    std::map<std::string, int> runningByFlow;

    for (const Job& job : store_->listRunningJobs()) {
        ++runningTotal;
        ++runningByRuntime[job.runtime];
        ++runningByModel[job.model];
        ++runningByFlow[job.flowId];
    }

    if (config_.maxConcurrency > 0 && runningTotal >= config_.maxConcurrency)
        return {};

    std::vector<Job> candidates;
    for (const Job& job : store_->listQueuedJobs(now)) {
        if (job.attempts < job.maxAttempts) {
            if (!runnerRuntime.empty() && !job.runtime.empty()
                && job.runtime != runnerRuntime)
                continue;
            if (runnerFound && !capabilityMismatch(
                    job, runnerProtocolVersion, runnerCapabilities).empty())
                continue;
            candidates.push_back(job);
        }
    }

    std::sort(candidates.begin(), candidates.end(), [](const Job& left, const Job& right) {
        if (left.priority != right.priority)
            return left.priority > right.priority;
        if (left.createdAtMs != right.createdAtMs)
            return left.createdAtMs < right.createdAtMs;
        return left.id < right.id;
    });

    std::vector<Job> claimed;
    std::set<std::string> touchedFlows;
    for (const Job& candidate : candidates) {
        if (static_cast<int>(claimed.size()) >= slots)
            break;
        if (config_.maxConcurrency > 0 && runningTotal >= config_.maxConcurrency)
            break;

        const auto runtimeCap = config_.runtimeCaps.find(candidate.runtime);
        if (runtimeCap != config_.runtimeCaps.end() && runtimeCap->second > 0
            && runningByRuntime[candidate.runtime] >= runtimeCap->second) {
            continue;
        }

        const auto modelCap = config_.modelCaps.find(candidate.model);
        if (modelCap != config_.modelCaps.end() && modelCap->second > 0
            && runningByModel[candidate.model] >= modelCap->second) {
            continue;
        }

        const auto flow = store_->getFlow(candidate.flowId);
        if (flow && flow->spec.maxConcurrency > 0
            && runningByFlow[candidate.flowId] >= flow->spec.maxConcurrency) {
            continue;
        }

        // A downstream job becomes claimable only when every named input can
        // be resolved from an adopted predecessor output.
        std::map<std::string, std::string> resolvedInputs;
        std::map<std::string, std::string> resolvedHashes;
        std::map<std::string, std::int64_t> resolvedSizes;
        if (!flow)
            continue;
        const std::vector<Job> flowJobs = store_->listJobs(candidate.flowId);
        if (!resolveInputsLocked(
                *flow, candidate, flowJobs, resolvedInputs, resolvedHashes,
                resolvedSizes))
            continue;

        const std::string leaseId = newId("lease");
        if (!store_->tryMarkRunning(
                candidate.id, runnerId, leaseId, now, config_.leaseMs))
            continue;

        const auto updated = store_->getJob(candidate.id);
        if (!updated)
            continue;

        Job claimedJob = *updated;
        claimedJob.inputs = resolvedInputs;
        claimedJob.inputHashes = resolvedHashes;
        claimedJob.inputSizes = resolvedSizes;
        store_->updateJob(claimedJob);

        claimed.push_back(claimedJob);
        touchedFlows.insert(updated->flowId);
        ++runningTotal;
        ++runningByRuntime[updated->runtime];
        ++runningByModel[updated->model];
        ++runningByFlow[updated->flowId];
        appendEvent("job.started", updated->flowId, updated->id,
                    startedData(runnerId, updated->attempts));
    }

    // Leasing a job moves its flow from queued to running even when the
    // controller timer is disabled.
    for (const std::string& flowId : touchedFlows)
        updateFlowStatusLocked(flowId);

    return claimed;
}

std::vector<WaitingJob> Scheduler::waitingJobs(const std::string& runnerId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::string runnerRuntime;
    int protocolVersion = 0;
    bool runnerFound = false;
    std::set<std::string> capabilities;
    for (const RunnerInfo& runner : store_->listRunners()) {
        if (runner.id == runnerId) {
            runnerFound = true;
            runnerRuntime = runner.runtime;
            protocolVersion = runner.protocolVersion;
            capabilities.insert(runner.capabilities.begin(),
                                runner.capabilities.end());
            break;
        }
    }

    std::vector<WaitingJob> waiting;
    if (!runnerFound)
        return waiting;
    for (const Job& job : store_->listQueuedJobs(clock_->nowMs())) {
        if (job.status != JobStatus::Queued)
            continue;
        if (!runnerRuntime.empty() && !job.runtime.empty()
            && job.runtime != runnerRuntime)
            continue;
        const std::string reason = capabilityMismatch(
            job, protocolVersion, capabilities);
        if (reason.empty())
            continue;
        waiting.push_back({job.id, job.flowId, job.nodeId, reason});
    }
    return waiting;
}

CompleteResult Scheduler::complete(const std::string& jobId,
                                   const std::string& runnerId,
                                   const std::string& leaseId,
                                   bool success,
                                   const std::string& resultUri,
                                   const std::string& error)
{
    return complete(jobId, runnerId, leaseId, success, resultUri, std::string{},
                    std::int64_t{-1},
                    std::map<std::string, CompletionOutput>{}, error);
}

CompleteResult Scheduler::complete(const std::string& jobId,
                                   const std::string& runnerId,
                                   const std::string& leaseId,
                                   bool success,
                                   const std::string& resultUri,
                                   const std::string& resultSha256,
                                   const std::string& error)
{
    return complete(jobId, runnerId, leaseId, success, resultUri, resultSha256,
                    std::int64_t{-1},
                    std::map<std::string, CompletionOutput>{}, error);
}

CompleteResult Scheduler::complete(const std::string& jobId,
                                   const std::string& runnerId,
                                   const std::string& leaseId,
                                   bool success,
                                   const std::string& resultUri,
                                   const std::string& resultSha256,
                                   const std::map<std::string, CompletionOutput>& namedOutputs,
                                   const std::string& error)
{
    return complete(jobId, runnerId, leaseId, success, resultUri, resultSha256,
                    std::int64_t{-1}, namedOutputs, error);
}

CompleteResult Scheduler::complete(const std::string& jobId,
                                   const std::string& runnerId,
                                   const std::string& leaseId,
                                   bool success,
                                   const std::string& resultUri,
                                   const std::string& resultSha256,
                                   std::int64_t resultSize,
                                   const std::map<std::string, CompletionOutput>& namedOutputs,
                                   const std::string& error)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const Timestamp now = clock_->nowMs();

    const std::string requestDigest = completionRequestDigest(
        jobId, leaseId, runnerId, success, resultUri, resultSha256, resultSize,
        namedOutputs, error);
    Job receipt;
    if (store_->findAttemptReceipt(jobId, leaseId, receipt)) {
        if (!receipt.completionDigest.empty()) {
            if (receipt.completionDigest == requestDigest)
                return {true, {}};
            return {false, "completion receipt conflicts with the accepted result"};
        }
        const bool acceptedSuccess = receipt.status == JobStatus::Succeeded;
        const std::string acceptedResult = acceptedSuccess ? receipt.resultUri : "";
        const std::string acceptedError = acceptedSuccess ? "" : receipt.error;
        if (acceptedSuccess == success && acceptedResult == resultUri
            && acceptedError == error)
            return {true, {}};
        return {false, "completion receipt conflicts with the accepted result"};
    }
    const auto existing = store_->getJob(jobId);
    if (!existing)
        return {false, "job not found"};

    // The adopted outputs of a successful attempt are the attempt's result
    // URI under each declared name. A node that declares outputs must not
    // report success without one; otherwise downstream input resolution would
    // silently accept an empty value.
    std::map<std::string, std::string> outputs;
    std::map<std::string, std::int64_t> outputSizes;
    const auto flow = existing ? store_->getFlow(existing->flowId) : std::nullopt;
    const FlowNode* node = flow ? findNode(flow->spec, existing->nodeId) : nullptr;
    if (success && node) {
        if (!namedOutputs.empty()) {
            std::set<std::string> declared(node->outputs.begin(), node->outputs.end());
            for (const auto& named : namedOutputs) {
                if (!declared.count(named.first))
                    return {false, "completion reports undeclared output '" + named.first + "'"};
                if (!named.second.uri.empty()) {
                    outputs[named.first] = named.second.uri;
                    if (named.second.size >= 0)
                        outputSizes[named.first] = named.second.size;
                }
            }
            for (const std::string& name : node->outputs) {
                const auto found = namedOutputs.find(name);
                if (found == namedOutputs.end() || found->second.uri.empty())
                    return {false, "completion is missing declared output '" + name + "'"};
            }
            if (!resultUri.empty()) {
                bool matches = false;
                const CompletionOutput* matched = nullptr;
                for (const auto& named : namedOutputs) {
                    if (named.second.uri == resultUri) {
                        matches = true;
                        matched = &named.second;
                        break;
                    }
                }
                if (!matches)
                    return {false, "result_uri conflicts with the named outputs"};
                if (!resultSha256.empty() && !matched->sha256.empty()
                    && resultSha256 != matched->sha256)
                    return {false, "result hash conflicts with the named output"};
                if (resultSize >= 0 && matched->size >= 0
                    && resultSize != matched->size)
                    return {false, "result size conflicts with the named output"};
            }
        } else {
            if (node->outputs.size() > 1)
                return {false, "job declares multiple outputs; named outputs are required"};
            for (const std::string& name : node->outputs) {
                outputs[name] = resultUri;
                if (resultSize >= 0)
                    outputSizes[name] = resultSize;
            }
            if (!outputs.empty() && resultUri.empty())
                return {false, "job declares outputs but reported no result_uri"};
        }
    }

    std::map<std::string, std::string> outputHashes;
    if (success && node) {
        for (const std::string& name : node->outputs) {
            const auto named = namedOutputs.find(name);
            const std::string digest = named != namedOutputs.end()
                ? named->second.sha256 : resultSha256;
            if (!digest.empty())
                outputHashes[name] = digest;
            if (named != namedOutputs.end() && named->second.size >= 0)
                outputSizes[name] = named->second.size;
        }
    }
    Timestamp retryAvailableAtMs = 0;
    if (!success && existing && existing->attempts < existing->maxAttempts)
        retryAvailableAtMs = now + backoffMs(existing->attempts);
    Event completionEvent;
    if (success)
        completionEvent = makeEvent("job.succeeded", existing->flowId, jobId,
                                    succeededData(resultUri));
    else if (retryAvailableAtMs > 0)
        completionEvent = makeEvent("job.retry_scheduled", existing->flowId, jobId,
                                    retryData(existing->attempts,
                                              retryAvailableAtMs, error));
    else
        completionEvent = makeEvent("job.failed", existing->flowId, jobId,
                                    failedData(error));
    if (!store_->tryCompleteJob(
            jobId, runnerId, leaseId, success, resultUri, resultSha256,
            resultSize, outputs, outputHashes, outputSizes, requestDigest,
            retryAvailableAtMs, error, now, completionEvent, success))
        return {false, "job is not running under this runner or its lease expired"};

    const auto stored = store_->getJob(jobId);
    if (!stored)
        return {false, "job disappeared"};

    Job job = *stored;
    if (success) {
        promoteDependentsLocked(job.flowId);
    } else if (job.status == JobStatus::Failed) {
        cancelDependentsLocked(job.flowId);
    }

    updateFlowStatusLocked(job.flowId);
    if (success)
        store_->clearFlowPending(job.flowId);
    return {true, {}};
}

bool Scheduler::heartbeatJob(const std::string& jobId,
                             const std::string& runnerId,
                             const std::string& leaseId,
                             Timestamp* leaseExpiresAtMs,
                             int* renewSeq)
{
    const auto lockStarted = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(mutex_);
    recordLockWait(heartbeatLockCalls_, heartbeatLockTotalNs_, heartbeatLockMaxNs_, lockStarted);
    const Timestamp now = clock_->nowMs();
    if (!store_->tryHeartbeatJob(
            jobId, runnerId, leaseId, now, config_.leaseMs))
        return false;
    if (leaseExpiresAtMs)
        *leaseExpiresAtMs = now + config_.leaseMs;
    if (renewSeq) {
        const auto job = store_->getJob(jobId);
        *renewSeq = job ? job->leaseRenewSeq : 0;
    }
    return true;
}

void Scheduler::tick()
{
    const auto lockStarted = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(mutex_);
    recordLockWait(tickLockCalls_, tickLockTotalNs_, tickLockMaxNs_, lockStarted);
    reclaimExpiredLocked();
    reconcileLocked();
}

void Scheduler::recover()
{
    std::lock_guard<std::mutex> lock(mutex_);
    reclaimExpiredLocked();
    reconcileLocked();
    recoverHistoryLocked();
}

void Scheduler::reconcileLocked()
{
    // Completion is split across job status, dependent promotion and flow
    // status. Re-running the idempotent promotion/status pass makes a crash
    // between those writes self-healing.
    for (const std::string& pendingFlow : store_->listPendingFlows()) {
        if (store_->getFlow(pendingFlow)) {
            promoteDependentsLocked(pendingFlow);
            updateFlowStatusLocked(pendingFlow);
        }
        store_->clearFlowPending(pendingFlow);
    }

    const Timestamp now = clock_->nowMs();
    for (const Job& stored : store_->listFailedJobs()) {
        if (stored.attempts >= stored.maxAttempts)
            continue;
        const auto flow = store_->getFlow(stored.flowId);
        if (!flow || isTerminal(flow->status))
            continue;
        Job retry = stored;
        retry.status = JobStatus::Queued;
        retry.availableAtMs = now + backoffMs(retry.attempts);
        retry.leaseOwner.clear();
        retry.leaseId.clear();
        retry.completedLeaseId.clear();
        retry.leaseExpiresAtMs = 0;
        retry.finishedAtMs = 0;
        retry.updatedAtMs = now;
        store_->updateJob(retry);
        appendEvent("job.retry_scheduled", retry.flowId, retry.id,
                    retryData(retry.attempts, retry.availableAtMs, retry.error));
    }

    for (const Flow& flow : store_->listNonTerminalFlows()) {
        const auto jobs = store_->listJobs(flow.id);
        if (jobs.size() != flow.spec.nodes.size()) {
            for (const Job& stored : jobs) {
                if (isTerminal(stored.status))
                    continue;
                if (!stored.leaseId.empty())
                    store_->markAttemptState(stored.id, stored.leaseId,
                                             "canceled", clock_->nowMs());
                Job canceled = stored;
                canceled.status = JobStatus::Canceled;
                canceled.error = "incomplete flow";
                canceled.finishedAtMs = clock_->nowMs();
                canceled.updatedAtMs = clock_->nowMs();
                canceled.leaseOwner.clear();
                canceled.leaseId.clear();
                canceled.completedLeaseId.clear();
                canceled.leaseExpiresAtMs = 0;
                store_->updateJob(canceled);
                appendEvent("job.canceled", canceled.flowId, canceled.id,
                            canceledData(canceled.error));
            }
            Flow failed = flow;
            failed.status = FlowStatus::Failed;
            failed.updatedAtMs = clock_->nowMs();
            store_->updateFlow(failed);
            appendEvent("flow.failed", flow.id, "",
                        "{\"error\":\"incomplete flow\"}");
            continue;
        }
        promoteDependentsLocked(flow.id);
        updateFlowStatusLocked(flow.id);
    }

}

void Scheduler::recoverHistoryLocked()
{
    // A crash can persist a terminal job/flow and lose its event. Re-add only
    // missing terminal events; existing events are never duplicated.
    for (const Flow& flow : store_->listFlows()) {
        const auto jobs = store_->listJobs(flow.id);
        const auto events = store_->listEvents(flow.id, 0);
        std::set<std::string> eventKeys;
        for (const Event& event : events)
            eventKeys.insert(event.type + "|" + event.jobId);
        for (const Job& job : jobs) {
            if (!isTerminal(job.status))
                continue;
            const FlowNode* node = findNode(flow.spec, job.nodeId);
            // Legacy repair is only unambiguous when the node declares a
            // single output and no named outputs were recorded. Multi-output
            // history with a missing name stays pending verification; never
            // derive additional output names from the whole result URI.
            if (job.status == JobStatus::Succeeded && node
                && node->outputs.size() == 1 && job.outputs.empty()
                && !job.resultUri.empty()) {
                Job repaired = job;
                const std::string& name = node->outputs.front();
                repaired.outputs[name] = job.resultUri;
                if (!job.resultSha256.empty())
                    repaired.outputHashes[name] = job.resultSha256;
                if (job.resultSize >= 0)
                    repaired.outputSizes[name] = job.resultSize;
                repaired.updatedAtMs = clock_->nowMs();
                store_->updateJob(repaired);
            }
            const std::string type = std::string("job.") + jobStatusName(job.status);
            if (eventKeys.count(type + "|" + job.id))
                continue;
            if (job.status == JobStatus::Succeeded)
                appendEvent(type, job.flowId, job.id, succeededData(job.resultUri));
            else if (job.status == JobStatus::Failed)
                appendEvent(type, job.flowId, job.id, failedData(job.error));
            else
                appendEvent(type, job.flowId, job.id, canceledData(job.error));
        }
        if (isTerminal(flow.status)) {
            const std::string flowType =
                std::string("flow.") + flowStatusName(flow.status);
            if (!eventKeys.count(flowType + "|"))
                appendEvent(flowType, flow.id, "", "{}");
        }
    }
}

bool Scheduler::cancelFlow(const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto storedFlow = store_->getFlow(flowId);
    if (!storedFlow || isTerminal(storedFlow->status))
        return false;

    const Timestamp now = clock_->nowMs();
    Flow flow = *storedFlow;
    for (const Job& existing : store_->listJobs(flowId)) {
        if (isTerminal(existing.status))
            continue;
        if (!existing.leaseId.empty())
            store_->markAttemptState(existing.id, existing.leaseId,
                                     "canceled", now);
        Job job = existing;
        job.status = JobStatus::Canceled;
        job.error = "flow canceled";
        job.finishedAtMs = now;
        job.updatedAtMs = now;
        job.leaseOwner.clear();
        job.leaseId.clear();
        job.completedLeaseId.clear();
        job.leaseExpiresAtMs = 0;
        store_->updateJob(job);
        appendEvent("job.canceled", flowId, job.id, canceledData(job.error));
    }

    flow.status = FlowStatus::Canceled;
    flow.updatedAtMs = now;
    store_->updateFlow(flow);
    appendEvent("flow.canceled", flowId, "", canceledData("flow canceled"));
    return true;
}

std::optional<Flow> Scheduler::getFlow(const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return store_->getFlow(flowId);
}

std::vector<Job> Scheduler::listJobs(const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return store_->listJobs(flowId);
}

std::vector<Event> Scheduler::listEvents(const std::string& flowId,
                                         std::uint64_t afterSeq) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return store_->listEvents(flowId, afterSeq);
}

Event Scheduler::makeEvent(const std::string& type,
                           const std::string& flowId,
                           const std::string& jobId,
                           const std::string& dataJson) const
{
    Event event;
    event.id = newId("evt");
    event.source = "takt/controller";
    event.type = type;
    event.subject = jobId.empty() ? "flows/" + flowId : "jobs/" + jobId;
    event.timeMs = clock_->nowMs();
    event.flowId = flowId;
    event.jobId = jobId;
    event.correlationId = flowId;
    event.dataJson = dataJson;
    return event;
}

void Scheduler::appendEvent(const std::string& type,
                            const std::string& flowId,
                            const std::string& jobId,
                            const std::string& dataJson)
{
    store_->appendEvent(makeEvent(type, flowId, jobId, dataJson));
}

bool Scheduler::resolveInputsLocked(const Flow& flow,
                                    const Job& job,
                                    const std::vector<Job>& jobs,
                                    std::map<std::string, std::string>& inputs,
                                    std::map<std::string, std::string>& inputHashes,
                                    std::map<std::string, std::int64_t>& inputSizes,
                                    std::string* blockedReason) const
{
    const FlowNode* node = findNode(flow.spec, job.nodeId);
    if (!node)
        return false;

    inputs.clear();
    inputHashes.clear();
    inputSizes.clear();
    auto checkArtifact = [this, blockedReason](
                             const std::string& name,
                             const std::string& uri,
                             const std::string& digest,
                             std::int64_t size) {
        if (uri.rfind("artifact://", 0) != 0 || !artifactInputValidator_)
            return true;
        if (digest.empty()) {
            if (blockedReason)
                *blockedReason = "unverified input artifact for " + name;
            return false;
        }
        const std::string reason = artifactInputValidator_(uri, digest, size);
        if (!reason.empty()) {
            if (blockedReason)
                *blockedReason = "input artifact " + name + ": " + reason;
            return false;
        }
        return true;
    };
    for (const auto& input : node->inputs) {
        if (!input.second.uri.empty()) {
            const auto digest = job.inputHashes.find(input.first);
            const std::string sha = digest != job.inputHashes.end()
                ? digest->second : input.second.sha256;
            const auto storedSize = job.inputSizes.find(input.first);
            const std::int64_t size = storedSize != job.inputSizes.end()
                ? storedSize->second : -1;
            inputs[input.first] = input.second.uri;
            if (!sha.empty())
                inputHashes[input.first] = sha;
            if (size >= 0)
                inputSizes[input.first] = size;
            continue;
        }
        const Job* predecessor = nullptr;
        for (const Job& candidate : jobs) {
            if (candidate.flowId == job.flowId
                && candidate.nodeId == input.second.fromNode) {
                predecessor = &candidate;
                break;
            }
        }
        if (!predecessor || predecessor->status != JobStatus::Succeeded) {
            if (blockedReason)
                *blockedReason = "predecessor output is not ready for " + input.first;
            return false;
        }
        const auto output = predecessor->outputs.find(input.second.output);
        if (output == predecessor->outputs.end() || output->second.empty()) {
            if (blockedReason)
                *blockedReason = "declared output " + input.second.output
                    + " is missing or pending verification";
            return false;
        }
        const auto digest = predecessor->outputHashes.find(input.second.output);
        const std::string sha = digest != predecessor->outputHashes.end()
            ? digest->second : std::string{};
        const auto sizeIt = predecessor->outputSizes.find(input.second.output);
        const std::int64_t size = sizeIt != predecessor->outputSizes.end()
            ? sizeIt->second : -1;
        if (!checkArtifact(input.first, output->second, sha, size))
            return false;
        inputs[input.first] = output->second;
        if (!sha.empty())
            inputHashes[input.first] = sha;
        if (size >= 0)
            inputSizes[input.first] = size;
    }
    if (!node->inputUri.empty()) {
        const auto digest = job.inputHashes.find("input");
        const std::string sha = digest != job.inputHashes.end()
            ? digest->second : std::string{};
        const auto storedSize = job.inputSizes.find("input");
        const std::int64_t size = storedSize != job.inputSizes.end()
            ? storedSize->second : -1;
        inputs["input"] = node->inputUri;
        if (!sha.empty())
            inputHashes["input"] = sha;
        if (size >= 0)
            inputSizes["input"] = size;
    }
    return true;
}

void Scheduler::promoteDependentsLocked(const std::string& flowId)
{
    const auto flow = store_->getFlow(flowId);
    if (!flow)
        return;

    bool changed = true;
    while (changed) {
        changed = false;
        const Timestamp now = clock_->nowMs();
        const std::vector<Job> jobs = store_->listJobs(flowId);
        std::map<std::string, JobStatus> statusByNode;
        for (const Job& job : jobs)
            statusByNode[job.nodeId] = job.status;

        for (const Job& existing : jobs) {
            if (existing.status != JobStatus::Blocked)
                continue;

            const FlowNode* node = findNode(flow->spec, existing.nodeId);
            if (!node)
                continue;

            bool allSucceeded = true;
            bool dependencyFailed = false;
            for (const std::string& dependency : node->dependsOn) {
                const auto it = statusByNode.find(dependency);
                if (it == statusByNode.end() || it->second != JobStatus::Succeeded)
                    allSucceeded = false;
                if (it != statusByNode.end()
                    && (it->second == JobStatus::Failed || it->second == JobStatus::Canceled)) {
                    dependencyFailed = true;
                }
            }

            Job job = existing;
            if (dependencyFailed) {
                job.status = JobStatus::Canceled;
                job.error = "dependency failed";
                job.finishedAtMs = now;
                job.updatedAtMs = now;
                store_->updateJob(job);
                appendEvent("job.canceled", flowId, job.id, canceledData(job.error));
                statusByNode[job.nodeId] = job.status;
                changed = true;
            } else if (allSucceeded) {
                job.status = JobStatus::Queued;
                job.availableAtMs = now;
                job.error.clear();
                job.updatedAtMs = now;
                store_->updateJob(job);
                appendEvent("job.queued", flowId, job.id, queuedData(job.nodeId));
                statusByNode[job.nodeId] = job.status;
                changed = true;
            }
        }
    }
}

void Scheduler::cancelDependentsLocked(const std::string& flowId)
{
    // Promotion also handles cancellation of blocked nodes whose dependency
    // fails, so one reconciliation path is enough.
    promoteDependentsLocked(flowId);
}

void Scheduler::updateFlowStatusLocked(const std::string& flowId)
{
    const auto stored = store_->getFlow(flowId);
    if (!stored || isTerminal(stored->status))
        return;

    const std::vector<Job> jobs = store_->listJobs(flowId);
    bool anyRunning = false;
    bool anyPending = false;
    bool anySucceeded = false;
    bool anyFailed = false;
    bool anyCanceled = false;

    for (const Job& job : jobs) {
        switch (job.status) {
        case JobStatus::Running:
            anyRunning = true;
            break;
        case JobStatus::Queued:
        case JobStatus::Blocked:
            anyPending = true;
            break;
        case JobStatus::Succeeded:
            anySucceeded = true;
            break;
        case JobStatus::Failed:
            anyFailed = true;
            break;
        case JobStatus::Canceled:
            anyCanceled = true;
            break;
        }
    }

    FlowStatus next = stored->status;
    if (anyRunning)
        next = FlowStatus::Running;
    else if (anyPending)
        next = anySucceeded ? FlowStatus::Running : FlowStatus::Queued;
    else if (anyFailed)
        next = FlowStatus::Failed;
    else if (anyCanceled)
        next = FlowStatus::Canceled;
    else
        next = FlowStatus::Succeeded;

    if (next == stored->status)
        return;

    Flow flow = *stored;
    flow.status = next;
    flow.updatedAtMs = clock_->nowMs();
    store_->updateFlow(flow);
    appendEvent(std::string("flow.") + flowStatusName(next), flowId, "", "{}");
}

void Scheduler::reclaimExpiredLocked()
{
    const Timestamp now = clock_->nowMs();
    std::set<std::string> affectedFlows;

    for (const Job& job : store_->listRunningJobs()) {
        if (job.leaseExpiresAtMs > now)
            continue;
        if (!store_->tryReclaimExpired(job.id, now))
            continue;
        {
            std::lock_guard<std::mutex> lock(reclaimedMutex_);
            reclaimedLeaseKeys_.insert(job.id + "|" + job.leaseId);
        }

        const auto stored = store_->getJob(job.id);
        if (!stored)
            continue;

        Job updated = *stored;
        affectedFlows.insert(updated.flowId);
        if (updated.attempts >= updated.maxAttempts) {
            updated.status = JobStatus::Failed;
            updated.error = "lease expired";
            updated.finishedAtMs = now;
            updated.updatedAtMs = now;
            store_->updateJob(updated);
            appendEvent("job.failed", updated.flowId, updated.id, failedData(updated.error));
            cancelDependentsLocked(updated.flowId);
        } else {
            appendEvent("job.lease_expired", updated.flowId, updated.id,
                        leaseExpiredData(job.leaseOwner, updated.attempts));
        }
    }

    for (const std::string& flowId : affectedFlows)
        updateFlowStatusLocked(flowId);
}

Timestamp Scheduler::backoffMs(int attempts) const
{
    Timestamp delay = config_.retryBackoffMs;
    for (int i = 1; i < attempts && delay < config_.maxBackoffMs; ++i) {
        if (delay > config_.maxBackoffMs / 2) {
            delay = config_.maxBackoffMs;
            break;
        }
        delay *= 2;
    }
    return std::min(delay, config_.maxBackoffMs);
}

} // namespace takt::agent