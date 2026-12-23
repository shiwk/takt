#include "takt/runner/runner.hpp"

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core/error.hpp>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <cerrno>
#include <unistd.h>
#include <utility>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/agent/types.hpp"
#include "takt/http/http.hpp"
#include "takt/http/sha256.hpp"

namespace takt::runner {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;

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

int backoffMs(int attempt, int baseMs, int maxMs)
{
    const int shift = std::min(attempt, 6);
    return std::min(maxMs, baseMs * (1 << shift));
}

bool artifactKey(const std::string& uri, std::string& key)
{
    static const std::string PREFIX = "artifact://";
    if (uri.rfind(PREFIX, 0) != 0)
        return false;
    key = uri.substr(PREFIX.size());
    return !key.empty() && key.front() != '/'
        && key.find("..") == std::string::npos
        && key.find('\\') == std::string::npos;
}

int downloadTimeoutMs(const agent::Job& job, int fallbackMs)
{
    if (job.leaseExpiresAtMs <= 0)
        return fallbackMs;
    const auto nowMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    const long long remaining = job.leaseExpiresAtMs - nowMs;
    if (remaining <= 0)
        return 0;
    return static_cast<int>(std::min<long long>(fallbackMs, remaining));
}

bool resolvePromptArtifact(const Runner::Config& config,
                           const agent::Job& job,
                           agent::Job& resolved,
                           std::string& temporaryPath,
                           std::string& error,
                           std::map<std::string, std::pair<std::string, std::string>>&
                               materialized)
{
    resolved = job;
    temporaryPath.clear();
    if (job.promptRef.rfind("artifact://", 0) != 0)
        return true;

    std::string key;
    if (!artifactKey(job.promptRef, key)) {
        error = "invalid prompt artifact uri";
        return false;
    }
    const int timeoutMs = downloadTimeoutMs(job, 10000);
    if (timeoutMs <= 0) {
        error = "lease deadline exceeded before prompt download";
        return false;
    }
    http::HttpClient client(config.host, config.port, timeoutMs);
    const auto result = client.get("/v1/artifacts/" + key);
    if (!result.ok || result.status != 200) {
        error = result.error.empty()
            ? "cannot download prompt artifact"
            : "cannot download prompt artifact: " + result.error;
        return false;
    }

    std::error_code filesystemError;
    const auto directory = config.promptHostDir.empty()
        ? std::filesystem::temp_directory_path(filesystemError)
        : std::filesystem::path(config.promptHostDir);
    if (filesystemError) {
        error = "cannot find prompt directory";
        return false;
    }
    if (!config.promptHostDir.empty()) {
        std::filesystem::create_directories(directory, filesystemError);
        if (filesystemError) {
            error = "cannot create prompt directory";
            return false;
        }
    }
    std::string pattern = (directory / "takt-prompt-XXXXXX").string();
    std::vector<char> buffer(pattern.begin(), pattern.end());
    buffer.push_back('\0');
    const int fd = ::mkstemp(buffer.data());
    if (fd < 0) {
        error = "cannot create prompt temporary file";
        return false;
    }
    temporaryPath = buffer.data();
    materialized[job.promptRef] =
        {temporaryPath, http::sha256Hex(result.body)};

    std::size_t written = 0;
    while (written < result.body.size()) {
        const ssize_t count = ::write(
            fd, result.body.data() + written, result.body.size() - written);
        if (count <= 0) {
            ::close(fd);
            std::filesystem::remove(temporaryPath, filesystemError);
            temporaryPath.clear();
            error = "cannot write prompt temporary file";
            return false;
        }
        written += static_cast<std::size_t>(count);
    }
    ::close(fd);
    // A container worker may run as a different uid; the prompt directory is
    // a dedicated read-only mount, so make the file readable.
    ::chmod(temporaryPath.c_str(), 0644);
    if (!config.promptContainerDir.empty()) {
        const std::string name =
            std::filesystem::path(temporaryPath).filename().string();
        std::string base = config.promptContainerDir;
        while (!base.empty() && base.back() == '/')
            base.pop_back();
        resolved.promptRef = "file://" + base + "/" + name;
    } else {
        resolved.promptRef = "file://" + temporaryPath;
    }
    return true;
}

std::string containerPath(const Runner::Config& config,
                         const std::string& hostPath)
{
    if (config.promptContainerDir.empty() || config.promptHostDir.empty())
        return "file://" + hostPath;
    std::error_code ignored;
    const auto relative = std::filesystem::path(hostPath).lexically_relative(
        std::filesystem::path(config.promptHostDir));
    std::string base = config.promptContainerDir;
    while (!base.empty() && base.back() == '/')
        base.pop_back();
    return "file://" + base + "/" + relative.generic_string();
}

// Downloads every artifact:// input, verifies its digest when the controller
// supplied one, and rewrites the URI to a task-readable file path.
bool materializeInputs(
    const Runner::Config& config,
    agent::Job& resolved,
    const std::string& jobId,
    std::map<std::string, std::pair<std::string, std::string>>& materialized,
    std::string& inputDirectory,
    std::string& error)
{
    if (resolved.inputs.empty())
        return true;

    std::error_code filesystemError;
    std::filesystem::path root;
    if (!config.promptHostDir.empty()) {
        root = std::filesystem::path(config.promptHostDir);
    } else {
        root = std::filesystem::temp_directory_path(filesystemError);
        if (filesystemError) {
            error = "cannot find input directory";
            return false;
        }
    }
    inputDirectory = (root / ("takt-inputs-" + jobId)).string();
    std::filesystem::create_directories(inputDirectory, filesystemError);
    if (filesystemError) {
        error = "cannot create input directory";
        return false;
    }

    const int timeoutMs = downloadTimeoutMs(resolved, 10000);
    if (timeoutMs <= 0) {
        error = "lease deadline exceeded before input download";
        return false;
    }
    http::HttpClient client(config.host, config.port, timeoutMs);
    std::size_t index = 0;
    for (auto& input : resolved.inputs) {
        const std::string& name = input.first;
        const std::string& uri = input.second;
        if (uri.rfind("artifact://", 0) != 0)
            continue;

        auto known = materialized.find(uri);
        std::string path;
        std::string digest;
        if (known != materialized.end()) {
            path = known->second.first;
            digest = known->second.second;
        } else {
            std::string key;
            if (!artifactKey(uri, key)) {
                error = "invalid input artifact uri for " + name;
                return false;
            }
            const auto result = client.get("/v1/artifacts/" + key);
            if (!result.ok || result.status != 200) {
                error = "cannot download input artifact for " + name;
                return false;
            }
            path = (std::filesystem::path(inputDirectory)
                / ("input-" + std::to_string(index++))).string();
            std::ofstream output(path, std::ios::binary | std::ios::trunc);
            output.write(result.body.data(),
                         static_cast<std::streamsize>(result.body.size()));
            if (!output) {
                error = "cannot write input artifact for " + name;
                return false;
            }
            ::chmod(path.c_str(), 0644);
            digest = http::sha256Hex(result.body);
            materialized[uri] = {path, digest};
        }

        const auto expected = resolved.inputHashes.find(name);
        if (expected != resolved.inputHashes.end() && !expected->second.empty()
            && expected->second != digest) {
            error = "input hash mismatch for " + name;
            return false;
        }
        input.second = config.promptContainerDir.empty()
            ? "file://" + path : containerPath(config, path);
    }
    return true;
}

std::string cleanupPendingDir(const Runner::Config& config)
{
    std::error_code error;
    const std::filesystem::path base = config.promptHostDir.empty()
        ? std::filesystem::temp_directory_path(error)
        : std::filesystem::path(config.promptHostDir);
    return (base / "cleanup-pending").string();
}

std::string cleanupMarkerPath(const Runner::Config& config,
                              const std::string& attemptId)
{
    return cleanupPendingDir(config) + "/" + attemptId + ".json";
}

bool validContainerName(const std::string& name)
{
    if (name.rfind("takt-", 0) != 0 || name.size() > 128)
        return false;
    for (char c : name) {
        const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
            || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.';
        if (!ok)
            return false;
    }
    return true;
}

bool writeCleanupMarker(const Runner::Config& config,
                        const std::string& attemptId,
                        const std::string& runnerId)
{
    if (config.cleanupBackend != "docker_container")
        return true;
    std::error_code error;
    const std::string directory = cleanupPendingDir(config);
    std::filesystem::create_directories(directory, error);
    if (error)
        return false;
    rapidjson::Document document;
    document.SetObject();
    auto& allocator = document.GetAllocator();
    auto add = [&allocator, &document](const char* key, const std::string& value) {
        rapidjson::Value name(key, allocator);
        document.AddMember(name, rapidjson::Value(value.c_str(), allocator), allocator);
    };
    add("type", "docker_container");
    add("runner_id", runnerId);
    add("attempt_id", attemptId);
    add("container", "takt-" + attemptId);
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    const std::string path = cleanupMarkerPath(config, attemptId);
    const std::string temporary = path + ".tmp";
    {
        std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
        out << buffer.GetString() << '\n';
        out.flush();
        if (!out) {
            std::error_code ignored;
            std::filesystem::remove(temporary, ignored);
            return false;
        }
    }
    if (std::rename(temporary.c_str(), path.c_str()) != 0) {
        std::error_code ignored;
        std::filesystem::remove(temporary, ignored);
        return false;
    }
    return true;
}

void removeCleanupMarker(const Runner::Config& config,
                         const std::string& attemptId)
{
    std::error_code ignored;
    std::filesystem::remove(cleanupMarkerPath(config, attemptId), ignored);
}

bool runDockerRemove(const std::string& container)
{
    int errorPipe[2] = {-1, -1};
    if (::pipe(errorPipe) != 0)
        return false;
    const pid_t pid = fork();
    if (pid < 0) {
        ::close(errorPipe[0]);
        ::close(errorPipe[1]);
        return false;
    }
    if (pid == 0) {
        ::close(errorPipe[0]);
        setpgid(0, 0);
        const int nullFd = ::open("/dev/null", O_WRONLY);
        if (nullFd >= 0) {
            dup2(nullFd, STDOUT_FILENO);
            close(nullFd);
        }
        dup2(errorPipe[1], STDERR_FILENO);
        ::close(errorPipe[1]);
        std::vector<char*> argv;
        std::string exe = "docker";
        std::string rm = "rm";
        std::string force = "-f";
        std::string name = container;
        argv.push_back(&exe[0]);
        argv.push_back(&rm[0]);
        argv.push_back(&force[0]);
        argv.push_back(&name[0]);
        argv.push_back(nullptr);
        execvp(exe.c_str(), argv.data());
        _exit(127);
    }
    ::close(errorPipe[1]);
    std::string message;
    char buffer[512];
    for (;;) {
        const ssize_t got = ::read(errorPipe[0], buffer, sizeof(buffer));
        if (got > 0) {
            if (message.size() < 4096)
                message.append(buffer, static_cast<std::size_t>(got));
            continue;
        }
        if (got < 0 && errno == EINTR)
            continue;
        break;
    }
    ::close(errorPipe[0]);
    int status = 0;
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {
    }
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0)
        return true;
    // A marker can survive a crash after the container disappeared. Docker's
    // "no such container" answer confirms the resource is already released.
    return message.find("No such container") != std::string::npos
        || message.find("No such object") != std::string::npos;
}

struct CleanupMarker {
    std::string path;
    std::string attemptId;
    std::string container;
};

bool parseCleanupMarker(const Runner::Config& config,
                        const std::string& path,
                        const std::string& expectedAttemptId,
                        CleanupMarker& marker)
{
    std::ifstream in(path, std::ios::binary);
    if (!in)
        return false;
    const std::string text((std::istreambuf_iterator<char>(in)),
                           std::istreambuf_iterator<char>());
    rapidjson::Document document;
    document.Parse(text.c_str());
    if (document.HasParseError() || !document.IsObject()) {
        std::cerr << "takt_runner: ignoring malformed cleanup marker " << path << '\n';
        return false;
    }
    const auto type = document.FindMember("type");
    const auto owner = document.FindMember("runner_id");
    const auto attempt = document.FindMember("attempt_id");
    const auto container = document.FindMember("container");
    if (type == document.MemberEnd() || !type->value.IsString()
        || std::string(type->value.GetString()) != "docker_container"
        || owner == document.MemberEnd() || !owner->value.IsString()
        || std::string(owner->value.GetString()) != config.id
        || attempt == document.MemberEnd() || !attempt->value.IsString()
        || container == document.MemberEnd() || !container->value.IsString()) {
        std::cerr << "takt_runner: refusing cleanup marker " << path << '\n';
        return false;
    }
    const std::string attemptId = attempt->value.GetString();
    const std::string name = container->value.GetString();
    const std::string filename =
        std::filesystem::path(path).filename().string();
    if (attemptId.empty() || filename != attemptId + ".json"
        || name != "takt-" + attemptId || !validContainerName(name)
        || (!expectedAttemptId.empty() && attemptId != expectedAttemptId)) {
        std::cerr << "takt_runner: refusing mismatched cleanup marker " << path << '\n';
        return false;
    }
    marker.path = path;
    marker.attemptId = attemptId;
    marker.container = name;
    return true;
}

bool reconcileCleanupMarkerFile(const Runner::Config& config,
                                const std::string& path,
                                const std::string& expectedAttemptId = {})
{
    CleanupMarker marker;
    if (!parseCleanupMarker(config, path, expectedAttemptId, marker))
        return false;
    if (!runDockerRemove(marker.container)) {
        std::cerr << "takt_runner: cleanup still pending for " << marker.container << '\n';
        return false;
    }
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
    return true;
}

std::vector<CleanupMarker> collectCleanupPending(const Runner::Config& config)
{
    std::vector<CleanupMarker> markers;
    const std::string directory = cleanupPendingDir(config);
    std::error_code error;
    if (!std::filesystem::is_directory(directory, error))
        return markers;
    for (const auto& entry : std::filesystem::directory_iterator(directory, error))
    {
        if (error || !entry.is_regular_file())
            continue;
        const std::string path = entry.path().string();
        if (path.size() < 5 || path.substr(path.size() - 5) != ".json")
            continue;
        CleanupMarker marker;
        if (parseCleanupMarker(config, path, {}, marker))
            markers.push_back(std::move(marker));
    }
    return markers;
}


std::string usageReportBody(const Runner::Config& config,
                            const agent::Job& job,
                            const agent::UsageData& usage)
{
    return "{\"runner_id\":" + quote(config.id)
        + ",\"lease_id\":" + quote(job.leaseId)
        + ",\"usage\":" + agent::usageDataToJson(usage) + "}";
}

std::string outputsJson(const RuntimeResult& result)
{
    std::string body;
    for (const auto& entry : result.outputs) {
        if (!body.empty())
            body += ',';
        body += quote(entry.first) + ":{\"uri\":" + quote(entry.second.uri)
            + ",\"sha256\":" + quote(entry.second.sha256)
            + ",\"size\":" + std::to_string(entry.second.size) + "}";
    }
    return body;
}

class JobSession : public std::enable_shared_from_this<JobSession> {
public:
    JobSession(asio::io_context& io,
               const Runner::Config& config,
               std::shared_ptr<Runtime> runtime,
               agent::Job job,
               std::function<void(const std::string&)> done,
               std::function<void(const std::string&, const std::string&)> outcome,
               std::atomic<bool>& runnerRunning)
        : io_(io)
        , config_(config)
        , runtime_(std::move(runtime))
        , job_(std::move(job))
        , leaseExpiresAtMs_(job_.leaseExpiresAtMs)
        , leaseDeadline_(std::make_shared<std::atomic<agent::Timestamp>>(
              job_.leaseExpiresAtMs))
        , done_(std::move(done))
        , outcome_(std::move(outcome))
        , runnerRunning_(runnerRunning)
        , client_(io, config.host, config.port, 5000)
        , heartbeatTimer_(io)
        , retryTimer_(io)
        , usageGraceTimer_(io)
        , heartbeatIntervalMs_(std::max(200, config.leaseSeconds * 1000 / 3))
    {
    }

    void start()
    {
        scheduleHeartbeat();
        auto self = shared_from_this();
        worker_ = std::thread([self]() {
            agent::Job resolved;
            std::string temporaryPrompt;
            std::string inputDirectory;
            std::string attemptDirectory;
            std::string resolveError;
            RuntimeResult result;
            std::map<std::string, std::pair<std::string, std::string>>
                materialized;
            Runner::Config attemptConfig = self->config_;
            const std::string attemptId = self->job_.leaseId.empty()
                ? self->job_.id : self->job_.id + "-" + self->job_.leaseId;
            std::error_code directoryError;
            const std::filesystem::path baseDir = self->config_.promptHostDir.empty()
                ? std::filesystem::temp_directory_path(directoryError)
                : std::filesystem::path(self->config_.promptHostDir);
            attemptDirectory = (baseDir / "takt-attempts" / attemptId).string();
            std::filesystem::create_directories(attemptDirectory, directoryError);
            attemptConfig.promptHostDir = attemptDirectory;
            const bool managedCleanup =
                self->config_.cleanupBackend == "docker_container";
            const bool cleanupRegistered = !managedCleanup
                || writeCleanupMarker(self->config_, attemptId,
                                      self->config_.id);
            if (!cleanupRegistered) {
                result = {false, {},
                          "cleanup registration failed; refusing to start"};
            } else if (!resolvePromptArtifact(
                    attemptConfig, self->job_, resolved, temporaryPrompt,
                    resolveError, materialized)
                || !materializeInputs(
                    attemptConfig, resolved, attemptId, materialized,
                    inputDirectory, resolveError)) {
                result.error = resolveError;
            } else {
                try {
                    agent::TaskEnvelope envelope =
                        agent::taskEnvelopeFromJob(resolved);
                    // Execution budget is fixed for the attempt; lease
                    // renewal only keeps the right to submit alive.
                    envelope.leaseDeadline = self->leaseDeadline_;
                    if (resolved.policy.wallSeconds > 0) {
                        const auto nowMs =
                            std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
                        envelope.deadlineAtMs =
                            nowMs + static_cast<agent::Timestamp>(resolved.policy.wallSeconds) * 1000;
                    } else {
                        // Zero wall budget means no fixed work limit; the
                        // upload still follows the live lease deadline.
                        envelope.deadlineAtMs = 0;
                    }
                    result = self->runtime_->run(
                        envelope, [self]() {
                            return self->stopping_.load()
                                || self->leaseLost_.load()
                                || !self->runnerRunning_.load();
                        });
                } catch (const std::exception& error) {
                    result = {false, {}, std::string("runtime failed: ") + error.what()};
                } catch (...) {
                    result = {false, {}, "runtime failed"};
                }
            }
            if (self->config_.reportUsage && result.usage.present
                && !self->stopping_.load()) {
                const agent::UsageData usage = result.usage;
                asio::post(self->io_, [self, usage]() {
                    self->startUsageReport(usage);
                });
            }
            if (cleanupRegistered && managedCleanup) {
                if (result.cleanupPending) {
                    // Do not release the slot or report completion until the
                    // resource is confirmed released. Keep the marker on stop
                    // or lease loss so a restarted runner reconciles it.
                    const std::string markerPath =
                        cleanupMarkerPath(self->config_, attemptId);
                    while (!self->stopping_.load()
                           && self->runnerRunning_.load()) {
                        if (reconcileCleanupMarkerFile(
                                self->config_, markerPath, attemptId)) {
                            result.cleanupPending = false;
                            break;
                        }
                        for (int i = 0; i < 10 && !self->stopping_.load()
                             && self->runnerRunning_.load(); ++i) {
                            std::this_thread::sleep_for(
                                std::chrono::milliseconds(50));
                        }
                    }
                } else {
                    removeCleanupMarker(self->config_, attemptId);
                }
            }
            if (!temporaryPrompt.empty()) {
                std::error_code ignored;
                std::filesystem::remove(temporaryPrompt, ignored);
            }
            if (!inputDirectory.empty()) {
                std::error_code ignored;
                std::filesystem::remove_all(inputDirectory, ignored);
            }
            if (!attemptDirectory.empty()) {
                std::error_code ignored;
                std::filesystem::remove_all(attemptDirectory, ignored);
            }
            asio::post(self->io_, [self, result]() {
                self->onRuntimeDone(result);
            });
        });
    }

    void stop()
    {
        if (stopping_.exchange(true)) {
            if (worker_.joinable())
                worker_.join();
            finish();
            return;
        }
        heartbeatTimer_.cancel();
        retryTimer_.cancel();
        client_.stop();
        if (worker_.joinable())
            worker_.join();
        finish();
    }

private:
    void scheduleHeartbeat()
    {
        if (stopping_.load() || finished_.load() || leaseLost_.load())
            return;
        heartbeatTimer_.expires_after(
            std::chrono::milliseconds(heartbeatIntervalMs_));
        auto self = shared_from_this();
        heartbeatTimer_.async_wait([self](beast::error_code error) {
            if (!error)
                self->heartbeat();
        });
    }

    void heartbeat()
    {
        if (stopping_.load() || finished_.load() || leaseLost_.load())
            return;
        const std::string body =
            "{\"runner_id\":" + quote(config_.id)
            + ",\"lease_id\":" + quote(job_.leaseId) + "}";
        auto self = shared_from_this();
        client_.post("/v1/jobs/" + job_.id + "/heartbeat", body,
                     [self](http::AsyncHttpClient::Result result) {
                         if (self->stopping_.load() || self->finished_.load())
                             return;
                         if (result.ok && result.status == 200) {
                             self->heartbeatFailures_ = 0;
                             try {
                                 const auto document =
                                     agent::parseJsonObject(result.body);
                                 const auto seq = document.FindMember("renew_seq");
                                 const bool hasSeq = seq != document.MemberEnd()
                                     && seq->value.IsInt();
                                 if (!hasSeq && !self->warnedLegacyRenewal_.exchange(true))
                                     std::cerr << "takt_runner: controller does not return renew_seq; "
                                                  "using conservative lease renewal\n";
                                 const int renewSeq = hasSeq ? seq->value.GetInt() : 0;
                                 if (!hasSeq || renewSeq > self->lastRenewSeq_.load()) {
                                     const auto expiry = document.FindMember(
                                         "lease_expires_at_ms");
                                     if (expiry != document.MemberEnd()
                                         && expiry->value.IsInt64()) {
                                         self->leaseExpiresAtMs_.store(
                                             expiry->value.GetInt64());
                                         self->leaseDeadline_->store(
                                             expiry->value.GetInt64());
                                     }
                                     self->lastRenewSeq_.store(renewSeq);
                                 }
                             } catch (const std::exception&) {
                             }
                             self->scheduleHeartbeat();
                             return;
                         }
                         if (result.ok && result.status == 409) {
                             self->leaseLost_.store(true);
                             return;
                         }
                         ++self->heartbeatFailures_;
                         if (self->heartbeatFailures_ >= 3) {
                             self->leaseLost_.store(true);
                             return;
                         }
                         self->retryTimer_.expires_after(
                             std::chrono::milliseconds(500));
                         self->retryTimer_.async_wait(
                             [self](beast::error_code error) {
                                 if (!error)
                                     self->heartbeat();
                             });
                     });
    }

    void startUsageReport(const agent::UsageData& usage)
    {
        if (stopping_.load() || finished_.load()) {
            usageFinished_ = true;
            maybeProceedCompletion();
            return;
        }
        std::string validationError;
        if (!agent::validateUsageData(usage, validationError)) {
            std::cerr << "takt_runner: usage report failed job=" << job_.id
                      << " lease=" << job_.leaseId << " detail="
                      << validationError << "\n";
            usageFinished_ = true;
            maybeProceedCompletion();
            return;
        }
        usageStarted_ = true;
        auto self = shared_from_this();
        auto client = std::make_shared<http::AsyncHttpClient>(
            io_, config_.host, config_.port, 2000, false);
        const std::string body = usageReportBody(config_, job_, usage);
        client->post("/v1/jobs/" + job_.id + "/usage", body,
                     [self, client, body](http::AsyncHttpClient::Result result) {
                         (void)body;
                         if ((!result.ok
                              || result.body.find("\"accepted\":true")
                                  == std::string::npos)
                             && !self->stopping_.load()
                             && !self->finished_.load()) {
                             std::cerr << "takt_runner: usage report failed job="
                                       << self->job_.id << " lease="
                                       << self->job_.leaseId << " detail="
                                       << (result.error.empty()
                                               ? "HTTP " + std::to_string(result.status)
                                               : result.error)
                                       << "\n";
                         }
                         self->usageFinished_ = true;
                         self->maybeProceedCompletion();
                     });
    }

    void maybeProceedCompletion()
    {
        if (!completionReady_ || completionSent_ || stopping_.load()
            || finished_.load())
            return;
        completionSent_ = true;
        usageGraceTimer_.cancel();
        if (pendingLeaseLost_ || leaseLost_.load()) {
            finish();
            return;
        }
        sendComplete(pendingCompletionBody_, 0);
    }

    void onRuntimeDone(const RuntimeResult& result)
    {
        if (stopping_.load() || finished_.load())
            return;

        std::map<std::string, agent::CompletionOutput> completedOutputs;
        for (const auto& entry : result.outputs) {
            agent::CompletionOutput output;
            output.uri = entry.second.uri;
            output.sha256 = entry.second.sha256;
            output.size = entry.second.size;
            completedOutputs.emplace(entry.first, std::move(output));
        }
        completionDigest_ = agent::completionRequestDigest(
            job_.id, job_.leaseId, config_.id, result.success, result.resultUri,
            result.sha256, result.size, completedOutputs, result.error);
        completeResultUri_ = result.resultUri;
        pendingCompletionBody_ =
            "{\"runner_id\":" + quote(config_.id)
            + ",\"lease_id\":" + quote(job_.leaseId)
            + ",\"success\":" + (result.success ? "true" : "false")
            + ",\"result_uri\":" + quote(result.resultUri)
            + ",\"result_sha256\":" + quote(result.sha256)
            + ",\"result_size\":" + std::to_string(result.size)
            + ",\"outputs\":{" + outputsJson(result) + "}"
            + ",\"error\":" + quote(result.error) + "}";
        pendingLeaseLost_ = leaseLost_.load();
        completionReady_ = true;
        if (usageStarted_ && !usageFinished_) {
            // Give a responsive metering endpoint a tiny bounded head start
            // so normal executions record usage before completion; a slow or
            // unresponsive endpoint never holds completion past this grace.
            auto self = shared_from_this();
            usageGraceTimer_.expires_after(std::chrono::milliseconds(20));
            usageGraceTimer_.async_wait([self](beast::error_code error) {
                if (!error)
                    self->maybeProceedCompletion();
            });
            return;
        }
        maybeProceedCompletion();
    }

    std::string outcomeFromReceipt(const rapidjson::Document& document,
                                   std::string& detail) const
    {
        const std::string jobId = agent::jsonString(document, "job_id");
        const std::string leaseId = agent::jsonString(document, "lease_id");
        const std::string decision = agent::jsonString(document, "decision");
        const std::string status = agent::jsonString(document, "status");
        const std::string digest = agent::jsonString(document, "completion_digest");
        const std::string receiptUri = agent::jsonString(document, "result_uri");
        if (jobId != job_.id || leaseId != job_.leaseId) {
            detail = "identity job=" + jobId + " lease=" + leaseId;
            return "conflict";
        }
        if (completionDigest_.empty() || digest.empty()) {
            detail = "receipt has no completion digest";
            return "unknown";
        }
        if (digest != completionDigest_ || receiptUri != completeResultUri_) {
            detail = "receipt content does not match request";
            return "conflict";
        }
        const bool consistent =
            (decision == "accepted" && status == "succeeded")
            || (decision == "retry_scheduled" && status == "queued")
            || (decision == "failed" && status == "failed");
        if (!consistent) {
            detail = "decision=" + decision + " status=" + status;
            return "conflict";
        }
        return decision;
    }

    void reportCompletionOutcome(const std::string& outcome,
                                 const std::string& detail = {})
    {
        std::cerr << "takt_runner: completion outcome job=" << job_.id
                  << " lease=" << job_.leaseId << " outcome=" << outcome;
        if (!detail.empty())
            std::cerr << " detail=" << detail;
        std::cerr << "\n";
        if (outcome_)
            outcome_(job_.id, outcome);
    }

    void queryReceiptAndFinish(int attempt = 0, bool fromConflict = false)
    {
        if (stopping_.load() || finished_.load())
            return;
        auto self = shared_from_this();
        auto client = std::make_shared<http::AsyncHttpClient>(
            io_, config_.host, config_.port, 3000, false);
        client->get(
            "/v1/jobs/" + job_.id + "/receipt?lease_id=" + job_.leaseId,
            [self, client, attempt, fromConflict](http::AsyncHttpClient::Result result) {
                if (self->stopping_.load() || self->finished_.load())
                    return;
                if (result.ok && result.status == 200) {
                    std::string detail;
                    try {
                        const auto document = agent::parseJsonObject(result.body);
                        const std::string outcome =
                            self->outcomeFromReceipt(document, detail);
                        self->reportCompletionOutcome(outcome, detail);
                    } catch (const std::exception&) {
                        self->reportCompletionOutcome("unknown",
                                                      "malformed receipt");
                    }
                    self->finish();
                    return;
                }
                if (result.status == 404) {
                    self->reportCompletionOutcome(
                        fromConflict ? "conflict" : "not_found");
                    self->finish();
                    return;
                }
                if (attempt < 5) {
                    const int delay = backoffMs(attempt, 100, 2000);
                    self->retryTimer_.expires_after(
                        std::chrono::milliseconds(delay));
                    self->retryTimer_.async_wait(
                        [self, attempt, fromConflict](beast::error_code error) {
                            if (!error)
                                self->queryReceiptAndFinish(attempt + 1,
                                                            fromConflict);
                        });
                    return;
                }
                self->reportCompletionOutcome(
                    "unknown",
                    result.error.empty()
                        ? "HTTP " + std::to_string(result.status)
                        : result.error);
                self->finish();
            });
    }

    void sendComplete(const std::string& body, int attempt)
    {
        if (stopping_.load() || finished_.load())
            return;
        auto self = shared_from_this();
        client_.post("/v1/jobs/" + job_.id + "/complete", body,
                     [self, body, attempt](
                         http::AsyncHttpClient::Result result) {
                         if (self->stopping_.load() || self->finished_.load())
                             return;
                         if (result.ok && result.status == 200) {
                             try {
                                 const auto document =
                                     agent::parseJsonObject(result.body);
                                 if (document.HasMember("decision")) {
                                     std::string detail;
                                     const std::string outcome =
                                         self->outcomeFromReceipt(document, detail);
                                     self->reportCompletionOutcome(outcome, detail);
                                     self->finish();
                                     return;
                                 }
                             } catch (const std::exception&) {
                             }
                             // Older controllers returned only an accepted
                             // marker; reconcile against the persisted receipt.
                             self->queryReceiptAndFinish(0);
                             return;
                         }
                         if (result.status == 409) {
                             // The lease or receipt changed; query the
                             // attempt decision before reporting completion.
                             self->queryReceiptAndFinish(0, true);
                             return;
                         }
                         if (result.status == 404) {
                             self->reportCompletionOutcome("not_found");
                             self->finish();
                             return;
                         }
                         if (self->leaseLost_.load()) {
                             // A concurrent heartbeat already observed 409.
                             // Do not resubmit blindly; reconcile the receipt.
                             self->queryReceiptAndFinish(0);
                             return;
                         }
                         if (attempt < 5) {
                             const int delay = backoffMs(attempt, 100, 5000);
                             self->retryTimer_.expires_after(
                                 std::chrono::milliseconds(delay));
                             self->retryTimer_.async_wait(
                                 [self, body, attempt](beast::error_code error) {
                                     if (!error)
                                         self->sendComplete(body, attempt + 1);
                                 });
                             return;
                         }
                         self->queryReceiptAndFinish(0);
                     });
    }

    void finish()
    {
        if (finished_.exchange(true))
            return;
        stopping_.store(true);
        heartbeatTimer_.cancel();
        retryTimer_.cancel();
        usageGraceTimer_.cancel();
        client_.stop();
        if (worker_.joinable()
            && worker_.get_id() != std::this_thread::get_id())
            worker_.join();
        auto done = done_;
        done_ = nullptr;
        if (done)
            done(job_.id);
    }

    asio::io_context& io_;
    Runner::Config config_;
    std::shared_ptr<Runtime> runtime_;
    agent::Job job_;
    std::atomic<agent::Timestamp> leaseExpiresAtMs_;
    std::shared_ptr<std::atomic<agent::Timestamp>> leaseDeadline_;
    std::atomic<int> lastRenewSeq_{0};
    std::atomic<bool> warnedLegacyRenewal_{false};
    std::function<void(const std::string&)> done_;
    std::atomic<bool>& runnerRunning_;
    http::AsyncHttpClient client_;
    asio::steady_timer heartbeatTimer_;
    asio::steady_timer retryTimer_;
    asio::steady_timer usageGraceTimer_;
    bool usageStarted_ = false;
    bool usageFinished_ = false;
    bool completionReady_ = false;
    bool completionSent_ = false;
    bool pendingLeaseLost_ = false;
    std::string pendingCompletionBody_;
    std::thread worker_;
    std::function<void(const std::string&, const std::string&)> outcome_;
    std::string completionDigest_;
    std::string completeResultUri_;
    std::atomic<bool> stopping_{false};
    std::atomic<bool> finished_{false};
    std::atomic<bool> leaseLost_{false};
    int heartbeatFailures_ = 0;
    int heartbeatIntervalMs_;
};

} // namespace

class Runner::Impl : public std::enable_shared_from_this<Runner::Impl> {
public:
    Impl(Config config, std::shared_ptr<Runtime> runtime)
        : config_(std::move(config))
        , runtime_(std::move(runtime))
        , control_(std::make_shared<http::AsyncHttpClient>(
              io_,
              config_.host.empty() ? http::loopbackHost() : config_.host,
              config_.port,
              5000))
        , pollTimer_(io_)
        , registerTimer_(io_)
    {
        if (!runtime_)
            throw std::invalid_argument("runner requires a runtime");
        if (config_.host.empty())
            config_.host = http::loopbackHost();
    }

    ~Impl() { stop(); }

    void start()
    {
        if (stopped_.load())
            throw std::runtime_error("runner cannot be restarted after stop");
        if (running_.exchange(true))
            return;
        {
            std::lock_guard<std::mutex> lock(cleanupMutex_);
            for (auto& marker : collectCleanupPending(config_)) {
                pendingCleanupCount_.fetch_add(1);
                pendingCleanups_.emplace(marker.path, std::move(marker));
            }
        }
        cleanupStop_.store(false);
        cleanupThread_ = std::thread(
            [self = shared_from_this()]() { self->cleanupLoop(); });

        ioThread_ = std::thread([self = shared_from_this()]() { self->io_.run(); });
        auto promise = std::make_shared<std::promise<void>>();
        auto future = promise->get_future();
        {
            std::lock_guard<std::mutex> lock(startMutex_);
            startPromise_ = promise;
        }
        asio::post(io_, [self = shared_from_this()]() {
            self->registerRunner();
        });

        // Give the controller a short window to answer so startup is
        // deterministic when both processes come up together.  A slow or
        // absent controller is not fatal: the background retry loop keeps
        // trying with bounded backoff until the runner is stopped.
        if (future.wait_for(std::chrono::seconds(5)) == std::future_status::ready)
            future.get();
    }

    void stop()
    {
        if (!running_.exchange(false))
            return;
        stopped_.store(true);
        {
            std::lock_guard<std::mutex> lock(cleanupMutex_);
            cleanupStop_.store(true);
        }
        cleanupCv_.notify_all();
        if (cleanupThread_.joinable())
            cleanupThread_.join();
        pollTimer_.cancel();
        registerTimer_.cancel();
        control_->stop();

        // Stop the I/O loop before snapshotting jobs.  A lease response that is
        // already in flight could otherwise dispatch a new job between the
        // snapshot and the wait below, leaving it running forever.
        io_.stop();
        if (ioThread_.joinable())
            ioThread_.join();

        std::vector<std::shared_ptr<JobSession>> sessions;
        {
            std::lock_guard<std::mutex> lock(jobsMutex_);
            for (const auto& entry : jobs_)
                sessions.push_back(entry.second);
            jobs_.clear();
        }
        for (const auto& session : sessions)
            session->stop();

        // Drain handlers queued before io_.stop().  Some of them hold the
        // last reference to a JobSession; letting io_context destroy that
        // session would run AsyncHttpClient::~AsyncHttpClient and post to an
        // io_context that is already being torn down.
        io_.restart();
        while (io_.poll() > 0) {
        }

        std::unique_lock<std::mutex> lock(activeMutex_);
        idleCv_.wait(lock, [this] { return active_ == 0; });
    }

    int activeJobs() const
    {
        std::lock_guard<std::mutex> lock(activeMutex_);
        return active_;
    }

    bool running() const { return running_.load(); }
    const std::string& id() const { return config_.id; }

    std::string completionOutcome(const std::string& jobId) const
    {
        std::lock_guard<std::mutex> lock(outcomesMutex_);
        const auto it = completionOutcomes_.find(jobId);
        return it == completionOutcomes_.end() ? std::string() : it->second;
    }

private:
    void cleanupLoop()
    {
        int backoffMs = 100;
        for (;;) {
            std::vector<CleanupMarker> items;
            {
                std::unique_lock<std::mutex> lock(cleanupMutex_);
                cleanupCv_.wait(lock, [this] {
                    return cleanupStop_.load() || !pendingCleanups_.empty();
                });
                if (cleanupStop_.load())
                    return;
                for (const auto& entry : pendingCleanups_)
                    items.push_back(entry.second);
            }
            bool cleanedAny = false;
            for (const CleanupMarker& marker : items) {
                if (cleanupStop_.load())
                    return;
                {
                    std::lock_guard<std::mutex> lock(cleanupMutex_);
                    if (!pendingCleanups_.count(marker.path))
                        continue;
                }
                if (reconcileCleanupMarkerFile(config_, marker.path,
                                               marker.attemptId)) {
                    {
                        std::lock_guard<std::mutex> lock(cleanupMutex_);
                        if (pendingCleanups_.erase(marker.path) > 0)
                            pendingCleanupCount_.fetch_sub(1);
                    }
                    cleanedAny = true;
                    std::cerr << "takt_runner: cleanup completed for "
                              << marker.container << '\n';
                }
            }
            if (cleanedAny)
                backoffMs = 100;
            else
                backoffMs = std::min(backoffMs * 2, 1000);
            std::unique_lock<std::mutex> lock(cleanupMutex_);
            cleanupCv_.wait_for(lock, std::chrono::milliseconds(backoffMs),
                                [this] { return cleanupStop_.load(); });
            if (cleanupStop_.load())
                return;
        }
    }

    void registerRunner()
    {
        if (!running_.load())
            return;
        std::string capabilities = "[";
        for (std::size_t i = 0; i < config_.capabilities.size(); ++i) {
            if (i > 0)
                capabilities += ",";
            capabilities += quote(config_.capabilities[i]);
        }
        capabilities += "]";
        const std::string body = "{\"id\":" + quote(config_.id)
            + ",\"slots\":" + std::to_string(config_.slots)
            + ",\"runtime\":" + quote(config_.runtime)
            + ",\"protocol_version\":" + std::to_string(config_.protocolVersion)
            + ",\"capabilities\":" + capabilities + "}";
        auto self = shared_from_this();
        control_->post("/v1/runners/register", body,
                       [self](http::AsyncHttpClient::Result result) {
                           if (result.ok && result.status == 200) {
                               self->registered_.store(true);
                               self->registerAttempt_ = 0;
                               std::shared_ptr<std::promise<void>> promise;
                               {
                                   std::lock_guard<std::mutex> lock(
                                       self->startMutex_);
                                   promise = self->startPromise_;
                                   self->startPromise_.reset();
                               }
                               if (promise) {
                                   try {
                                       promise->set_value();
                                   } catch (...) {
                                   }
                               }
                               self->schedulePoll(0);
                               return;
                           }
                           ++self->registerAttempt_;
                           self->scheduleRegister(
                               backoffMs(self->registerAttempt_, 50, 2000));
                       });
    }

    void scheduleRegister(int delayMs)
    {
        if (!running_.load())
            return;
        registerTimer_.expires_after(std::chrono::milliseconds(delayMs));
        auto self = shared_from_this();
        registerTimer_.async_wait([self](beast::error_code error) {
            if (!error)
                self->registerRunner();
        });
    }

    void schedulePoll(int delayMs)
    {
        if (!running_.load())
            return;
        pollTimer_.expires_after(std::chrono::milliseconds(delayMs));
        auto self = shared_from_this();
        pollTimer_.async_wait([self](beast::error_code error) {
            if (!error)
                self->pollLease();
        });
    }

    void pollLease()
    {
        if (!running_.load() || !registered_.load())
            return;

        int freeSlots = 0;
        {
            std::lock_guard<std::mutex> lock(activeMutex_);
            freeSlots = config_.slots - active_
                - pendingCleanupCount_.load();
        }
        if (freeSlots <= 0) {
            schedulePoll(config_.pollMs);
            return;
        }

        std::string capabilities = "[";
        for (std::size_t i = 0; i < config_.capabilities.size(); ++i) {
            if (i > 0)
                capabilities += ",";
            capabilities += quote(config_.capabilities[i]);
        }
        capabilities += "]";
        const std::string body =
            "{\"slots\":" + std::to_string(freeSlots)
            + ",\"protocol_version\":" + std::to_string(config_.protocolVersion)
            + ",\"capabilities\":" + capabilities + "}";
        auto self = shared_from_this();
        control_->post("/v1/runners/" + config_.id + "/lease", body,
                       [self](http::AsyncHttpClient::Result result) {
                           if (!self->running_.load())
                               return;
                           if (result.status == 404) {
                               // The controller restarted or lost this
                               // registration.  Re-register before polling.
                               self->registered_.store(false);
                               self->scheduleRegister(0);
                               return;
                           }
                           if (!result.ok || result.status != 200) {
                               ++self->leaseFailures_;
                               self->schedulePoll(
                                   backoffMs(self->leaseFailures_, 50, 2000));
                               return;
                           }
                           self->leaseFailures_ = 0;
                           std::vector<agent::Job> jobs;
                           try {
                               const rapidjson::Document document =
                                   agent::parseJsonObject(result.body);
                               const auto it = document.FindMember("jobs");
                               if (it != document.MemberEnd()
                                   && it->value.IsArray()) {
                                   for (const auto& value : it->value.GetArray())
                                       jobs.push_back(agent::jobFromJson(value));
                               }
                           } catch (const std::exception&) {
                               self->schedulePoll(self->config_.pollMs);
                               return;
                           }
                           for (const auto& job : jobs)
                               self->dispatch(job);
                           self->schedulePoll(self->config_.pollMs);
                       });
    }

    void dispatch(const agent::Job& job)
    {
        {
            std::lock_guard<std::mutex> lock(activeMutex_);
            if (active_ + pendingCleanupCount_.load() >= config_.slots)
                return;
            ++active_;
        }
        auto self = shared_from_this();
        auto session = std::make_shared<JobSession>(
            io_, config_, runtime_, job,
            [self](const std::string& id) {
                {
                    std::lock_guard<std::mutex> lock(self->jobsMutex_);
                    self->jobs_.erase(id);
                }
                {
                    std::lock_guard<std::mutex> lock(self->activeMutex_);
                    if (self->active_ > 0)
                        --self->active_;
                }
                self->idleCv_.notify_all();
            },
            [self](const std::string& id, const std::string& outcome) {
                std::lock_guard<std::mutex> lock(self->outcomesMutex_);
                self->completionOutcomes_[id] = outcome;
            },
            running_);
        {
            std::lock_guard<std::mutex> lock(jobsMutex_);
            jobs_[job.id] = session;
        }
        session->start();
    }

    Config config_;
    std::shared_ptr<Runtime> runtime_;
    asio::io_context io_;
    asio::executor_work_guard<asio::io_context::executor_type> work_ =
        asio::make_work_guard(io_);
    std::thread ioThread_;
    std::shared_ptr<http::AsyncHttpClient> control_;
    asio::steady_timer pollTimer_;
    asio::steady_timer registerTimer_;
    std::atomic<bool> running_{false};
    std::atomic<bool> stopped_{false};
    std::atomic<bool> registered_{false};
    int registerAttempt_ = 0;
    int leaseFailures_ = 0;
    std::mutex startMutex_;
    std::shared_ptr<std::promise<void>> startPromise_;
    mutable std::mutex activeMutex_;
    std::condition_variable idleCv_;
    int active_ = 0;
    std::mutex jobsMutex_;
    std::map<std::string, std::shared_ptr<JobSession>> jobs_;
    mutable std::mutex outcomesMutex_;
    std::map<std::string, std::string> completionOutcomes_;
    std::mutex cleanupMutex_;
    std::condition_variable cleanupCv_;
    std::thread cleanupThread_;
    std::atomic<bool> cleanupStop_{false};
    std::atomic<int> pendingCleanupCount_{0};
    std::map<std::string, CleanupMarker> pendingCleanups_;
};

Runner::Runner(Config config, std::shared_ptr<Runtime> runtime)
{
    if (config.id.empty())
        config.id = agent::newId("runner");
    id_ = config.id;
    impl_ = std::make_shared<Impl>(std::move(config), std::move(runtime));
}

Runner::~Runner()
{
    stop();
}

void Runner::start()
{
    impl_->start();
}

void Runner::stop()
{
    impl_->stop();
}

std::string Runner::completionOutcome(const std::string& jobId) const
{
    return impl_->completionOutcome(jobId);
}

bool Runner::running() const
{
    return impl_->running();
}

int Runner::activeJobs() const
{
    return impl_->activeJobs();
}

} // namespace takt::runner