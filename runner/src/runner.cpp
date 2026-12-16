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
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <sys/stat.h>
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
               std::atomic<bool>& runnerRunning)
        : io_(io)
        , config_(config)
        , runtime_(std::move(runtime))
        , job_(std::move(job))
        , leaseExpiresAtMs_(job_.leaseExpiresAtMs)
        , done_(std::move(done))
        , runnerRunning_(runnerRunning)
        , client_(io, config.host, config.port, 5000)
        , heartbeatTimer_(io)
        , retryTimer_(io)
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
            std::string resolveError;
            RuntimeResult result;
            std::map<std::string, std::pair<std::string, std::string>>
                materialized;
            if (!resolvePromptArtifact(
                    self->config_, self->job_, resolved, temporaryPrompt,
                    resolveError, materialized)
                || !materializeInputs(
                    self->config_, resolved, self->job_.id, materialized,
                    inputDirectory, resolveError)) {
                result.error = resolveError;
            } else {
                try {
                    agent::TaskEnvelope envelope =
                        agent::taskEnvelopeFromJob(resolved);
                    // Execution budget is fixed for the attempt; lease
                    // renewal only keeps the right to submit alive.
                    if (resolved.policy.wallSeconds > 0) {
                        const auto nowMs =
                            std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
                        envelope.deadlineAtMs =
                            nowMs + static_cast<agent::Timestamp>(resolved.policy.wallSeconds) * 1000;
                    } else if (self->leaseExpiresAtMs_.load() > 0) {
                        envelope.deadlineAtMs = self->leaseExpiresAtMs_.load();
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
            if (!temporaryPrompt.empty()) {
                std::error_code ignored;
                std::filesystem::remove(temporaryPrompt, ignored);
            }
            if (!inputDirectory.empty()) {
                std::error_code ignored;
                std::filesystem::remove_all(inputDirectory, ignored);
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
                                 const auto expiry = document.FindMember(
                                     "lease_expires_at_ms");
                                 if (expiry != document.MemberEnd()
                                     && expiry->value.IsInt64())
                                     self->leaseExpiresAtMs_.store(
                                         expiry->value.GetInt64());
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

    void onRuntimeDone(const RuntimeResult& result)
    {
        if (stopping_.load() || finished_.load())
            return;
        heartbeatTimer_.cancel();
        if (leaseLost_.load()) {
            finish();
            return;
        }

        const std::string body =
            "{\"runner_id\":" + quote(config_.id)
            + ",\"lease_id\":" + quote(job_.leaseId)
            + ",\"success\":" + (result.success ? "true" : "false")
            + ",\"result_uri\":" + quote(result.resultUri)
            + ",\"result_sha256\":" + quote(result.sha256)
            + ",\"result_size\":" + std::to_string(result.size)
            + ",\"outputs\":{" + outputsJson(result) + "}"
            + ",\"error\":" + quote(result.error) + "}";
        sendComplete(body, 0);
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
                         if (result.ok
                             && (result.status == 200 || result.status == 404
                                 || result.status == 409)) {
                             self->finish();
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
                         self->finish();
                     });
    }

    void finish()
    {
        if (finished_.exchange(true))
            return;
        stopping_.store(true);
        heartbeatTimer_.cancel();
        retryTimer_.cancel();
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
    std::function<void(const std::string&)> done_;
    std::atomic<bool>& runnerRunning_;
    http::AsyncHttpClient client_;
    asio::steady_timer heartbeatTimer_;
    asio::steady_timer retryTimer_;
    std::thread worker_;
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

private:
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
            freeSlots = config_.slots - active_;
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
            if (active_ >= config_.slots)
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

bool Runner::running() const
{
    return impl_->running();
}

int Runner::activeJobs() const
{
    return impl_->activeJobs();
}

} // namespace takt::runner