#include "takt/runner/runner.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/agent/types.hpp"

namespace takt::runner {
namespace {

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

class LeaseKeeper {
public:
    LeaseKeeper(http::HttpClient* client,
                std::string jobId,
                std::string runnerId,
                int leaseSeconds,
                std::atomic<bool>& lost)
        : client_(client)
        , jobId_(std::move(jobId))
        , runnerId_(std::move(runnerId))
        , intervalMs_(std::max(100, leaseSeconds * 1000 / 3))
        , lost_(lost)
        , thread_([this] { loop(); })
    {
    }

    ~LeaseKeeper() { stop(); }

    void stop()
    {
        if (stopping_.exchange(true))
            return;
        if (thread_.joinable())
            thread_.join();
    }

private:
    void loop()
    {
        while (!stopping_.load()) {
            for (int slept = 0; slept < intervalMs_ && !stopping_.load(); slept += 20) {
                const int slice = std::min(20, intervalMs_ - slept);
                std::this_thread::sleep_for(std::chrono::milliseconds(slice));
            }
            if (stopping_.load())
                break;

            const auto result = client_->post(
                "/v1/jobs/" + jobId_ + "/heartbeat",
                "{\"runner_id\":" + quote(runnerId_) + "}");
            if (!result.ok || result.status != 200) {
                lost_.store(true);
                break;
            }
        }
    }

    http::HttpClient* client_;
    std::string jobId_;
    std::string runnerId_;
    int intervalMs_;
    std::atomic<bool>& lost_;
    std::atomic<bool> stopping_{false};
    std::thread thread_;
};

} // namespace

Runner::Runner(Config config, std::shared_ptr<Runtime> runtime)
    : config_(std::move(config))
    , runtime_(std::move(runtime))
{
    if (!runtime_)
        throw std::invalid_argument("runner requires a runtime");
    if (config_.id.empty())
        config_.id = agent::newId("runner");
    if (config_.slots < 1)
        config_.slots = 1;
    if (config_.leaseSeconds < 1)
        config_.leaseSeconds = 1;
    if (config_.pollMs < 1)
        config_.pollMs = 1;
    http_ = std::make_unique<http::HttpClient>(config_.host, config_.port, 5000);
}

Runner::~Runner()
{
    stop();
}

void Runner::start()
{
    if (running_.exchange(true))
        return;

    try {
        registerRunner();
    } catch (...) {
        running_.store(false);
        throw;
    }

    thread_ = std::thread([this] { loop(); });
}

void Runner::stop()
{
    if (!running_.exchange(false))
        return;
    if (thread_.joinable())
        thread_.join();

    // Detached workers observe running_ == false through their abort callback.
    // Wait for every one of them to leave before the runner is destroyed.
    std::unique_lock<std::mutex> lock(activeMutex_);
    idleCv_.wait(lock, [this] { return active_ == 0; });
}

int Runner::activeJobs() const
{
    std::lock_guard<std::mutex> lock(activeMutex_);
    return active_;
}

void Runner::registerRunner()
{
    const std::string body = "{\"id\":" + quote(config_.id)
        + ",\"slots\":" + std::to_string(config_.slots)
        + ",\"runtime\":" + quote(config_.runtime) + "}";

    std::string lastError;
    for (int attempt = 0; attempt < 50 && running_.load(); ++attempt) {
        const auto result = http_->post("/v1/runners/register", body);
        if (result.ok && result.status == 200)
            return;
        lastError = result.ok ? "HTTP " + std::to_string(result.status) : result.error;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    throw std::runtime_error("runner registration failed: " + lastError);
}

void Runner::loop()
{
    while (running_.load()) {
        int freeSlots = 0;
        {
            std::lock_guard<std::mutex> lock(activeMutex_);
            freeSlots = config_.slots - active_;
        }
        if (freeSlots <= 0) {
            sleepInterruptible(config_.pollMs);
            continue;
        }

        const auto lease = http_->post(
            "/v1/runners/" + config_.id + "/lease",
            "{\"slots\":" + std::to_string(freeSlots) + "}");
        if (!running_.load())
            break;

        if (!lease.ok || lease.status != 200) {
            sleepInterruptible(config_.pollMs);
            continue;
        }

        std::vector<agent::Job> jobs;
        try {
            const rapidjson::Document document = agent::parseJsonObject(lease.body);
            const auto it = document.FindMember("jobs");
            if (it != document.MemberEnd() && it->value.IsArray()) {
                for (const auto& value : it->value.GetArray())
                    jobs.push_back(agent::jobFromJson(value));
            }
        } catch (const std::exception&) {
            sleepInterruptible(config_.pollMs);
            continue;
        }

        if (jobs.empty()) {
            sleepInterruptible(config_.pollMs);
            continue;
        }

        for (const agent::Job& job : jobs) {
            if (!running_.load())
                break;
            {
                std::lock_guard<std::mutex> lock(activeMutex_);
                if (active_ >= config_.slots)
                    break;
            }
            dispatch(job);
        }
    }
}

void Runner::dispatch(const agent::Job& job)
{
    {
        std::lock_guard<std::mutex> lock(activeMutex_);
        ++active_;
    }

    std::thread([this, job] {
        execute(job);
        {
            std::lock_guard<std::mutex> lock(activeMutex_);
            --active_;
            idleCv_.notify_all();
        }
    }).detach();
}

void Runner::execute(const agent::Job& job)
{
    std::atomic<bool> leaseLost{false};
    LeaseKeeper keeper(http_.get(), job.id, config_.id, config_.leaseSeconds, leaseLost);

    const auto aborted = [this, &leaseLost] {
        return !running_.load() || leaseLost.load();
    };
    const RuntimeResult result = runtime_->run(job, aborted);
    keeper.stop();

    // A stopped runner must not report a result: the controller may already
    // have reclaimed the lease and handed the job to another runner.
    if (!running_.load() || leaseLost.load())
        return;

    const std::string body = "{\"runner_id\":" + quote(config_.id)
        + ",\"success\":" + (result.success ? "true" : "false")
        + ",\"result_uri\":" + quote(result.resultUri)
        + ",\"error\":" + quote(result.error) + "}";
    http_->post("/v1/jobs/" + job.id + "/complete", body);
}

void Runner::sleepInterruptible(int ms) const
{
    for (int slept = 0; slept < ms && running_.load(); slept += 10) {
        const int slice = std::min(10, ms - slept);
        std::this_thread::sleep_for(std::chrono::milliseconds(slice));
    }
}

} // namespace takt::runner