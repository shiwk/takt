#include "takt/runner/runner.hpp"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>

namespace takt::runner {
namespace {

bool sleepUnlessAborted(int totalMs, const Runtime::AbortFn& aborted)
{
    if (aborted && aborted())
        return false;
    int slept = 0;
    while (slept < totalMs) {
        if (aborted && aborted())
            return false;
        const int slice = std::min(10, totalMs - slept);
        std::this_thread::sleep_for(std::chrono::milliseconds(slice));
        slept += slice;
    }
    return !(aborted && aborted());
}

int parseMillis(const std::string& text)
{
    try {
        std::size_t consumed = 0;
        const int value = std::stoi(text, &consumed);
        if (consumed != text.size() || value < 0)
            return -1;
        return value;
    } catch (const std::exception&) {
        return -1;
    }
}

struct ProbeGuard {
    explicit ProbeGuard(ConcurrencyProbe* probe) : probe(probe)
    {
        if (probe)
            probe->enter();
    }
    ~ProbeGuard()
    {
        if (probe)
            probe->leave();
    }
    ConcurrencyProbe* probe;
};

} // namespace

void ConcurrencyProbe::enter()
{
    const int current = active_.fetch_add(1, std::memory_order_relaxed) + 1;
    int observed = maxActive_.load(std::memory_order_relaxed);
    while (current > observed
           && !maxActive_.compare_exchange_weak(observed,
                                                current,
                                                std::memory_order_relaxed)) {
        // compare_exchange_weak refreshes observed on failure.
    }
}

void ConcurrencyProbe::leave()
{
    active_.fetch_sub(1, std::memory_order_relaxed);
}

int ConcurrencyProbe::active() const
{
    return active_.load(std::memory_order_relaxed);
}

int ConcurrencyProbe::maxActive() const
{
    return maxActive_.load(std::memory_order_relaxed);
}

FakeRuntime::FakeRuntime(std::shared_ptr<ConcurrencyProbe> probe)
    : probe_(std::move(probe))
{
}

RuntimeResult FakeRuntime::run(const agent::TaskEnvelope& task,
                               const AbortFn& aborted)
{
    ProbeGuard guard(probe_.get());

    std::string uri;
    const auto input = task.inputs.find("input");
    if (input != task.inputs.end())
        uri = input->second;
    else if (!task.inputs.empty())
        uri = task.inputs.begin()->second;
    if (uri.empty())
        uri = "fake://ok";
    if (uri.rfind("fake://", 0) != 0)
        return {false, {}, "unsupported fake input uri"};

    const std::string rest = uri.substr(7);
    bool shouldFail = false;
    int durationMs = 10;

    if (rest == "ok") {
        durationMs = 10;
    } else if (rest == "fail") {
        shouldFail = true;
        durationMs = 10;
    } else if (rest.rfind("sleep/", 0) == 0) {
        durationMs = parseMillis(rest.substr(6));
        if (durationMs < 0)
            return {false, {}, "invalid fake sleep duration"};
    } else if (rest.rfind("sleep-fail/", 0) == 0) {
        shouldFail = true;
        durationMs = parseMillis(rest.substr(11));
        if (durationMs < 0)
            return {false, {}, "invalid fake sleep duration"};
    } else {
        return {false, {}, "unknown fake input uri: " + uri};
    }

    if (!sleepUnlessAborted(durationMs, aborted))
        return {false, {}, "aborted"};

    if (shouldFail)
        return {false, {}, "fake failure"};

    return {true, "artifact://" + task.flowId + "/" + task.jobId + "/result", {}};
}

} // namespace takt::runner