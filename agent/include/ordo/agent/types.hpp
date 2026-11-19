#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

namespace ordo::agent {

// Milliseconds since the Unix epoch. All persisted timestamps use this unit so
// the in-memory store and a future SQL store can share the same schema.
using Timestamp = std::int64_t;

class Clock {
public:
    virtual ~Clock() = default;
    virtual Timestamp nowMs() const = 0;
};

class SystemClock final : public Clock {
public:
    Timestamp nowMs() const override
    {
        const auto now = std::chrono::system_clock::now().time_since_epoch();
        return std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
    }
};

// Deterministic clock used by tests. It is thread-safe because a test may tick
// the controller while a runner thread is completing a job.
class ManualClock final : public Clock {
public:
    explicit ManualClock(Timestamp start = 1700000000000LL) : now_(start) {}

    Timestamp nowMs() const override { return now_.load(std::memory_order_relaxed); }

    void advance(Timestamp ms)
    {
        now_.fetch_add(ms, std::memory_order_relaxed);
    }

    void set(Timestamp ms)
    {
        now_.store(ms, std::memory_order_relaxed);
    }

private:
    std::atomic<Timestamp> now_;
};

// Collision-resistant identifier for the in-memory deployment. A future
// deployment replaces this with a UUID or a store-issued sequence, but callers
// only see an opaque string, so the wire format does not change.
std::string newId(const std::string& prefix);

} // namespace ordo::agent