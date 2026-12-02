#include "takt/agent/types.hpp"

#include <atomic>
#include <iomanip>
#include <random>
#include <sstream>

namespace takt::agent {
namespace {

std::atomic<std::uint64_t> g_counter{0};

} // namespace

std::string newId(const std::string& prefix)
{
    static thread_local std::mt19937_64 rng(std::random_device{}());

    const auto millis = static_cast<std::uint64_t>(SystemClock{}.nowMs());
    const auto salt = rng();
    const auto counter = g_counter.fetch_add(1, std::memory_order_relaxed);

    std::ostringstream out;
    out << prefix << '_' << std::hex << millis << '_' << salt << '_' << counter;
    return out.str();
}

} // namespace takt::agent