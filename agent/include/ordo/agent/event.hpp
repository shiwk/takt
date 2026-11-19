#pragma once

#include <cstdint>
#include <string>

#include "ordo/agent/types.hpp"

namespace ordo::agent {

// CloudEvents-shaped envelope. `seq` is assigned by the store and is the
// cursor for GET /v1/flows/{id}/events?after=N, which lets a client resume a
// stream without relying on wall-clock ordering.
struct Event {
    std::string specVersion = "1.0";
    std::uint64_t seq = 0;
    std::string id;
    std::string source;
    std::string type;
    std::string subject;
    Timestamp timeMs = 0;
    std::string flowId;
    std::string jobId;
    std::string correlationId;
    std::string causationId;
    std::string traceParent;
    std::string dataJson = "{}";
};

} // namespace ordo::agent