#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include <rapidjson/document.h>

#include "takt/agent/types.hpp"

namespace takt::agent {

// Hard per-field upper bound to keep JSON numbers exact in double-based tools
// and to make aggregate overflow impossible to hide.
constexpr std::int64_t kMaxUsageValue = 1'000'000'000'000'000LL;
constexpr std::size_t kMaxUsageText = 256;

struct UsageData {
    bool present = false;
    std::string source;
    std::string eventId;
    std::string model;
    std::string unit;
    // measured | estimated | partial | unknown
    std::string measure;
    bool hasTotal = false;
    std::int64_t total = 0;
    std::map<std::string, std::int64_t> details;
    Timestamp occurredAtMs = 0;
    std::string currency;
    Timestamp receivedAtMs = 0;
};

// One lease issuance. Created atomically with the queued -> running lease
// transition and retained independently of completion receipts.
struct AttemptDispatch {
    std::string jobId;
    std::string flowId;
    std::string nodeId;
    std::string leaseId;
    std::string runnerId;
    std::string runtime;
    std::string model;
    Timestamp startedAtMs = 0;
    Timestamp updatedAtMs = 0;
    // leased | completed | expired | canceled
    std::string state = "leased";
};

struct UsageConflict {
    std::string flowId;
    std::string jobId;
    std::string leaseId;
    // same_event_id_conflict | duplicate_attempt_usage
    std::string reason;
    std::string existingSource;
    std::string existingEventId;
    std::string incomingSource;
    std::string incomingEventId;
    std::string existingFingerprint;
    std::string incomingFingerprint;
    std::int64_t incomingTotal = -1;
    Timestamp receivedAtMs = 0;
};

enum class UsageRecordOutcome {
    Recorded,
    Duplicate,
    Conflict,
    NotFound,
    WrongExecutor,
    Invalid,
    UnreadableExisting,
};

enum class UsageReadStatus {
    Missing,
    Recorded,
    Unreadable,
};

std::string usageMeasureName(const std::string& measure);
bool validateUsageData(const UsageData& usage, std::string& error);
bool parseUsageObject(const rapidjson::Value& value, UsageData& usage,
                      std::string& error);
bool parseUsageJson(const std::string& text, UsageData& usage,
                    std::string& error);
std::string usageDataToJson(const UsageData& usage);
std::string usageFingerprint(const UsageData& usage);
// Decides whether a new report is the first record, an exact duplicate, or a
// conflict for an attempt that already has an effective record.
UsageRecordOutcome compareUsageReport(const AttemptDispatch& dispatch,
                                      const UsageData& existing,
                                      bool hasExisting,
                                      const UsageData& incoming,
                                      Timestamp nowMs,
                                      UsageConflict& conflictOut);
// Conflict record for a source+event id already attributed to another
// attempt. It intentionally carries no other-flow attempt identifiers or
// content fingerprint so cross-flow callers cannot see other flow details.
UsageConflict makeEventAttributionConflict(const AttemptDispatch& dispatch,
                                           const UsageData& incoming,
                                           Timestamp nowMs);
std::string attemptDispatchToJson(const AttemptDispatch& dispatch);
bool attemptDispatchFromJson(const std::string& text, AttemptDispatch& dispatch);
std::string usageConflictToJson(const UsageConflict& conflict);
bool usageConflictFromJson(const std::string& text, UsageConflict& conflict);
// Rejects duplicate object keys anywhere in a JSON document, including the
// usage object and its details map, before normal parsing can hide one.
bool validateJsonNoDuplicateKeys(const std::string& text, std::string& error);

} // namespace takt::agent
