#pragma once

#include <cstdint>
#include <string>
#include <vector>

struct sqlite3;

namespace continuity {
class AppStore;
namespace detail {

struct HandoffAdoptionCheck {
    bool ok = true;
    std::string reason;
    std::string extraJson;
    std::string status = "rejected";
};

HandoffAdoptionCheck handoffCheckAdoption(
    AppStore& app, sqlite3* db, const std::string& workId, int version,
    const std::vector<std::string>& contributionIds, int64_t nowMs);

struct HandoffSealCheck {
    bool handled = false;
    bool commit = false;
    std::string resultJson;
};
HandoffSealCheck handoffCheckSeal(
    AppStore& app, sqlite3* db, const std::string& workId, int version,
    const std::vector<std::string>& contributionIds, int64_t nowMs);

void handoffNoteContributionRecorded(
    sqlite3* db, const std::string& workId, int version,
    const std::string& nodeId, const std::string& intentId,
    const std::string& flowId, const std::string& memberId,
    const std::string& assignmentId, int64_t nowMs);

void handoffMarkFulfilled(sqlite3* db, const std::string& workId, int version,
                          const std::string& decisionId,
                          const std::string& requestId, int64_t nowMs);

// JSON fragments without a leading comma, e.g.
// "handoff":{...},"handoffs":[...],"obligations":[...]
std::string handoffWorkJson(sqlite3* db, const std::string& workId);
std::string handoffIncompleteJson(sqlite3* db, const std::string& workId,
                                   int version);

} // namespace detail
} // namespace continuity
