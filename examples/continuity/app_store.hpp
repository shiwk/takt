#pragma once

#include <cstdint>
#include <string>
#include <vector>

struct sqlite3;

namespace continuity {

struct AssignmentInput {
    std::string id;
    std::string memberId;
    std::string positionId;
    std::string orgUnit;
    int64_t startMs = 0;
    int64_t endMs = 0;
    std::string state = "active";
    std::string permissions;
};

struct ConfigInput {
    std::string id;
    std::string label;
    int version = 1;
    std::string runtime = "capsule";
    std::string agentId = "continuity-worker";
    std::string model = "sim-model";
    std::string sandbox = "read-only";
    std::string network = "none";
    std::string tools;
    int maxTurns = 1;
    int wallSeconds = 30;
};

struct AuthorizationResult {
    bool ok = false;
    std::string reason;
    std::string memberId;
    std::string assignmentId;
    std::string positionId;
    std::string subjectMemberId;
    std::string toJson() const;
};

struct NodeInput {
    std::string workId;
    std::string nodeId;
    std::string role; // reviewer, reviewer_proposer, executor, proposer
    std::string memberId;
    std::string assignmentId;
    std::string configId;
    bool requiredForAdoption = true;
};

// Application-state store. It lives in its own SQLite file, separate from the
// Takt controller database, and talks to the controller only through the public
// SDK. All mutating operations are transactional.
class AppStore {
public:
    explicit AppStore(std::string path, bool readOnly = false);
    ~AppStore();
    AppStore(const AppStore&) = delete;
    AppStore& operator=(const AppStore&) = delete;
    bool ok() const;

    // Seed/facts
    bool addMember(const std::string& id, const std::string& name,
                   std::string* error = nullptr);
    bool addPosition(const std::string& id, const std::string& title,
                     std::string* error = nullptr);
    bool addAssignment(const AssignmentInput& input, std::string* error = nullptr);
    bool addConfig(const ConfigInput& input, std::string* error = nullptr);
    std::string copyConfig(const std::string& sourceId, const std::string& newId,
                           int64_t nowMs, std::string* error = nullptr);
    std::string setAssignmentState(const std::string& assignmentId,
                                   const std::string& state, int64_t nowMs,
                                   const std::string& reason = "",
                                   std::string* error = nullptr);
    std::string setAssignmentEnd(const std::string& assignmentId, int64_t endMs,
                                 std::string* error = nullptr);
    std::string departMember(const std::string& memberId, int64_t nowMs,
                             std::string* error = nullptr);
    std::string assignmentStatus(const std::string& assignmentId,
                                 int64_t nowMs);
    AuthorizationResult authorize(const std::string& memberId,
                                  const std::string& assignmentId,
                                  const std::string& action, int64_t nowMs) const;
    std::string checkAuthorization(const std::string& memberId,
                                   const std::string& assignmentId,
                                   const std::string& action, int64_t nowMs);

    std::string createWork(const std::string& workId, const std::string& kind,
                           const std::string& title,
                           const std::string& ownerMemberId,
                           const std::string& ownerAssignmentId,
                           const std::string& inputJson, int64_t nowMs,
                           std::string* error = nullptr);
    std::string applyWorkEvent(const std::string& workId,
                               const std::string& eventId,
                               const std::string& eventType,
                               const std::string& newInputJson, int64_t nowMs,
                               std::string* error = nullptr);
    std::string addWorkNode(const NodeInput& node, std::string* error = nullptr);

    // Execution intents and synchronization with the real controller.
    std::string prepareIntent(const std::string& workId, int version,
                              const std::string& configId,
                              const std::vector<std::string>& nodeIds,
                              const std::string& idempotencyKey, int64_t nowMs,
                              std::string* error = nullptr,
                              const std::string& actorMemberId = {},
                              const std::string& actorAssignmentId = {});
    std::string submitIntent(const std::string& intentId,
                             const std::string& host, std::uint16_t port,
                             int64_t nowMs, bool persistFlowId = true,
                             std::string* error = nullptr);
    std::string recoverIntent(const std::string& intentId,
                              const std::string& host, std::uint16_t port,
                              int64_t nowMs, std::string* error = nullptr);
    std::string waitFlow(const std::string& intentId,
                         const std::string& host, std::uint16_t port,
                         int timeoutSeconds, std::string* error = nullptr);
    std::string syncIntent(const std::string& intentId,
                           const std::string& host, std::uint16_t port,
                           int64_t nowMs, std::string* error = nullptr);

    // Sealing independent work and adoption/decision checks.
    std::string sealDecision(const std::string& workId, int version,
                             const std::string& decisionId,
                             const std::string& proposerMemberId,
                             const std::string& proposerAssignmentId,
                             const std::string& verdictJson,
                             const std::vector<std::string>& contributionIds,
                             int64_t nowMs, std::string* error = nullptr);
    std::string adopt(const std::string& requestId,
                      const std::string& actorMemberId,
                      const std::string& actorAssignmentId,
                      const std::string& workId, int expectedVersion,
                      const std::string& decisionId, int64_t nowMs,
                      std::string* error = nullptr);

    // Independent persistence/query entry points (no controller/runtime).
    std::string queryWork(const std::string& workId) const;
    std::string queryLedger(const std::string& workId) const;
    std::string listIncomplete() const;
    std::string queryAll() const;
    std::string getAttempt(const std::string& jobId,
                           const std::string& leaseId) const;
    std::string listWorkIntents(const std::string& workId) const;

    // R6 delegation and reviewer handoff (implemented in handoff.cpp)
    std::string openHandoff(const std::string& requestId,
                            const std::string& actorMemberId,
                            const std::string& actorAssignmentId,
                            const std::string& handoffId,
                            const std::string& workId, int workVersion,
                            const std::string& reviewSlotId,
                            const std::string& originalNodeId,
                            const std::vector<std::string>& candidateMembers,
                            int64_t nowMs);
    std::string evaluateHandoffCandidates(const std::string& handoffId,
                                          int64_t nowMs);
    std::string inviteHandoff(const std::string& requestId,
                              const std::string& actorMemberId,
                              const std::string& actorAssignmentId,
                              const std::string& handoffId,
                              const std::string& memberId,
                              int64_t expiresMs, int64_t nowMs);
    std::string notifyHandoff(const std::string& handoffId, int64_t nowMs);
    std::string respondHandoff(const std::string& requestId,
                               const std::string& actorMemberId,
                               const std::string& actorAssignmentId,
                               const std::string& invitationId,
                               const std::string& action,
                               const std::string& note, int64_t nowMs);
    std::string expireHandoffInvitations(const std::string& handoffId,
                                         int64_t nowMs);
    std::string recoverHandoff(const std::string& handoffId,
                               const std::string& host, std::uint16_t port,
                               int64_t nowMs);
    std::string queryHandoff(const std::string& handoffId) const;
    std::string handoffTodo(const std::string& handoffId) const;

private:
    std::string canonicalInput(const std::string& workId, int version,
                               const std::string& nodeId,
                               const std::string& role,
                               const std::string& workInputJson) const;
    bool ensureSchema();
    bool exec(const char* sql);

    std::string path_;
    sqlite3* db_ = nullptr;
};

} // namespace continuity
