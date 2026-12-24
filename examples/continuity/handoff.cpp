#include "app_store.hpp"
#include "handoff_internal.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <sqlite3.h>

#include <algorithm>
#include <cstdio>
#include <functional>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "takt/http/sha256.hpp"

namespace continuity {
namespace {

using takt::http::sha256Hex;

std::string q(const std::string& value)
{
    std::string out = "\"";
    for (unsigned char c : value) {
        switch (c) {
        case '"': out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default:
            if (c < 0x20) {
                char buf[8];
                std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                out += buf;
            } else {
                out.push_back(static_cast<char>(c));
            }
        }
    }
    return out + "\"";
}

std::string errorJson(const std::string& reason, const std::string& message = {})
{
    return "{\"ok\":false,\"reason\":" + q(reason)
        + (message.empty() ? "" : ",\"error\":" + q(message)) + "}";
}

struct Stmt {
    sqlite3_stmt* stmt = nullptr;
    Stmt() = default;
    Stmt(const Stmt&) = delete;
    Stmt& operator=(const Stmt&) = delete;
    Stmt(Stmt&& other) noexcept : stmt(other.stmt) { other.stmt = nullptr; }
    Stmt& operator=(Stmt&& other) noexcept
    {
        if (this != &other) {
            if (stmt)
                sqlite3_finalize(stmt);
            stmt = other.stmt;
            other.stmt = nullptr;
        }
        return *this;
    }
    ~Stmt()
    {
        if (stmt)
            sqlite3_finalize(stmt);
    }
    sqlite3_stmt* get() const { return stmt; }
};

bool prepare(sqlite3* db, const std::string& sql, Stmt& out)
{
    if (!db)
        return false;
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &out.stmt, nullptr) != SQLITE_OK) {
        out.stmt = nullptr;
        return false;
    }
    return true;
}

void bindText(sqlite3_stmt* stmt, int index, const std::string& value)
{
    sqlite3_bind_text(stmt, index, value.data(), static_cast<int>(value.size()),
                      SQLITE_TRANSIENT);
}

void bindInt64(sqlite3_stmt* stmt, int index, int64_t value)
{
    sqlite3_bind_int64(stmt, index, value);
}

std::string colText(sqlite3_stmt* stmt, int index)
{
    const unsigned char* text = sqlite3_column_text(stmt, index);
    if (!text)
        return {};
    return std::string(reinterpret_cast<const char*>(text),
                       static_cast<std::size_t>(sqlite3_column_bytes(stmt, index)));
}

int64_t colInt64(sqlite3_stmt* stmt, int index)
{
    return sqlite3_column_int64(stmt, index);
}

bool execSql(sqlite3* db, const char* sql)
{
    if (!db)
        return false;
    char* message = nullptr;
    const int rc = sqlite3_exec(db, sql, nullptr, nullptr, &message);
    if (message)
        sqlite3_free(message);
    return rc == SQLITE_OK;
}

bool commitChecked(sqlite3* db, std::string& errorJsonOut)
{
    if (execSql(db, "COMMIT"))
        return true;
    const std::string message = sqlite3_errmsg(db);
    execSql(db, "ROLLBACK");
    errorJsonOut = errorJson("commit_failed", message);
    return false;
}

bool getStoredRequest(sqlite3* db, const std::string& requestId,
                      const std::string& kind, const std::string& hash,
                      std::string& result, bool& conflict)
{
    conflict = false;
    if (requestId.empty())
        return false;
    Stmt stmt;
    if (!prepare(db, "SELECT kind,input_hash,result_json FROM handoff_request WHERE request_id=?", stmt))
        return false;
    bindText(stmt.get(), 1, requestId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return false;
    if (colText(stmt.get(), 0) != kind || colText(stmt.get(), 1) != hash) {
        conflict = true;
        return true;
    }
    result = colText(stmt.get(), 2);
    return true;
}

bool storeRequest(sqlite3* db, const std::string& requestId,
                  const std::string& kind, const std::string& hash,
                  const std::string& result, int64_t nowMs)
{
    if (requestId.empty())
        return true;
    Stmt stmt;
    if (!prepare(db, "INSERT OR REPLACE INTO handoff_request(request_id,kind,input_hash,result_json,created_ms) VALUES(?,?,?,?,?)", stmt))
        return false;
    bindText(stmt.get(), 1, requestId);
    bindText(stmt.get(), 2, kind);
    bindText(stmt.get(), 3, hash);
    bindText(stmt.get(), 4, result);
    bindInt64(stmt.get(), 5, nowMs);
    return sqlite3_step(stmt.get()) == SQLITE_DONE;
}

struct HandoffRow {
    std::string handoffId;
    std::string workId;
    int workVersion = 0;
    std::string reviewSlotId;
    std::string originalNodeId;
    std::string originalMemberId;
    std::string originalAssignmentId;
    std::string configId;
    std::string ownerMemberId;
    std::string ownerAssignmentId;
    std::string status;
    std::string currentMemberId;
    std::string currentAssignmentId;
    std::string currentNodeId;
    int handoffVersion = 1;
    std::string todoId;
    std::string reason;
    std::string nextAction;
    std::string wakeCondition;
    int64_t createdMs = 0;
    int64_t updatedMs = 0;
};

bool loadHandoff(sqlite3* db, const std::string& handoffId, HandoffRow& out)
{
    Stmt stmt;
    if (!prepare(db, "SELECT handoff_id,work_id,work_version,review_slot_id,original_node_id,original_holder_member_id,original_holder_assignment_id,config_id,owner_member_id,owner_assignment_id,status,current_member_id,current_assignment_id,current_node_id,handoff_version,todo_id,reason,next_action,wake_condition,created_ms,updated_ms FROM handoff WHERE handoff_id=?", stmt))
        return false;
    bindText(stmt.get(), 1, handoffId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return false;
    out.handoffId = colText(stmt.get(), 0);
    out.workId = colText(stmt.get(), 1);
    out.workVersion = static_cast<int>(colInt64(stmt.get(), 2));
    out.reviewSlotId = colText(stmt.get(), 3);
    out.originalNodeId = colText(stmt.get(), 4);
    out.originalMemberId = colText(stmt.get(), 5);
    out.originalAssignmentId = colText(stmt.get(), 6);
    out.configId = colText(stmt.get(), 7);
    out.ownerMemberId = colText(stmt.get(), 8);
    out.ownerAssignmentId = colText(stmt.get(), 9);
    out.status = colText(stmt.get(), 10);
    out.currentMemberId = colText(stmt.get(), 11);
    out.currentAssignmentId = colText(stmt.get(), 12);
    out.currentNodeId = colText(stmt.get(), 13);
    out.handoffVersion = static_cast<int>(colInt64(stmt.get(), 14));
    out.todoId = colText(stmt.get(), 15);
    out.reason = colText(stmt.get(), 16);
    out.nextAction = colText(stmt.get(), 17);
    out.wakeCondition = colText(stmt.get(), 18);
    out.createdMs = colInt64(stmt.get(), 19);
    out.updatedMs = colInt64(stmt.get(), 20);
    return true;
}

bool insertEvent(sqlite3* db, const std::string& handoffId, int version,
                 const std::string& kind, const std::string& actorMember,
                 const std::string& actorAssignment, const std::string& member,
                 const std::string& assignment, int64_t nowMs,
                 const std::string& detailJson = "{}")
{
    Stmt stmt;
    if (!prepare(db, "INSERT INTO handoff_event(handoff_id,handoff_version,kind,actor_member_id,actor_assignment_id,member_id,assignment_id,at_ms,detail_json) VALUES(?,?,?,?,?,?,?,?,?)", stmt))
        return false;
    bindText(stmt.get(), 1, handoffId);
    bindInt64(stmt.get(), 2, version);
    bindText(stmt.get(), 3, kind);
    bindText(stmt.get(), 4, actorMember);
    bindText(stmt.get(), 5, actorAssignment);
    bindText(stmt.get(), 6, member);
    bindText(stmt.get(), 7, assignment);
    bindInt64(stmt.get(), 8, nowMs);
    bindText(stmt.get(), 9, detailJson);
    return sqlite3_step(stmt.get()) == SQLITE_DONE;
}

bool updateBlocker(sqlite3* db, const HandoffRow& handoff, const std::string& reason,
                   const std::string& nextAction, int64_t nowMs)
{
    std::string ownerPosition;
    {
        Stmt pos;
        if (prepare(db, "SELECT position_id FROM assignment WHERE id=?", pos)) {
            bindText(pos.get(), 1, handoff.ownerAssignmentId);
            if (sqlite3_step(pos.get()) == SQLITE_ROW)
                ownerPosition = colText(pos.get(), 0);
        }
    }
    Stmt stmt;
    if (!prepare(db, "INSERT INTO work_blocker(work_id,work_version,reason,responsible_assignment_id,responsible_member_id,position_id,next_action,created_ms) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(work_id,work_version) DO UPDATE SET reason=excluded.reason,responsible_assignment_id=excluded.responsible_assignment_id,responsible_member_id=excluded.responsible_member_id,position_id=excluded.position_id,next_action=excluded.next_action,created_ms=excluded.created_ms", stmt))
        return false;
    bindText(stmt.get(), 1, handoff.workId);
    bindInt64(stmt.get(), 2, handoff.workVersion);
    bindText(stmt.get(), 3, reason);
    bindText(stmt.get(), 4, handoff.ownerAssignmentId);
    bindText(stmt.get(), 5, handoff.ownerMemberId);
    bindText(stmt.get(), 6, ownerPosition);
    bindText(stmt.get(), 7, nextAction);
    bindInt64(stmt.get(), 8, nowMs);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE)
        return false;
    Stmt version;
    if (!prepare(db, "UPDATE work_version SET state='blocked' WHERE work_id=? AND version=? AND state NOT IN ('adopted','superseded')", version))
        return false;
    bindText(version.get(), 1, handoff.workId);
    bindInt64(version.get(), 2, handoff.workVersion);
    if (sqlite3_step(version.get()) != SQLITE_DONE)
        return false;
    return true;
}

std::string canonicalJson(const std::string& text)
{
    rapidjson::Document doc;
    doc.Parse(text.c_str(), text.size());
    if (doc.HasParseError() || !doc.IsObject())
        return text;
    std::function<void(const rapidjson::Value&, std::string&)> writeValue;
    writeValue = [&](const rapidjson::Value& value, std::string& out) {
        if (value.IsObject()) {
            std::vector<std::string> keys;
            for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
                keys.emplace_back(it->name.GetString(), it->name.GetStringLength());
            std::sort(keys.begin(), keys.end());
            out += '{';
            bool first = true;
            for (const auto& key : keys) {
                if (!first)
                    out += ',';
                first = false;
                out += q(key) + ':';
                auto it = value.FindMember(key.c_str());
                writeValue(it->value, out);
            }
            out += '}';
        } else if (value.IsArray()) {
            out += '[';
            for (rapidjson::SizeType i = 0; i < value.Size(); ++i) {
                if (i)
                    out += ',';
                writeValue(value[i], out);
            }
            out += ']';
        } else {
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            value.Accept(writer);
            out.append(buffer.GetString(), buffer.GetSize());
        }
    };
    std::string out;
    writeValue(doc, out);
    return out;
}

} // namespace

namespace {

struct EvalRow {
    std::string memberId;
    int rank = 0;
    bool eligible = false;
    std::string assignmentId;
    std::string reason;
};

struct CandidateRow {
    std::string memberId;
    int rank = 0;
    std::string approvedByMember;
    std::string approvedByAssignment;
};

std::vector<CandidateRow> candidateRows(sqlite3* db, const std::string& handoffId)
{
    std::vector<CandidateRow> rows;
    Stmt stmt;
    if (!prepare(db, "SELECT member_id,rank,approved_by_member_id,approved_by_assignment_id FROM handoff_candidate WHERE handoff_id=? ORDER BY rank,member_id", stmt))
        return rows;
    bindText(stmt.get(), 1, handoffId);
    while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
        CandidateRow row;
        row.memberId = colText(stmt.get(), 0);
        row.rank = static_cast<int>(colInt64(stmt.get(), 1));
        row.approvedByMember = colText(stmt.get(), 2);
        row.approvedByAssignment = colText(stmt.get(), 3);
        rows.push_back(std::move(row));
    }
    return rows;
}

EvalRow evaluateCandidate(sqlite3* db, AppStore& app, const HandoffRow& handoff,
                          const CandidateRow& candidate, int64_t nowMs)
{
    EvalRow out;
    out.memberId = candidate.memberId;
    out.rank = candidate.rank;

    Stmt member;
    bool exists = false;
    int64_t departedMs = 0;
    if (prepare(db, "SELECT departed_ms FROM member WHERE id=?", member)) {
        bindText(member.get(), 1, candidate.memberId);
        if (sqlite3_step(member.get()) == SQLITE_ROW) {
            exists = true;
            departedMs = colInt64(member.get(), 0);
        }
    }
    if (!exists) {
        out.reason = "member_not_found";
        return out;
    }
    if (candidate.memberId == handoff.ownerMemberId) {
        out.reason = "work_owner";
        return out;
    }
    if (candidate.memberId == handoff.originalMemberId) {
        out.reason = "original_reviewer";
        return out;
    }
    bool participated = false;
    {
        Stmt part;
        if (prepare(db, "SELECT 1 FROM participation WHERE work_id=? AND member_id=? LIMIT 1", part)) {
            bindText(part.get(), 1, handoff.workId);
            bindText(part.get(), 2, candidate.memberId);
            participated = sqlite3_step(part.get()) == SQLITE_ROW;
        }
    }
    if (participated) {
        out.reason = "already_participated";
        return out;
    }
    bool contributed = false;
    {
        Stmt con;
        if (prepare(db, "SELECT 1 FROM contribution WHERE work_id=? AND member_id=? LIMIT 1", con)) {
            bindText(con.get(), 1, handoff.workId);
            bindText(con.get(), 2, candidate.memberId);
            contributed = sqlite3_step(con.get()) == SQLITE_ROW;
        }
    }
    if (contributed) {
        out.reason = "existing_contributor";
        return out;
    }
    if (departedMs > 0 && nowMs >= departedMs) {
        out.reason = "member_departed";
        return out;
    }

    std::vector<std::string> assignments;
    Stmt assignment;
    if (prepare(db, "SELECT id FROM assignment WHERE member_id=? ORDER BY id", assignment)) {
        bindText(assignment.get(), 1, candidate.memberId);
        while (sqlite3_step(assignment.get()) == SQLITE_ROW)
            assignments.push_back(colText(assignment.get(), 0));
    }
    if (assignments.empty()) {
        out.reason = "no_review_assignment";
        return out;
    }
    std::vector<std::string> reasons;
    for (const std::string& assignmentId : assignments) {
        const AuthorizationResult check = app.authorize(candidate.memberId, assignmentId, "review", nowMs);
        if (check.ok) {
            out.eligible = true;
            out.assignmentId = assignmentId;
            out.reason = "eligible_review_assignment";
            return out;
        }
        reasons.push_back(check.reason);
    }
    auto preferred = [&reasons]() {
        const std::vector<std::string> order = {
            "permission_denied", "assignment_paused", "assignment_expired",
            "assignment_revoked", "assignment_departed", "assignment_not_started",
            "member_departed", "member_assignment_mismatch"};
        for (const std::string& wanted : order) {
            if (std::find(reasons.begin(), reasons.end(), wanted) != reasons.end())
                return wanted;
        }
        return reasons.empty() ? std::string("no_review_assignment") : reasons.front();
    };
    out.reason = preferred();
    return out;
}

std::vector<EvalRow> evaluateAll(sqlite3* db, AppStore& app,
                                 const HandoffRow& handoff, int64_t nowMs,
                                 bool persist, bool* failed = nullptr)
{
    if (failed)
        *failed = false;
    const auto candidates = candidateRows(db, handoff.handoffId);
    std::vector<EvalRow> rows;
    for (const auto& candidate : candidates)
        rows.push_back(evaluateCandidate(db, app, handoff, candidate, nowMs));
    if (persist) {
        Stmt del;
        if (!prepare(db, "DELETE FROM handoff_evaluation WHERE handoff_id=? AND handoff_version=?", del)) {
            if (failed) *failed = true;
            return rows;
        }
        bindText(del.get(), 1, handoff.handoffId);
        bindInt64(del.get(), 2, handoff.handoffVersion);
        if (sqlite3_step(del.get()) != SQLITE_DONE) {
            if (failed) *failed = true;
            return rows;
        }
        for (const auto& row : rows) {
            Stmt ins;
            if (!prepare(db, "INSERT INTO handoff_evaluation(handoff_id,member_id,handoff_version,evaluated_ms,eligible,assignment_id,reason) VALUES(?,?,?,?,?,?,?)", ins)) {
                if (failed) *failed = true;
                return rows;
            }
            bindText(ins.get(), 1, handoff.handoffId);
            bindText(ins.get(), 2, row.memberId);
            bindInt64(ins.get(), 3, handoff.handoffVersion);
            bindInt64(ins.get(), 4, nowMs);
            sqlite3_bind_int(ins.get(), 5, row.eligible ? 1 : 0);
            bindText(ins.get(), 6, row.assignmentId);
            bindText(ins.get(), 7, row.reason);
            if (sqlite3_step(ins.get()) != SQLITE_DONE) {
                if (failed) *failed = true;
                return rows;
            }
        }
    }
    return rows;
}

std::string latestTerminalInvitation(sqlite3* db, const std::string& handoffId,
                                      int version, const std::string& memberId)
{
    Stmt stmt;
    if (!prepare(db, "SELECT status FROM handoff_invitation WHERE handoff_id=? AND handoff_version=? AND member_id=? AND status IN ('declined','expired') ORDER BY updated_ms DESC, invitation_id DESC LIMIT 1", stmt))
        return {};
    bindText(stmt.get(), 1, handoffId);
    bindInt64(stmt.get(), 2, version);
    bindText(stmt.get(), 3, memberId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return {};
    return colText(stmt.get(), 0);
}

void postTerminalInvitationStatus(sqlite3* db, AppStore& app,
                                  const HandoffRow& h, int64_t nowMs,
                                  const std::string& fallbackReason,
                                  std::string& statusOut, std::string& reasonOut,
                                  std::string& nextOut, std::string& wakeOut)
{
    const auto evals = evaluateAll(db, app, h, nowMs, false);
    bool anyEligible = false;
    bool remaining = false;
    std::string nextMember, nextAssignment;
    for (const auto& row : evals) {
        if (!row.eligible)
            continue;
        anyEligible = true;
        if (latestTerminalInvitation(db, h.handoffId, h.handoffVersion,
                                     row.memberId).empty()) {
            remaining = true;
            if (nextMember.empty()) {
                nextMember = row.memberId;
                nextAssignment = row.assignmentId;
            }
        }
    }
    statusOut = "blocked";
    if (!anyEligible) {
        reasonOut = "no_eligible_candidate";
        nextOut = "owner amends approved candidate scope or waits for candidate qualification change";
        wakeOut = "candidate qualification or approved scope change";
    } else if (!remaining) {
        reasonOut = "candidate_scope_exhausted";
        nextOut = "approved candidate scope exhausted; owner amends approved scope or starts a new handoff";
        wakeOut = "owner amends approved scope or new handoff";
    } else {
        reasonOut = fallbackReason;
        nextOut = "owner invites next eligible candidate " + nextMember + "/"
            + nextAssignment + " in approved scope or stops";
        wakeOut = "owner action or candidate qualification change";
    }
}

std::string evalRowsJson(const std::vector<EvalRow>& rows)
{
    std::string out = "[";
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (i)
            out += ',';
        out += "{\"member_id\":" + q(rows[i].memberId)
            + ",\"rank\":" + std::to_string(rows[i].rank)
            + ",\"eligible\":" + (rows[i].eligible ? "true" : "false")
            + ",\"assignment_id\":" + q(rows[i].assignmentId)
            + ",\"reason\":" + q(rows[i].reason) + "}";
    }
    return out + "]";
}

std::string obligationJson(sqlite3* db, const std::string& handoffId,
                           int version = 0)
{
    Stmt stmt;
    const char* sql = version > 0
        ? "SELECT obligation_id,handoff_version,work_id,work_version,slot_id,node_id,member_id,assignment_id,config_id,status,intent_id,flow_id,created_ms,updated_ms FROM handoff_obligation WHERE handoff_id=? AND handoff_version=?"
        : "SELECT obligation_id,handoff_version,work_id,work_version,slot_id,node_id,member_id,assignment_id,config_id,status,intent_id,flow_id,created_ms,updated_ms FROM handoff_obligation WHERE handoff_id=? ORDER BY handoff_version DESC LIMIT 1";
    if (!prepare(db, sql, stmt))
        return "null";
    bindText(stmt.get(), 1, handoffId);
    if (version > 0)
        bindInt64(stmt.get(), 2, version);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return "null";
    return "{\"obligation_id\":" + q(colText(stmt.get(), 0))
        + ",\"handoff_version\":" + std::to_string(colInt64(stmt.get(), 1))
        + ",\"work_id\":" + q(colText(stmt.get(), 2))
        + ",\"work_version\":" + std::to_string(colInt64(stmt.get(), 3))
        + ",\"slot_id\":" + q(colText(stmt.get(), 4))
        + ",\"node_id\":" + q(colText(stmt.get(), 5))
        + ",\"member_id\":" + q(colText(stmt.get(), 6))
        + ",\"assignment_id\":" + q(colText(stmt.get(), 7))
        + ",\"config_id\":" + q(colText(stmt.get(), 8))
        + ",\"status\":" + q(colText(stmt.get(), 9))
        + ",\"intent_id\":" + q(colText(stmt.get(), 10))
        + ",\"flow_id\":" + q(colText(stmt.get(), 11))
        + ",\"created_ms\":" + std::to_string(colInt64(stmt.get(), 12))
        + ",\"updated_ms\":" + std::to_string(colInt64(stmt.get(), 13)) + "}";
}

} // namespace

namespace {

std::string invitationsJson(sqlite3* db, const std::string& handoffId);
std::string candidatesJson(sqlite3* db, const HandoffRow& h);

std::string handoffObjectJson(sqlite3* db, const HandoffRow& h)
{
    return "{\"handoff_id\":" + q(h.handoffId)
        + ",\"work_id\":" + q(h.workId)
        + ",\"work_version\":" + std::to_string(h.workVersion)
        + ",\"review_slot_id\":" + q(h.reviewSlotId)
        + ",\"original_node_id\":" + q(h.originalNodeId)
        + ",\"original_holder_member_id\":" + q(h.originalMemberId)
        + ",\"original_holder_assignment_id\":" + q(h.originalAssignmentId)
        + ",\"config_id\":" + q(h.configId)
        + ",\"owner_member_id\":" + q(h.ownerMemberId)
        + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
        + ",\"status\":" + q(h.status)
        + ",\"current_member_id\":" + q(h.currentMemberId)
        + ",\"current_assignment_id\":" + q(h.currentAssignmentId)
        + ",\"current_node_id\":" + q(h.currentNodeId)
        + ",\"current_holder\":{\"member_id\":" + q(h.currentMemberId)
            + ",\"assignment_id\":" + q(h.currentAssignmentId)
            + ",\"node_id\":" + q(h.currentNodeId) + "}"
        + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
        + ",\"todo_id\":" + q(h.todoId)
        + ",\"reason\":" + q(h.reason)
        + ",\"next_action\":" + q(h.nextAction)
        + ",\"wake_condition\":" + q(h.wakeCondition)
        + ",\"todo\":" + obligationJson(db, h.handoffId)
        + ",\"candidates\":" + candidatesJson(db, h)
        + ",\"invitations\":" + invitationsJson(db, h.handoffId)
        + ",\"created_ms\":" + std::to_string(h.createdMs)
        + ",\"updated_ms\":" + std::to_string(h.updatedMs) + "}";
}

std::string invitationsJson(sqlite3* db, const std::string& handoffId)
{
    std::string out = "[";
    Stmt stmt;
    if (prepare(db, "SELECT invitation_id,handoff_version,member_id,assignment_id,status,request_id,response_note,invited_by_member_id,invited_by_assignment_id,created_ms,expires_ms,responded_ms,updated_ms FROM handoff_invitation WHERE handoff_id=? ORDER BY created_ms,invitation_id", stmt)) {
        bindText(stmt.get(), 1, handoffId);
        bool first = true;
        while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"invitation_id\":" + q(colText(stmt.get(), 0))
                + ",\"handoff_version\":" + std::to_string(colInt64(stmt.get(), 1))
                + ",\"member_id\":" + q(colText(stmt.get(), 2))
                + ",\"assignment_id\":" + q(colText(stmt.get(), 3))
                + ",\"status\":" + q(colText(stmt.get(), 4))
                + ",\"request_id\":" + q(colText(stmt.get(), 5))
                + ",\"response_note\":" + q(colText(stmt.get(), 6))
                + ",\"invited_by_member_id\":" + q(colText(stmt.get(), 7))
                + ",\"invited_by_assignment_id\":" + q(colText(stmt.get(), 8))
                + ",\"created_ms\":" + std::to_string(colInt64(stmt.get(), 9))
                + ",\"expires_ms\":" + std::to_string(colInt64(stmt.get(), 10))
                + ",\"responded_ms\":" + std::to_string(colInt64(stmt.get(), 11))
                + ",\"updated_ms\":" + std::to_string(colInt64(stmt.get(), 12)) + "}";
        }
    }
    return out + "]";
}

std::string candidatesJson(sqlite3* db, const HandoffRow& h)
{
    const auto candidates = candidateRows(db, h.handoffId);
    std::string out = "[";
    for (std::size_t i = 0; i < candidates.size(); ++i) {
        const CandidateRow& c = candidates[i];
        if (i)
            out += ',';
        std::string assignmentId, reason = "not_evaluated";
        bool eligible = false;
        bool evaluated = false;
        int evaluatedVersion = 0;
        Stmt eval;
        if (prepare(db, "SELECT eligible,assignment_id,reason,handoff_version FROM handoff_evaluation WHERE handoff_id=? AND member_id=? ORDER BY handoff_version DESC,evaluated_ms DESC LIMIT 1", eval)) {
            bindText(eval.get(), 1, h.handoffId);
            bindText(eval.get(), 2, c.memberId);
            if (sqlite3_step(eval.get()) == SQLITE_ROW) {
                evaluated = true;
                eligible = colInt64(eval.get(), 0) != 0;
                assignmentId = colText(eval.get(), 1);
                reason = colText(eval.get(), 2);
                evaluatedVersion = static_cast<int>(colInt64(eval.get(), 3));
            }
        }
        out += "{\"member_id\":" + q(c.memberId)
            + ",\"rank\":" + std::to_string(c.rank)
            + ",\"approved_by_member_id\":" + q(c.approvedByMember)
            + ",\"approved_by_assignment_id\":" + q(c.approvedByAssignment)
            + ",\"evaluated\":" + (evaluated ? "true" : "false")
            + ",\"evaluated_handoff_version\":" + std::to_string(evaluatedVersion)
            + ",\"eligible\":" + (eligible ? "true" : "false")
            + ",\"assignment_id\":" + q(assignmentId)
            + ",\"reason\":" + q(reason) + "}";
    }
    return out + "]";
}

std::string eventsJson(sqlite3* db, const std::string& handoffId)
{
    std::string out = "[";
    Stmt stmt;
    if (prepare(db, "SELECT event_id,handoff_version,kind,actor_member_id,actor_assignment_id,member_id,assignment_id,at_ms,detail_json FROM handoff_event WHERE handoff_id=? ORDER BY event_id", stmt)) {
        bindText(stmt.get(), 1, handoffId);
        bool first = true;
        while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"event_id\":" + std::to_string(colInt64(stmt.get(), 0))
                + ",\"handoff_version\":" + std::to_string(colInt64(stmt.get(), 1))
                + ",\"kind\":" + q(colText(stmt.get(), 2))
                + ",\"actor_member_id\":" + q(colText(stmt.get(), 3))
                + ",\"actor_assignment_id\":" + q(colText(stmt.get(), 4))
                + ",\"member_id\":" + q(colText(stmt.get(), 5))
                + ",\"assignment_id\":" + q(colText(stmt.get(), 6))
                + ",\"at_ms\":" + std::to_string(colInt64(stmt.get(), 7))
                + ",\"detail\":" + colText(stmt.get(), 8) + "}";
        }
    }
    return out + "]";
}

std::string obligationsForWork(sqlite3* db, const std::string& workId)
{
    std::string out = "[";
    Stmt stmt;
    if (prepare(db, "SELECT obligation_id,handoff_id,handoff_version,work_version,slot_id,node_id,member_id,assignment_id,config_id,status,intent_id,flow_id,created_ms,updated_ms FROM handoff_obligation WHERE work_id=? ORDER BY created_ms,obligation_id", stmt)) {
        bindText(stmt.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"obligation_id\":" + q(colText(stmt.get(), 0))
                + ",\"handoff_id\":" + q(colText(stmt.get(), 1))
                + ",\"handoff_version\":" + std::to_string(colInt64(stmt.get(), 2))
                + ",\"work_id\":" + q(workId)
                + ",\"work_version\":" + std::to_string(colInt64(stmt.get(), 3))
                + ",\"slot_id\":" + q(colText(stmt.get(), 4))
                + ",\"node_id\":" + q(colText(stmt.get(), 5))
                + ",\"member_id\":" + q(colText(stmt.get(), 6))
                + ",\"assignment_id\":" + q(colText(stmt.get(), 7))
                + ",\"config_id\":" + q(colText(stmt.get(), 8))
                + ",\"status\":" + q(colText(stmt.get(), 9))
                + ",\"intent_id\":" + q(colText(stmt.get(), 10))
                + ",\"flow_id\":" + q(colText(stmt.get(), 11))
                + ",\"created_ms\":" + std::to_string(colInt64(stmt.get(), 12))
                + ",\"updated_ms\":" + std::to_string(colInt64(stmt.get(), 13)) + "}";
        }
    }
    return out + "]";
}

std::string handoffsForWork(sqlite3* db, const std::string& workId,
                            std::vector<HandoffRow>* rowsOut = nullptr)
{
    std::vector<HandoffRow> rows;
    std::string ids;
    Stmt idStmt;
    if (prepare(db, "SELECT handoff_id FROM handoff WHERE work_id=? ORDER BY created_ms,handoff_id", idStmt)) {
        bindText(idStmt.get(), 1, workId);
        while (sqlite3_step(idStmt.get()) == SQLITE_ROW)
            ids += colText(idStmt.get(), 0) + "\n";
    }
    std::stringstream stream(ids);
    std::string id;
    while (std::getline(stream, id)) {
        if (id.empty())
            continue;
        HandoffRow row;
        if (loadHandoff(db, id, row))
            rows.push_back(std::move(row));
    }
    if (rowsOut)
        *rowsOut = rows;
    std::string out = "[";
    for (std::size_t i = 0; i < rows.size(); ++i) {
        if (i)
            out += ',';
        out += handoffObjectJson(db, rows[i]);
    }
    return out + "]";
}

} // namespace

std::string detail::handoffWorkJson(sqlite3* db, const std::string& workId)
{
    std::vector<HandoffRow> rows;
    const std::string all = handoffsForWork(db, workId, &rows);
    std::string current = "null";
    if (!rows.empty()) {
        // Prefer the latest non-cancelled handoff; latest otherwise.
        const HandoffRow* chosen = &rows.back();
        for (auto it = rows.rbegin(); it != rows.rend(); ++it) {
            if (it->status != "cancelled") {
                chosen = &(*it);
                break;
            }
        }
        current = handoffObjectJson(db, *chosen);
    }
    std::string events = "[";
    bool firstEvent = true;
    for (const auto& row : rows) {
        Stmt stmt;
        if (!prepare(db, "SELECT event_id,handoff_version,kind,actor_member_id,actor_assignment_id,member_id,assignment_id,at_ms,detail_json FROM handoff_event WHERE handoff_id=? ORDER BY event_id", stmt))
            continue;
        bindText(stmt.get(), 1, row.handoffId);
        while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
            if (!firstEvent)
                events += ',';
            firstEvent = false;
            events += "{\"handoff_id\":" + q(row.handoffId)
                + ",\"event_id\":" + std::to_string(colInt64(stmt.get(), 0))
                + ",\"handoff_version\":" + std::to_string(colInt64(stmt.get(), 1))
                + ",\"kind\":" + q(colText(stmt.get(), 2))
                + ",\"actor_member_id\":" + q(colText(stmt.get(), 3))
                + ",\"actor_assignment_id\":" + q(colText(stmt.get(), 4))
                + ",\"member_id\":" + q(colText(stmt.get(), 5))
                + ",\"assignment_id\":" + q(colText(stmt.get(), 6))
                + ",\"at_ms\":" + std::to_string(colInt64(stmt.get(), 7))
                + ",\"detail\":" + colText(stmt.get(), 8) + "}";
        }
    }
    events += "]";
    return "\"handoff\":" + current + ",\"handoffs\":" + all
        + ",\"obligations\":" + obligationsForWork(db, workId)
        + ",\"handoff_events\":" + events;
}

std::string detail::handoffIncompleteJson(sqlite3* db, const std::string& workId,
                                          int version)
{
    std::vector<HandoffRow> rows;
    handoffsForWork(db, workId, &rows);
    const HandoffRow* chosen = nullptr;
    for (auto it = rows.rbegin(); it != rows.rend(); ++it) {
        if (it->workVersion == version) {
            chosen = &(*it);
            break;
        }
    }
    if (!chosen)
        return "\"handoff\":null";
    return "\"handoff\":" + handoffObjectJson(db, *chosen);
}

std::string AppStore::queryHandoff(const std::string& handoffId) const
{
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h))
        return errorJson("handoff_not_found", handoffId);
    return "{\"ok\":true,\"handoff\":" + handoffObjectJson(db_, h)
        + ",\"candidates\":" + candidatesJson(db_, h)
        + ",\"invitations\":" + invitationsJson(db_, h.handoffId)
        + ",\"obligations\":" + obligationsForWork(db_, h.workId)
        + ",\"events\":" + eventsJson(db_, h.handoffId) + "}";
}

std::string AppStore::handoffTodo(const std::string& handoffId) const
{
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h))
        return errorJson("handoff_not_found", handoffId);
    return "{\"ok\":true,\"handoff_id\":" + q(h.handoffId)
        + ",\"work_id\":" + q(h.workId)
        + ",\"owner_member_id\":" + q(h.ownerMemberId)
        + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
        + ",\"status\":" + q(h.status)
        + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
        + ",\"current_holder\":{\"member_id\":" + q(h.currentMemberId)
            + ",\"assignment_id\":" + q(h.currentAssignmentId)
            + ",\"node_id\":" + q(h.currentNodeId) + "}"
        + ",\"todo\":" + obligationJson(db_, h.handoffId)
        + ",\"next_action\":" + q(h.nextAction)
        + ",\"wake_condition\":" + q(h.wakeCondition) + "}";
}

std::string AppStore::openHandoff(const std::string& requestId,
                                  const std::string& actorMemberId,
                                  const std::string& actorAssignmentId,
                                  const std::string& handoffId,
                                  const std::string& workId, int workVersion,
                                  const std::string& reviewSlotId,
                                  const std::string& originalNodeId,
                                  const std::vector<std::string>& candidateMembers,
                                  int64_t nowMs)
{
    if (requestId.empty() || handoffId.empty() || workId.empty()
        || originalNodeId.empty() || actorMemberId.empty() || actorAssignmentId.empty())
        return errorJson("invalid_arguments");
    std::string payload = handoffId + "|" + workId + "|" + std::to_string(workVersion)
        + "|" + reviewSlotId + "|" + originalNodeId + "|" + actorMemberId
        + "|" + actorAssignmentId;
    for (const auto& member : candidateMembers)
        payload += "|" + member;
    const std::string hash = sha256Hex(payload);
    if (!execSql(db_, "BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payloadError) {
        execSql(db_, "ROLLBACK");
        return payloadError;
    };
    std::string stored;
    bool conflict = false;
    if (getStoredRequest(db_, requestId, "open_handoff", hash, stored, conflict)) {
        if (conflict)
            return rollback(errorJson("request_id_conflict"));
        if (!execSql(db_, "COMMIT"))
            return errorJson("commit_failed", sqlite3_errmsg(db_));
        return stored;
    }
    std::string selectError;
    std::string ownerMember, ownerAssignment;
    int currentVersion = 0, adoptedVersion = 0;
    {
        Stmt stmt;
        if (!prepare(db_, "SELECT current_version,adopted_version,owner_member_id,owner_assignment_id FROM work WHERE id=?", stmt))
            return rollback(errorJson("db_error", "cannot read work"));
        bindText(stmt.get(), 1, workId);
        if (sqlite3_step(stmt.get()) != SQLITE_ROW)
            return rollback(errorJson("work_not_found", workId));
        currentVersion = static_cast<int>(colInt64(stmt.get(), 0));
        adoptedVersion = static_cast<int>(colInt64(stmt.get(), 1));
        ownerMember = colText(stmt.get(), 2);
        ownerAssignment = colText(stmt.get(), 3);
    }
    if (currentVersion != workVersion)
        return rollback(errorJson("stale_work_version"));
    if (adoptedVersion >= workVersion)
        return rollback(errorJson("work_already_adopted"));
    if (actorMemberId != ownerMember || actorAssignmentId != ownerAssignment)
        return rollback(errorJson("not_work_owner"));
    const AuthorizationResult ownerAuth = authorize(actorMemberId, actorAssignmentId, "own", nowMs);
    if (!ownerAuth.ok) {
        return rollback("{\"ok\":false,\"reason\":\"owner_authorization_invalid\","
            "\"detail_reason\":" + q(ownerAuth.reason) + "}");
    }
    std::string nodeRole, originalMember, originalAssignment, configId;
    {
        Stmt stmt;
        if (!prepare(db_, "SELECT role,member_id,assignment_id,config_id FROM work_node WHERE work_id=? AND node_id=?", stmt))
            return rollback(errorJson("db_error", "cannot read work node"));
        bindText(stmt.get(), 1, workId);
        bindText(stmt.get(), 2, originalNodeId);
        if (sqlite3_step(stmt.get()) != SQLITE_ROW)
            return rollback(errorJson("original_node_not_found", originalNodeId));
        nodeRole = colText(stmt.get(), 0);
        originalMember = colText(stmt.get(), 1);
        originalAssignment = colText(stmt.get(), 2);
        configId = colText(stmt.get(), 3);
    }
    if (nodeRole != "reviewer" && nodeRole != "reviewer_proposer")
        return rollback(errorJson("original_node_not_reviewer", originalNodeId));
    const AuthorizationResult originalAuth = authorize(originalMember, originalAssignment, "review", nowMs);
    if (originalAuth.ok)
        return rollback(errorJson("original_holder_still_valid", originalMember));
    HandoffRow existingHandoff;
    if (loadHandoff(db_, handoffId, existingHandoff))
        return rollback(errorJson("handoff_exists", handoffId));
    {
        Stmt active;
        if (prepare(db_, "SELECT handoff_id,status FROM handoff WHERE work_id=? AND work_version=? AND original_node_id=?", active)) {
            bindText(active.get(), 1, workId);
            bindInt64(active.get(), 2, workVersion);
            bindText(active.get(), 3, originalNodeId);
            if (sqlite3_step(active.get()) == SQLITE_ROW) {
                const std::string status = colText(active.get(), 1);
                if (status != "cancelled" && status != "superseded")
                    return rollback("{\"ok\":false,\"reason\":\"handoff_already_active\","
                        "\"handoff_id\":" + q(colText(active.get(), 0)) + "}");
            }
        }
    }
    const std::string slot = reviewSlotId.empty() ? originalNodeId : reviewSlotId;
    {
        Stmt ins;
        if (!prepare(db_, "INSERT INTO handoff(handoff_id,work_id,work_version,review_slot_id,original_node_id,original_holder_member_id,original_holder_assignment_id,config_id,owner_member_id,owner_assignment_id,status,handoff_version,reason,next_action,wake_condition,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?,?,?,'open',1,'missing_valid_reviewer','evaluate approved candidate scope and invite an eligible reviewer','eligible reviewer accepts or scope exhausted',?,?)", ins))
            return rollback(errorJson("db_error", "cannot insert handoff"));
        bindText(ins.get(), 1, handoffId);
        bindText(ins.get(), 2, workId);
        bindInt64(ins.get(), 3, workVersion);
        bindText(ins.get(), 4, slot);
        bindText(ins.get(), 5, originalNodeId);
        bindText(ins.get(), 6, originalMember);
        bindText(ins.get(), 7, originalAssignment);
        bindText(ins.get(), 8, configId);
        bindText(ins.get(), 9, ownerMember);
        bindText(ins.get(), 10, ownerAssignment);
        bindInt64(ins.get(), 11, nowMs);
        bindInt64(ins.get(), 12, nowMs);
        if (sqlite3_step(ins.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    std::set<std::string> seen;
    int rank = 0;
    for (const auto& member : candidateMembers) {
        if (member.empty() || !seen.insert(member).second)
            continue;
        ++rank;
        Stmt ins;
        if (!prepare(db_, "INSERT INTO handoff_candidate(handoff_id,member_id,rank,approved_by_member_id,approved_by_assignment_id,created_ms) VALUES(?,?,?,?,?,?)", ins))
            return rollback(errorJson("db_error", "cannot insert candidate"));
        bindText(ins.get(), 1, handoffId);
        bindText(ins.get(), 2, member);
        bindInt64(ins.get(), 3, rank);
        bindText(ins.get(), 4, actorMemberId);
        bindText(ins.get(), 5, actorAssignmentId);
        bindInt64(ins.get(), 6, nowMs);
        if (sqlite3_step(ins.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h))
        return rollback(errorJson("db_error", "cannot reload handoff"));
    if (!insertEvent(db_, handoffId, 1, "handoff_opened", actorMemberId,
                     actorAssignmentId, originalMember, originalAssignment, nowMs,
                     "{\"original_node_id\":" + q(originalNodeId)
                         + ",\"review_slot_id\":" + q(slot)
                         + ",\"reason\":\"missing_valid_reviewer\"}"))
        return rollback(errorJson("db_error", "cannot record handoff opened event"));
    if (!updateBlocker(db_, h, "handoff_open",
                       "evaluate approved candidate scope and invite an eligible reviewer",
                       nowMs))
        return rollback(errorJson("db_error", "cannot record handoff blocker"));
    HandoffRow updated;
    if (!loadHandoff(db_, handoffId, updated))
        return rollback(errorJson("db_error", "cannot reload handoff"));
    bool evalFailed = false;
    const auto evals = evaluateAll(db_, *this, updated, nowMs, true, &evalFailed);
    if (evalFailed)
        return rollback(errorJson("db_error", "cannot record candidate evaluation"));
    std::string result = "{\"ok\":true,\"handoff_id\":" + q(handoffId)
        + ",\"work_id\":" + q(workId)
        + ",\"work_version\":" + std::to_string(workVersion)
        + ",\"review_slot_id\":" + q(slot)
        + ",\"original_node_id\":" + q(originalNodeId)
        + ",\"original_holder_member_id\":" + q(originalMember)
        + ",\"original_holder_assignment_id\":" + q(originalAssignment)
        + ",\"config_id\":" + q(configId)
        + ",\"owner_member_id\":" + q(ownerMember)
        + ",\"owner_assignment_id\":" + q(ownerAssignment)
        + ",\"status\":\"open\",\"handoff_version\":1,"
        + "\"candidates\":" + evalRowsJson(evals)
        + "}";
    if (!storeRequest(db_, requestId, "open_handoff", hash, result, nowMs))
        return rollback(errorJson("db_error", "cannot record handoff open result"));
    if (!execSql(db_, "COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        execSql(db_, "ROLLBACK");
        return errorJson("commit_failed", message);
    }
    (void)selectError;
    return result;
}

std::string AppStore::evaluateHandoffCandidates(const std::string& handoffId,
                                                int64_t nowMs)
{
    if (!execSql(db_, "BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h)) {
        execSql(db_, "ROLLBACK");
        return errorJson("handoff_not_found", handoffId);
    }
    if (!h.currentMemberId.empty() || h.status == "waiting_execution"
        || h.status == "result_ready" || h.status == "disputed"
        || h.status == "fulfilled" || h.status == "cancelled") {
        // Re-evaluation must never erase an accepted holder, an in-progress
        // obligation, or a pending dispute. Return the authoritative state.
        const auto evals = evaluateAll(db_, *this, h, nowMs, false);
        int eligibleCount = 0;
        for (const auto& row : evals)
            if (row.eligible) ++eligibleCount;
        std::string result = "{\"ok\":true,\"handoff_id\":" + q(handoffId)
            + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
            + ",\"status\":" + q(h.status)
            + ",\"current_holder\":{\"member_id\":" + q(h.currentMemberId)
                + ",\"assignment_id\":" + q(h.currentAssignmentId)
                + ",\"node_id\":" + q(h.currentNodeId) + "}"
            + ",\"current_member_id\":" + q(h.currentMemberId)
            + ",\"current_assignment_id\":" + q(h.currentAssignmentId)
            + ",\"current_node_id\":" + q(h.currentNodeId)
            + ",\"reason\":" + q(h.reason)
            + ",\"next_action\":" + q(h.nextAction)
            + ",\"wake_condition\":" + q(h.wakeCondition)
            + ",\"eligible_count\":" + std::to_string(eligibleCount)
            + ",\"selected_member_id\":\"\""
            + ",\"selected_assignment_id\":\"\""
            + ",\"unchanged\":true"
            + ",\"candidates\":" + evalRowsJson(evals) + "}";
        if (!execSql(db_, "COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            execSql(db_, "ROLLBACK");
            return errorJson("commit_failed", message);
        }
        return result;
    }
    bool evalFailed = false;
    const auto evals = evaluateAll(db_, *this, h, nowMs, true, &evalFailed);
    if (evalFailed) {
        execSql(db_, "ROLLBACK");
        return errorJson("db_error", "cannot persist candidate evaluation");
    }
    bool anyEligible = false;
    bool remaining = false;
    std::string selectedMember, selectedAssignment;
    for (const auto& row : evals) {
        if (!row.eligible)
            continue;
        anyEligible = true;
        if (latestTerminalInvitation(db_, handoffId, h.handoffVersion,
                                     row.memberId).empty()) {
            remaining = true;
            if (selectedMember.empty()) {
                selectedMember = row.memberId;
                selectedAssignment = row.assignmentId;
            }
        }
    }
    int pending = 0;
    {
        Stmt stmt;
        if (prepare(db_, "SELECT COUNT(*) FROM handoff_invitation WHERE handoff_id=? AND status='pending'", stmt)) {
            bindText(stmt.get(), 1, handoffId);
            if (sqlite3_step(stmt.get()) == SQLITE_ROW)
                pending = static_cast<int>(colInt64(stmt.get(), 0));
        }
    }
    std::string newStatus = h.status;
    std::string reason, nextAction, wakeCondition;
    if (pending > 0) {
        newStatus = "inviting";
        reason = h.reason;
        nextAction = h.nextAction;
        wakeCondition = h.wakeCondition;
    } else if (anyEligible && !remaining) {
        newStatus = "blocked";
        reason = "candidate_scope_exhausted";
        nextAction = "approved candidate scope exhausted; owner amends approved scope or starts a new handoff";
        wakeCondition = "owner amends approved scope or new handoff";
    } else if (anyEligible) {
        newStatus = "open";
        reason = "eligible_candidates_found";
        nextAction = "owner invites first eligible candidate " + selectedMember
            + "/" + selectedAssignment;
        wakeCondition = "owner invitation or candidate qualification change";
    } else {
        newStatus = "blocked";
        reason = "no_eligible_candidate";
        nextAction = "owner amends approved candidate scope or waits for candidate qualification change";
        wakeCondition = "candidate qualification or approved scope change";
    }
    const bool changed = newStatus != h.status || reason != h.reason
        || nextAction != h.nextAction;
    {
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff SET status=?,reason=?,next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", upd)) {
            execSql(db_, "ROLLBACK");
            return errorJson("db_error", "cannot update handoff evaluation state");
        }
        bindText(upd.get(), 1, newStatus);
        bindText(upd.get(), 2, reason);
        bindText(upd.get(), 3, nextAction);
        bindText(upd.get(), 4, wakeCondition);
        bindInt64(upd.get(), 5, nowMs);
        bindText(upd.get(), 6, handoffId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE) {
            execSql(db_, "ROLLBACK");
            return errorJson("db_error", sqlite3_errmsg(db_));
        }
    }
    HandoffRow updated = h;
    updated.status = newStatus;
    updated.reason = reason;
    updated.nextAction = nextAction;
    updated.wakeCondition = wakeCondition;
    if (pending == 0) {
        if (!updateBlocker(db_, updated,
                           anyEligible && remaining ? "handoff_open" : reason,
                           nextAction, nowMs)) {
            execSql(db_, "ROLLBACK");
            return errorJson("db_error", "cannot update handoff blocker");
        }
    }
    if (changed) {
        if (!insertEvent(db_, handoffId, h.handoffVersion, "candidates_evaluated", "", "", "", "",
                         nowMs, "{\"eligible_count\":" + std::to_string(
                             std::count_if(evals.begin(), evals.end(), [](const EvalRow& r) { return r.eligible; }))
                             + ",\"reason\":" + q(reason) + "}")) {
            execSql(db_, "ROLLBACK");
            return errorJson("db_error", "cannot record candidate evaluation event");
        }
    }
    std::string result = "{\"ok\":true,\"handoff_id\":" + q(handoffId)
        + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
        + ",\"status\":" + q(newStatus)
        + ",\"eligible_count\":" + std::to_string(
            std::count_if(evals.begin(), evals.end(), [](const EvalRow& r) { return r.eligible; }))
        + ",\"selected_member_id\":" + q(selectedMember)
        + ",\"selected_assignment_id\":" + q(selectedAssignment)
        + ",\"reason\":" + q(reason)
        + ",\"next_action\":" + q(nextAction)
        + ",\"wake_condition\":" + q(wakeCondition)
        + ",\"candidates\":" + evalRowsJson(evals) + "}";
    if (!execSql(db_, "COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        execSql(db_, "ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return result;
}

namespace {

std::vector<std::string> expirePendingInternal(sqlite3* db, AppStore& app,
                                               const std::string& handoffId,
                                               int64_t nowMs, bool& changed,
                                               bool& failed)
{
    changed = false;
    failed = false;
    std::vector<std::string> expired;
    struct Pending {
        std::string id, member, assignment;
        int version = 0;
        int64_t expires = 0;
    };
    std::vector<Pending> pending;
    {
        Stmt stmt;
        if (!prepare(db, "SELECT invitation_id,member_id,assignment_id,handoff_version,expires_ms FROM handoff_invitation WHERE handoff_id=? AND status='pending'", stmt)) {
            failed = true;
            return expired;
        }
        bindText(stmt.get(), 1, handoffId);
        while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
            Pending row;
            row.id = colText(stmt.get(), 0);
            row.member = colText(stmt.get(), 1);
            row.assignment = colText(stmt.get(), 2);
            row.version = static_cast<int>(colInt64(stmt.get(), 3));
            row.expires = colInt64(stmt.get(), 4);
            pending.push_back(std::move(row));
        }
    }
    for (const auto& row : pending) {
        if (nowMs < row.expires)
            continue;
        Stmt upd;
        if (!prepare(db, "UPDATE handoff_invitation SET status='expired',responded_ms=?,response_note='deadline reached',updated_ms=? WHERE invitation_id=? AND status='pending'", upd)) {
            failed = true;
            return expired;
        }
        bindInt64(upd.get(), 1, nowMs);
        bindInt64(upd.get(), 2, nowMs);
        bindText(upd.get(), 3, row.id);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db) != 1) {
            failed = true;
            return expired;
        }
        expired.push_back(row.id);
        if (!insertEvent(db, handoffId, row.version, "invitation_expired", "", "",
                         row.member, row.assignment, nowMs,
                         "{\"invitation_id\":" + q(row.id)
                             + ",\"expires_ms\":" + std::to_string(row.expires) + "}")) {
            failed = true;
            return expired;
        }
    }
    changed = !expired.empty();
    if (changed) {
        HandoffRow h;
        if (!loadHandoff(db, handoffId, h)) {
            failed = true;
            return expired;
        }
        std::string statusOut, reasonOut, nextAction, wake;
        postTerminalInvitationStatus(db, app, h, nowMs, "invitation_expired",
                                     statusOut, reasonOut, nextAction, wake);
        Stmt upd;
        if (!prepare(db, "UPDATE handoff SET status=?,reason=?,next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", upd)) {
            failed = true;
            return expired;
        }
        bindText(upd.get(), 1, statusOut);
        bindText(upd.get(), 2, reasonOut);
        bindText(upd.get(), 3, nextAction);
        bindText(upd.get(), 4, wake);
        bindInt64(upd.get(), 5, nowMs);
        bindText(upd.get(), 6, handoffId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE) {
            failed = true;
            return expired;
        }
        h.status = statusOut;
        h.reason = reasonOut;
        h.nextAction = nextAction;
        h.wakeCondition = wake;
        if (!updateBlocker(db, h, reasonOut, nextAction, nowMs)) {
            failed = true;
            return expired;
        }
    }
    return expired;
}

} // namespace

std::string AppStore::inviteHandoff(const std::string& requestId,
                                    const std::string& actorMemberId,
                                    const std::string& actorAssignmentId,
                                    const std::string& handoffId,
                                    const std::string& memberId,
                                    int64_t expiresMs, int64_t nowMs)
{
    if (requestId.empty() || handoffId.empty() || memberId.empty()
        || actorMemberId.empty() || actorAssignmentId.empty())
        return errorJson("invalid_arguments");
    const std::string hash = sha256Hex("invite|" + handoffId + "|" + memberId + "|"
        + actorMemberId + "|" + actorAssignmentId + "|" + std::to_string(expiresMs));
    if (!execSql(db_, "BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        execSql(db_, "ROLLBACK");
        return payload;
    };
    std::string stored;
    bool conflict = false;
    if (getStoredRequest(db_, requestId, "invite", hash, stored, conflict)) {
        if (conflict)
            return rollback(errorJson("request_id_conflict"));
        if (!execSql(db_, "COMMIT"))
            return errorJson("commit_failed", sqlite3_errmsg(db_));
        return stored;
    }
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h))
        return rollback(errorJson("handoff_not_found", handoffId));
    if (actorMemberId != h.ownerMemberId || actorAssignmentId != h.ownerAssignmentId)
        return rollback(errorJson("not_work_owner"));
    const AuthorizationResult ownerAuth = authorize(actorMemberId, actorAssignmentId, "own", nowMs);
    if (!ownerAuth.ok) {
        return rollback("{\"ok\":false,\"reason\":\"owner_authorization_invalid\","
            "\"detail_reason\":" + q(ownerAuth.reason) + "}");
    }
    if (actorMemberId != h.ownerMemberId || actorAssignmentId != h.ownerAssignmentId)
        return rollback(errorJson("not_work_owner"));
    if (h.status == "fulfilled" || h.status == "cancelled" || h.status == "disputed")
        return rollback(errorJson("handoff_not_open", h.status));
    if (!h.currentMemberId.empty())
        return rollback(errorJson("handoff_already_accepted", h.currentMemberId));
    int workCurrent = 0, workAdopted = 0;
    std::string workVersionState;
    {
        Stmt work;
        if (!prepare(db_, "SELECT current_version,adopted_version FROM work WHERE id=?", work))
            return rollback(errorJson("db_error", "cannot read work"));
        bindText(work.get(), 1, h.workId);
        if (sqlite3_step(work.get()) != SQLITE_ROW)
            return rollback(errorJson("work_not_found", h.workId));
        workCurrent = static_cast<int>(colInt64(work.get(), 0));
        workAdopted = static_cast<int>(colInt64(work.get(), 1));
    }
    {
        Stmt ver;
        if (prepare(db_, "SELECT state FROM work_version WHERE work_id=? AND version=?", ver)) {
            bindText(ver.get(), 1, h.workId);
            bindInt64(ver.get(), 2, h.workVersion);
            if (sqlite3_step(ver.get()) == SQLITE_ROW)
                workVersionState = colText(ver.get(), 0);
        }
    }
    if (workCurrent != h.workVersion || workVersionState == "superseded")
        return rollback(errorJson("stale_work_version"));
    if (workAdopted >= h.workVersion || workVersionState == "adopted")
        return rollback(errorJson("work_already_adopted"));
    if (expiresMs <= nowMs)
        return rollback(errorJson("invalid_expiry"));
    bool expiredAny = false;
    bool expireFailed = false;
    const auto expired = expirePendingInternal(db_, *this, handoffId, nowMs,
                                               expiredAny, expireFailed);
    if (expireFailed)
        return rollback(errorJson("db_error", "cannot expire pending invitations"));
    if (expiredAny)
        loadHandoff(db_, handoffId, h);
    int stillPending = 0;
    {
        Stmt stmt;
        if (prepare(db_, "SELECT COUNT(*) FROM handoff_invitation WHERE handoff_id=? AND status='pending'", stmt)) {
            bindText(stmt.get(), 1, handoffId);
            if (sqlite3_step(stmt.get()) == SQLITE_ROW)
                stillPending = static_cast<int>(colInt64(stmt.get(), 0));
        }
    }
    if (stillPending > 0) {
        return rollback("{\"ok\":false,\"reason\":\"invitation_already_pending\","
            "\"handoff_id\":" + q(handoffId) + "}");
    }
    bool evalFailed = false;
    const auto evals = evaluateAll(db_, *this, h, nowMs, true, &evalFailed);
    if (evalFailed)
        return rollback(errorJson("db_error", "cannot persist candidate evaluation"));
    const EvalRow* target = nullptr;
    for (const auto& row : evals) {
        if (row.memberId == memberId) {
            target = &row;
            break;
        }
    }
    if (!target) {
        return rollback("{\"ok\":false,\"reason\":\"candidate_not_in_scope\","
            "\"handoff_id\":" + q(handoffId) + ",\"member_id\":" + q(memberId) + "}");
    }
    if (!target->eligible) {
        return rollback("{\"ok\":false,\"reason\":\"candidate_ineligible\","
            "\"handoff_id\":" + q(handoffId) + ",\"member_id\":" + q(memberId)
            + ",\"detail_reason\":" + q(target->reason) + "}");
    }
    const std::string prior = latestTerminalInvitation(db_, handoffId,
                                                       h.handoffVersion, memberId);
    if (!prior.empty()) {
        return rollback("{\"ok\":false,\"reason\":\"candidate_already_invited\","
            "\"handoff_id\":" + q(handoffId) + ",\"member_id\":" + q(memberId)
            + ",\"invitation_status\":" + q(prior) + "}");
    }
    const std::string invitationId = "inv-" + sha256Hex(
        handoffId + "|" + std::to_string(h.handoffVersion) + "|" + memberId
        + "|" + requestId).substr(0, 24);
    const std::string nextAction = "candidate " + memberId + "/" + target->assignmentId
        + " accepts before " + std::to_string(expiresMs);
    const std::string wake = "candidate response or expiry at " + std::to_string(expiresMs);
    {
        Stmt ins;
        if (!prepare(db_, "INSERT INTO handoff_invitation(invitation_id,handoff_id,handoff_version,member_id,assignment_id,status,invited_by_member_id,invited_by_assignment_id,created_ms,expires_ms,updated_ms) VALUES(?,?,?,?,?,'pending',?,?,?,?,?)", ins))
            return rollback(errorJson("db_error", "cannot insert invitation"));
        bindText(ins.get(), 1, invitationId);
        bindText(ins.get(), 2, handoffId);
        bindInt64(ins.get(), 3, h.handoffVersion);
        bindText(ins.get(), 4, memberId);
        bindText(ins.get(), 5, target->assignmentId);
        bindText(ins.get(), 6, actorMemberId);
        bindText(ins.get(), 7, actorAssignmentId);
        bindInt64(ins.get(), 8, nowMs);
        bindInt64(ins.get(), 9, expiresMs);
        bindInt64(ins.get(), 10, nowMs);
        if (sqlite3_step(ins.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    {
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff SET status='inviting',reason='awaiting_candidate_response',next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", upd))
            return rollback(errorJson("db_error", "cannot update handoff invitation state"));
        bindText(upd.get(), 1, nextAction);
        bindText(upd.get(), 2, wake);
        bindInt64(upd.get(), 3, nowMs);
        bindText(upd.get(), 4, handoffId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    if (!insertEvent(db_, handoffId, h.handoffVersion, "invitation_sent",
                     actorMemberId, actorAssignmentId, memberId,
                     target->assignmentId, nowMs,
                     "{\"invitation_id\":" + q(invitationId)
                         + ",\"expires_ms\":" + std::to_string(expiresMs)
                         + ",\"assignment_id\":" + q(target->assignmentId)
                         + ",\"approved_by_member_id\":" + q(actorMemberId) + "}"))
        return rollback(errorJson("db_error", "cannot record invitation event"));
    HandoffRow updated = h;
    updated.status = "inviting";
    updated.reason = "awaiting_candidate_response";
    updated.nextAction = nextAction;
    updated.wakeCondition = wake;
    if (!updateBlocker(db_, updated, "handoff_awaiting_candidate", nextAction, nowMs))
        return rollback(errorJson("db_error", "cannot record invitation blocker"));
    std::string result = "{\"ok\":true,\"handoff_id\":" + q(handoffId)
        + ",\"work_id\":" + q(h.workId)
        + ",\"work_version\":" + std::to_string(h.workVersion)
        + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
        + ",\"invitation_id\":" + q(invitationId)
        + ",\"member_id\":" + q(memberId)
        + ",\"assignment_id\":" + q(target->assignmentId)
        + ",\"status\":\"pending\",\"expires_ms\":" + std::to_string(expiresMs)
        + ",\"created_ms\":" + std::to_string(nowMs)
        + ",\"expired_previous\":["
        + [&expired]() {
            std::string out;
            for (std::size_t i = 0; i < expired.size(); ++i) {
                if (i) out += ',';
                out += q(expired[i]);
            }
            return out;
        }()
        + "],\"next_action\":" + q(nextAction)
        + ",\"wake_condition\":" + q(wake) + "}";
    if (!storeRequest(db_, requestId, "invite", hash, result, nowMs))
        return rollback(errorJson("db_error", "cannot record invitation result"));
    if (!execSql(db_, "COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        execSql(db_, "ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return result;
}

std::string AppStore::notifyHandoff(const std::string& handoffId, int64_t nowMs)
{
    (void)nowMs;
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h))
        return errorJson("handoff_not_found", handoffId);
    std::string invitation = "null";
    {
        Stmt stmt;
        if (prepare(db_, "SELECT invitation_id,handoff_version,member_id,assignment_id,status,expires_ms,created_ms FROM handoff_invitation WHERE handoff_id=? AND status='pending' ORDER BY created_ms DESC LIMIT 1", stmt)) {
            bindText(stmt.get(), 1, handoffId);
            if (sqlite3_step(stmt.get()) == SQLITE_ROW) {
                invitation = "{\"invitation_id\":" + q(colText(stmt.get(), 0))
                    + ",\"handoff_version\":" + std::to_string(colInt64(stmt.get(), 1))
                    + ",\"member_id\":" + q(colText(stmt.get(), 2))
                    + ",\"assignment_id\":" + q(colText(stmt.get(), 3))
                    + ",\"status\":" + q(colText(stmt.get(), 4))
                    + ",\"expires_ms\":" + std::to_string(colInt64(stmt.get(), 5))
                    + ",\"created_ms\":" + std::to_string(colInt64(stmt.get(), 6)) + "}";
            }
        }
    }
    return "{\"ok\":true,\"handoff_id\":" + q(h.handoffId)
        + ",\"work_id\":" + q(h.workId)
        + ",\"status\":" + q(h.status)
        + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
        + ",\"current_holder\":{\"member_id\":" + q(h.currentMemberId)
            + ",\"assignment_id\":" + q(h.currentAssignmentId)
            + ",\"node_id\":" + q(h.currentNodeId) + "}"
        + ",\"pending_invitation\":" + invitation
        + ",\"todo\":" + obligationJson(db_, h.handoffId)
        + ",\"next_action\":" + q(h.nextAction)
        + ",\"wake_condition\":" + q(h.wakeCondition)
        + ",\"read_only_notification\":true}";
}

std::string AppStore::expireHandoffInvitations(const std::string& handoffId,
                                               int64_t nowMs)
{
    if (!execSql(db_, "BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h)) {
        execSql(db_, "ROLLBACK");
        return errorJson("handoff_not_found", handoffId);
    }
    bool changed = false;
    bool expireFailed = false;
    const auto expired = expirePendingInternal(db_, *this, handoffId, nowMs,
                                               changed, expireFailed);
    if (expireFailed) {
        execSql(db_, "ROLLBACK");
        return errorJson("db_error", "cannot expire pending invitations");
    }
    HandoffRow updated;
    loadHandoff(db_, handoffId, updated);
    std::string expiredJson;
    for (std::size_t i = 0; i < expired.size(); ++i) {
        if (i) expiredJson += ',';
        expiredJson += q(expired[i]);
    }
    const std::string result = "{\"ok\":true,\"handoff_id\":" + q(handoffId)
        + ",\"expired\":" + (expired.empty() ? "false" : "true")
        + ",\"expired_invitations\":[" + expiredJson + "]"
        + ",\"status\":" + q(updated.status)
        + ",\"reason\":" + q(updated.reason)
        + ",\"handoff_version\":" + std::to_string(updated.handoffVersion)
        + ",\"current_holder\":{\"member_id\":" + q(updated.currentMemberId)
            + ",\"assignment_id\":" + q(updated.currentAssignmentId)
            + ",\"node_id\":" + q(updated.currentNodeId) + "}"
        + ",\"next_action\":" + q(updated.nextAction)
        + ",\"wake_condition\":" + q(updated.wakeCondition) + "}";
    if (!execSql(db_, "COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        execSql(db_, "ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return result;
}

namespace {

struct InvitationRow {
    std::string invitationId, handoffId, memberId, assignmentId, status;
    int handoffVersion = 0;
    int64_t createdMs = 0, expiresMs = 0;
};

bool loadInvitation(sqlite3* db, const std::string& invitationId, InvitationRow& out)
{
    Stmt stmt;
    if (!prepare(db, "SELECT invitation_id,handoff_id,handoff_version,member_id,assignment_id,status,created_ms,expires_ms FROM handoff_invitation WHERE invitation_id=?", stmt))
        return false;
    bindText(stmt.get(), 1, invitationId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return false;
    out.invitationId = colText(stmt.get(), 0);
    out.handoffId = colText(stmt.get(), 1);
    out.handoffVersion = static_cast<int>(colInt64(stmt.get(), 2));
    out.memberId = colText(stmt.get(), 3);
    out.assignmentId = colText(stmt.get(), 4);
    out.status = colText(stmt.get(), 5);
    out.createdMs = colInt64(stmt.get(), 6);
    out.expiresMs = colInt64(stmt.get(), 7);
    return true;
}

std::string invitationNextAction(const std::string& memberId,
                                 const std::string& assignmentId,
                                 int64_t expiresMs)
{
    return "candidate " + memberId + "/" + assignmentId
        + " accepts before " + std::to_string(expiresMs);
}

} // namespace

std::string AppStore::respondHandoff(const std::string& requestId,
                                     const std::string& actorMemberId,
                                     const std::string& actorAssignmentId,
                                     const std::string& invitationId,
                                     const std::string& action,
                                     const std::string& note, int64_t nowMs)
{
    if (requestId.empty() || actorMemberId.empty() || actorAssignmentId.empty()
        || invitationId.empty())
        return errorJson("invalid_arguments");
    std::string normalized = action;
    if (normalized == "reject")
        normalized = "decline";
    if (normalized != "accept" && normalized != "decline")
        return errorJson("invalid_action", action);
    const std::string hash = sha256Hex("respond|" + invitationId + "|" + normalized
        + "|" + note + "|" + actorMemberId + "|" + actorAssignmentId);
    if (!execSql(db_, "BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        execSql(db_, "ROLLBACK");
        return payload;
    };
    auto commit = [this](const std::string& payload) {
        if (!execSql(db_, "COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            execSql(db_, "ROLLBACK");
            return errorJson("commit_failed", message);
        }
        return payload;
    };
    std::string stored;
    bool conflict = false;
    if (getStoredRequest(db_, requestId, "respond", hash, stored, conflict)) {
        if (conflict)
            return rollback(errorJson("request_id_conflict"));
        return commit(stored);
    }
    InvitationRow inv;
    if (!loadInvitation(db_, invitationId, inv))
        return rollback(errorJson("invitation_not_found", invitationId));
    HandoffRow h;
    if (!loadHandoff(db_, inv.handoffId, h))
        return rollback(errorJson("handoff_not_found", inv.handoffId));
    if (actorMemberId != inv.memberId || actorAssignmentId != inv.assignmentId) {
        return rollback("{\"ok\":false,\"reason\":\"invitation_target_mismatch\","
            "\"invitation_id\":" + q(invitationId)
            + ",\"expected_member_id\":" + q(inv.memberId)
            + ",\"expected_assignment_id\":" + q(inv.assignmentId)
            + ",\"actor_member_id\":" + q(actorMemberId)
            + ",\"actor_assignment_id\":" + q(actorAssignmentId) + "}");
    }
    if (inv.status != "pending") {
        const std::string reason = inv.status == "expired"
            ? "invitation_expired" : "invitation_not_pending";
        return rollback("{\"ok\":false,\"reason\":" + q(reason)
            + ",\"invitation_id\":" + q(invitationId)
            + ",\"invitation_status\":" + q(inv.status) + "}");
    }
    if (inv.handoffVersion != h.handoffVersion) {
        return rollback("{\"ok\":false,\"reason\":\"stale_handoff_version\","
            "\"invitation_id\":" + q(invitationId)
            + ",\"invitation_handoff_version\":" + std::to_string(inv.handoffVersion)
            + ",\"current_handoff_version\":" + std::to_string(h.handoffVersion) + "}");
    }
    int workCurrent = 0, workAdopted = 0;
    std::string workState;
    std::string workOwnerMember, workOwnerAssignment;
    {
        Stmt work;
        if (!prepare(db_, "SELECT current_version,adopted_version,owner_member_id,owner_assignment_id FROM work WHERE id=?", work))
            return rollback(errorJson("db_error", "cannot read work"));
        bindText(work.get(), 1, h.workId);
        if (sqlite3_step(work.get()) != SQLITE_ROW)
            return rollback(errorJson("work_not_found", h.workId));
        workCurrent = static_cast<int>(colInt64(work.get(), 0));
        workAdopted = static_cast<int>(colInt64(work.get(), 1));
        workOwnerMember = colText(work.get(), 2);
        workOwnerAssignment = colText(work.get(), 3);
    }
    if (workOwnerMember != h.ownerMemberId || workOwnerAssignment != h.ownerAssignmentId) {
        return rollback(errorJson("handoff_owner_mismatch"));
    }
    {
        Stmt ver;
        if (prepare(db_, "SELECT state FROM work_version WHERE work_id=? AND version=?", ver)) {
            bindText(ver.get(), 1, h.workId);
            bindInt64(ver.get(), 2, h.workVersion);
            if (sqlite3_step(ver.get()) == SQLITE_ROW)
                workState = colText(ver.get(), 0);
        }
    }
    if (workCurrent != h.workVersion || workState == "superseded") {
        return rollback("{\"ok\":false,\"reason\":\"stale_work_version\","
            "\"work_id\":" + q(h.workId) + ",\"work_version\":" + std::to_string(workCurrent) + "}");
    }
    if (workAdopted >= h.workVersion || workState == "adopted")
        return rollback(errorJson("work_already_adopted"));
    if (!h.currentMemberId.empty() || h.status == "fulfilled"
        || h.status == "disputed" || h.status == "cancelled") {
        return rollback("{\"ok\":false,\"reason\":\"handoff_not_open\","
            "\"handoff_status\":" + q(h.status)
            + ",\"current_member_id\":" + q(h.currentMemberId) + "}");
    }
    if (nowMs < inv.createdMs) {
        return rollback("{\"ok\":false,\"reason\":\"invalid_response_time\","
            "\"invitation_id\":" + q(invitationId)
            + ",\"created_ms\":" + std::to_string(inv.createdMs)
            + ",\"now_ms\":" + std::to_string(nowMs) + "}");
    }
    if (nowMs >= inv.expiresMs) {
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff_invitation SET status='expired',responded_ms=?,response_note='deadline reached',updated_ms=? WHERE invitation_id=? AND status='pending'", upd))
            return rollback(errorJson("db_error", "cannot expire invitation"));
        bindInt64(upd.get(), 1, nowMs);
        bindInt64(upd.get(), 2, nowMs);
        bindText(upd.get(), 3, invitationId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("invitation_expire_conflict"));
        if (!insertEvent(db_, h.handoffId, h.handoffVersion, "invitation_expired", "",
                         "", inv.memberId, inv.assignmentId, nowMs,
                         "{\"invitation_id\":" + q(invitationId)
                             + ",\"expires_ms\":" + std::to_string(inv.expiresMs) + "}"))
            return rollback(errorJson("db_error", "cannot record invitation expiry event"));
        std::string statusOut, reasonOut, nextAction, wake;
        postTerminalInvitationStatus(db_, *this, h, nowMs, "invitation_expired",
                                     statusOut, reasonOut, nextAction, wake);
        Stmt handoff;
        if (!prepare(db_, "UPDATE handoff SET status=?,reason=?,next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", handoff))
            return rollback(errorJson("db_error", "cannot update handoff expiry state"));
        bindText(handoff.get(), 1, statusOut);
        bindText(handoff.get(), 2, reasonOut);
        bindText(handoff.get(), 3, nextAction);
        bindText(handoff.get(), 4, wake);
        bindInt64(handoff.get(), 5, nowMs);
        bindText(handoff.get(), 6, h.handoffId);
        if (sqlite3_step(handoff.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        h.status = statusOut;
        h.reason = reasonOut;
        h.nextAction = nextAction;
        h.wakeCondition = wake;
        if (!updateBlocker(db_, h, reasonOut, nextAction, nowMs))
            return rollback(errorJson("db_error", "cannot record expiry blocker"));
        const std::string result = "{\"ok\":false,\"reason\":\"invitation_expired\","
            "\"invitation_id\":" + q(invitationId)
            + ",\"expires_ms\":" + std::to_string(inv.expiresMs)
            + ",\"now_ms\":" + std::to_string(nowMs)
            + ",\"handoff_id\":" + q(h.handoffId)
            + ",\"next_action\":" + q(nextAction) + "}";
        if (!storeRequest(db_, requestId, "respond", hash, result, nowMs))
            return rollback(errorJson("db_error", "cannot record response result"));
        return commit(result);
    }
    const AuthorizationResult ownerAuth = authorize(h.ownerMemberId, h.ownerAssignmentId, "own", nowMs);
    if (!ownerAuth.ok) {
        const std::string reason = "owner_authorization_invalid";
        const std::string nextAction = "work owner must hold a valid assignment authorized to delegate before any handoff acceptance";
        const std::string wake = "owner assignment becomes valid or new work owner is assigned";
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff_invitation SET status='cancelled',responded_ms=?,response_note=?,updated_ms=? WHERE invitation_id=? AND status='pending'", upd))
            return rollback(errorJson("db_error", "cannot cancel invitation"));
        bindInt64(upd.get(), 1, nowMs);
        bindText(upd.get(), 2, "owner_authorization_invalid:" + ownerAuth.reason);
        bindInt64(upd.get(), 3, nowMs);
        bindText(upd.get(), 4, invitationId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("invitation_update_conflict"));
        Stmt handoff;
        if (!prepare(db_, "UPDATE handoff SET status='blocked',reason=?,next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", handoff))
            return rollback(errorJson("db_error", "cannot update handoff owner state"));
        bindText(handoff.get(), 1, reason);
        bindText(handoff.get(), 2, nextAction);
        bindText(handoff.get(), 3, wake);
        bindInt64(handoff.get(), 4, nowMs);
        bindText(handoff.get(), 5, h.handoffId);
        if (sqlite3_step(handoff.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        h.status = "blocked";
        h.reason = reason;
        h.nextAction = nextAction;
        h.wakeCondition = wake;
        if (!insertEvent(db_, h.handoffId, h.handoffVersion, "owner_authorization_invalid",
                         h.ownerMemberId, h.ownerAssignmentId, inv.memberId,
                         inv.assignmentId, nowMs,
                         "{\"invitation_id\":" + q(invitationId)
                             + ",\"detail_reason\":" + q(ownerAuth.reason) + "}"))
            return rollback(errorJson("db_error", "cannot record owner authorization failure"));
        if (!updateBlocker(db_, h, reason, nextAction, nowMs))
            return rollback(errorJson("db_error", "cannot record owner authorization blocker"));
        const std::string result = "{\"ok\":false,\"reason\":\"owner_authorization_invalid\","
            "\"detail_reason\":" + q(ownerAuth.reason)
            + ",\"handoff_id\":" + q(h.handoffId)
            + ",\"invitation_id\":" + q(invitationId)
            + ",\"current_member_id\":\"\""
            + ",\"next_action\":" + q(nextAction)
            + ",\"wake_condition\":" + q(wake) + "}";
        if (!storeRequest(db_, requestId, "respond", hash, result, nowMs))
            return rollback(errorJson("db_error", "cannot record response result"));
        return commit(result);
    }
    const AuthorizationResult auth = authorize(actorMemberId, actorAssignmentId, "review", nowMs);
    if (!auth.ok) {
        const std::string nextAction = "owner invites next eligible candidate in approved scope or stops";
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff_invitation SET status='cancelled',responded_ms=?,response_note=?,updated_ms=? WHERE invitation_id=? AND status='pending'", upd))
            return rollback(errorJson("db_error", "cannot cancel invitation"));
        bindInt64(upd.get(), 1, nowMs);
        bindText(upd.get(), 2, "candidate_invalid:" + auth.reason);
        bindInt64(upd.get(), 3, nowMs);
        bindText(upd.get(), 4, invitationId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("invitation_update_conflict"));
        if (!insertEvent(db_, h.handoffId, h.handoffVersion, "invitation_cancelled",
                         actorMemberId, actorAssignmentId, inv.memberId, inv.assignmentId,
                         nowMs, "{\"invitation_id\":" + q(invitationId)
                             + ",\"reason\":" + q(auth.reason) + "}"))
            return rollback(errorJson("db_error", "cannot record invitation cancellation"));
        Stmt handoff;
        if (!prepare(db_, "UPDATE handoff SET status='blocked',reason='candidate_invalid',next_action=?,wake_condition='candidate qualification or owner action',updated_ms=? WHERE handoff_id=?", handoff))
            return rollback(errorJson("db_error", "cannot update handoff candidate state"));
        bindText(handoff.get(), 1, nextAction);
        bindInt64(handoff.get(), 2, nowMs);
        bindText(handoff.get(), 3, h.handoffId);
        if (sqlite3_step(handoff.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        h.status = "blocked";
        h.reason = "candidate_invalid";
        h.nextAction = nextAction;
        if (!updateBlocker(db_, h, "candidate_invalid", nextAction, nowMs))
            return rollback(errorJson("db_error", "cannot record candidate-invalid blocker"));
        const std::string result = "{\"ok\":false,\"reason\":\"candidate_assignment_invalid\","
            "\"detail_reason\":" + q(auth.reason)
            + ",\"invitation_id\":" + q(invitationId)
            + ",\"member_id\":" + q(actorMemberId)
            + ",\"assignment_id\":" + q(actorAssignmentId)
            + ",\"handoff_id\":" + q(h.handoffId) + "}";
        if (!storeRequest(db_, requestId, "respond", hash, result, nowMs))
            return rollback(errorJson("db_error", "cannot record response result"));
        return commit(result);
    }
    const CandidateRow candidate{actorMemberId, 0, h.ownerMemberId, h.ownerAssignmentId};
    const EvalRow eval = evaluateCandidate(db_, *this, h, candidate, nowMs);
    if (!eval.eligible) {
        const std::string nextAction = "owner invites next eligible candidate in approved scope or stops";
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff_invitation SET status='cancelled',responded_ms=?,response_note=?,updated_ms=? WHERE invitation_id=? AND status='pending'", upd))
            return rollback(errorJson("db_error", "cannot cancel invitation"));
        bindInt64(upd.get(), 1, nowMs);
        bindText(upd.get(), 2, "candidate_invalid:" + eval.reason);
        bindInt64(upd.get(), 3, nowMs);
        bindText(upd.get(), 4, invitationId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("invitation_update_conflict"));
        if (!insertEvent(db_, h.handoffId, h.handoffVersion, "invitation_cancelled",
                         actorMemberId, actorAssignmentId, inv.memberId, inv.assignmentId,
                         nowMs, "{\"invitation_id\":" + q(invitationId)
                             + ",\"reason\":" + q(eval.reason) + "}"))
            return rollback(errorJson("db_error", "cannot record invitation cancellation"));
        Stmt handoff;
        if (!prepare(db_, "UPDATE handoff SET status='blocked',reason='candidate_invalid',next_action=?,wake_condition='candidate qualification or owner action',updated_ms=? WHERE handoff_id=?", handoff))
            return rollback(errorJson("db_error", "cannot update handoff candidate state"));
        bindText(handoff.get(), 1, nextAction);
        bindInt64(handoff.get(), 2, nowMs);
        bindText(handoff.get(), 3, h.handoffId);
        if (sqlite3_step(handoff.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        h.status = "blocked";
        h.reason = "candidate_invalid";
        h.nextAction = nextAction;
        if (!updateBlocker(db_, h, "candidate_invalid", nextAction, nowMs))
            return rollback(errorJson("db_error", "cannot record candidate-invalid blocker"));
        const std::string result = "{\"ok\":false,\"reason\":\"candidate_invalid\","
            "\"detail_reason\":" + q(eval.reason)
            + ",\"invitation_id\":" + q(invitationId)
            + ",\"member_id\":" + q(actorMemberId) + "}";
        if (!storeRequest(db_, requestId, "respond", hash, result, nowMs))
            return rollback(errorJson("db_error", "cannot record response result"));
        return commit(result);
    }
    if (normalized == "decline") {
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff_invitation SET status='declined',request_id=?,response_note=?,responded_ms=?,updated_ms=? WHERE invitation_id=? AND status='pending'", upd))
            return rollback(errorJson("db_error", "cannot decline invitation"));
        bindText(upd.get(), 1, requestId);
        bindText(upd.get(), 2, note);
        bindInt64(upd.get(), 3, nowMs);
        bindInt64(upd.get(), 4, nowMs);
        bindText(upd.get(), 5, invitationId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("invitation_update_conflict"));
        if (!insertEvent(db_, h.handoffId, h.handoffVersion, "invitation_declined",
                         actorMemberId, actorAssignmentId, inv.memberId, inv.assignmentId,
                         nowMs, "{\"invitation_id\":" + q(invitationId)
                             + ",\"note\":" + q(note) + "}"))
            return rollback(errorJson("db_error", "cannot record invitation decline event"));
        std::string statusOut, reasonOut, nextAction, wake;
        postTerminalInvitationStatus(db_, *this, h, nowMs, "candidate_declined",
                                     statusOut, reasonOut, nextAction, wake);
        Stmt handoff;
        if (!prepare(db_, "UPDATE handoff SET status=?,reason=?,next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", handoff))
            return rollback(errorJson("db_error", "cannot update handoff decline state"));
        bindText(handoff.get(), 1, statusOut);
        bindText(handoff.get(), 2, reasonOut);
        bindText(handoff.get(), 3, nextAction);
        bindText(handoff.get(), 4, wake);
        bindInt64(handoff.get(), 5, nowMs);
        bindText(handoff.get(), 6, h.handoffId);
        if (sqlite3_step(handoff.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        h.status = statusOut;
        h.reason = reasonOut;
        h.nextAction = nextAction;
        h.wakeCondition = wake;
        if (!updateBlocker(db_, h, reasonOut, nextAction, nowMs))
            return rollback(errorJson("db_error", "cannot record decline blocker"));
        const std::string result = "{\"ok\":true,\"accepted\":false,"
            "\"status\":\"declined\",\"handoff_id\":" + q(h.handoffId)
            + ",\"invitation_id\":" + q(invitationId)
            + ",\"handoff_version\":" + std::to_string(h.handoffVersion)
            + ",\"member_id\":" + q(actorMemberId)
            + ",\"assignment_id\":" + q(actorAssignmentId)
            + ",\"next_action\":" + q(nextAction)
            + ",\"wake_condition\":" + q(wake) + "}";
        if (!storeRequest(db_, requestId, "respond", hash, result, nowMs))
            return rollback(errorJson("db_error", "cannot record decline result"));
        return commit(result);
    }
    // Accept: atomically register the new holder, increment the handoff
    // version, add the physical replacement node, and persist the obligation.
    const int newVersion = h.handoffVersion + 1;
    std::string nodeId = h.originalNodeId + "-sub" + std::to_string(newVersion);
    {
        Stmt existingNode;
        if (prepare(db_, "SELECT 1 FROM work_node WHERE work_id=? AND node_id=?", existingNode)) {
            bindText(existingNode.get(), 1, h.workId);
            bindText(existingNode.get(), 2, nodeId);
            if (sqlite3_step(existingNode.get()) == SQLITE_ROW) {
                nodeId = h.originalNodeId + "-sub" + std::to_string(newVersion)
                    + "-" + sha256Hex(h.handoffId).substr(0, 6);
            }
        }
    }
    std::string originalRole = "reviewer";
    {
        Stmt role;
        if (prepare(db_, "SELECT role FROM work_node WHERE work_id=? AND node_id=?", role)) {
            bindText(role.get(), 1, h.workId);
            bindText(role.get(), 2, h.originalNodeId);
            if (sqlite3_step(role.get()) == SQLITE_ROW)
                originalRole = colText(role.get(), 0);
        }
    }
    {
        Stmt ins;
        if (!prepare(db_, "INSERT INTO work_node(work_id,node_id,role,member_id,assignment_id,config_id,required_for_adoption) VALUES(?,?,?,?,?,?,1)", ins))
            return rollback(errorJson("db_error", "cannot insert replacement node"));
        bindText(ins.get(), 1, h.workId);
        bindText(ins.get(), 2, nodeId);
        bindText(ins.get(), 3, originalRole);
        bindText(ins.get(), 4, actorMemberId);
        bindText(ins.get(), 5, actorAssignmentId);
        bindText(ins.get(), 6, h.configId);
        if (sqlite3_step(ins.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    {
        Stmt oldNode;
        if (!prepare(db_, "UPDATE work_node SET required_for_adoption=0 WHERE work_id=? AND node_id=?", oldNode))
            return rollback(errorJson("db_error", "cannot update original node"));
        bindText(oldNode.get(), 1, h.workId);
        bindText(oldNode.get(), 2, h.originalNodeId);
        if (sqlite3_step(oldNode.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("original_node_update_conflict"));
        if (!h.currentNodeId.empty()) {
            Stmt prev;
            if (!prepare(db_, "UPDATE work_node SET required_for_adoption=0 WHERE work_id=? AND node_id=?", prev))
                return rollback(errorJson("db_error", "cannot update previous holder node"));
            bindText(prev.get(), 1, h.workId);
            bindText(prev.get(), 2, h.currentNodeId);
            if (sqlite3_step(prev.get()) != SQLITE_DONE)
                return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        }
    }
    const std::string obligationId = "obl-" + sha256Hex(
        h.handoffId + "|" + std::to_string(newVersion)).substr(0, 24);
    {
        Stmt ins;
        if (!prepare(db_, "INSERT INTO handoff_obligation(obligation_id,handoff_id,handoff_version,work_id,work_version,slot_id,node_id,member_id,assignment_id,config_id,status,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?,?,?,'pending_dispatch',?,?)", ins))
            return rollback(errorJson("db_error", "cannot insert obligation"));
        bindText(ins.get(), 1, obligationId);
        bindText(ins.get(), 2, h.handoffId);
        bindInt64(ins.get(), 3, newVersion);
        bindText(ins.get(), 4, h.workId);
        bindInt64(ins.get(), 5, h.workVersion);
        bindText(ins.get(), 6, h.reviewSlotId);
        bindText(ins.get(), 7, nodeId);
        bindText(ins.get(), 8, actorMemberId);
        bindText(ins.get(), 9, actorAssignmentId);
        bindText(ins.get(), 10, h.configId);
        bindInt64(ins.get(), 11, nowMs);
        bindInt64(ins.get(), 12, nowMs);
        if (sqlite3_step(ins.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    {
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff_invitation SET status='accepted',request_id=?,response_note=?,responded_ms=?,updated_ms=? WHERE invitation_id=? AND status='pending'", upd))
            return rollback(errorJson("db_error", "cannot update invitation"));
        bindText(upd.get(), 1, requestId);
        bindText(upd.get(), 2, note);
        bindInt64(upd.get(), 3, nowMs);
        bindInt64(upd.get(), 4, nowMs);
        bindText(upd.get(), 5, invitationId);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("invitation_update_conflict"));
    }
    const std::string nextAction = "execute replacement review node " + nodeId
        + " from approved materials by " + actorMemberId + "/" + actorAssignmentId;
    const std::string wake = "replacement result recorded, holder invalid, or decision refused";
    {
        Stmt upd;
        if (!prepare(db_, "UPDATE handoff SET status='waiting_execution',current_member_id=?,current_assignment_id=?,current_node_id=?,handoff_version=?,todo_id=?,reason='handoff_accepted',next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=? AND handoff_version=?", upd))
            return rollback(errorJson("db_error", "cannot update handoff"));
        bindText(upd.get(), 1, actorMemberId);
        bindText(upd.get(), 2, actorAssignmentId);
        bindText(upd.get(), 3, nodeId);
        bindInt64(upd.get(), 4, newVersion);
        bindText(upd.get(), 5, obligationId);
        bindText(upd.get(), 6, nextAction);
        bindText(upd.get(), 7, wake);
        bindInt64(upd.get(), 8, nowMs);
        bindText(upd.get(), 9, h.handoffId);
        bindInt64(upd.get(), 10, h.handoffVersion);
        if (sqlite3_step(upd.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
            return rollback(errorJson("handoff_version_conflict"));
    }
    if (!insertEvent(db_, h.handoffId, newVersion, "handoff_accepted",
                     actorMemberId, actorAssignmentId, actorMemberId, actorAssignmentId,
                     nowMs, "{\"invitation_id\":" + q(invitationId)
                         + ",\"request_id\":" + q(requestId)
                         + ",\"previous_version\":" + std::to_string(h.handoffVersion)
                         + ",\"new_version\":" + std::to_string(newVersion)
                         + ",\"previous_holder\":{\"member_id\":" + q(h.currentMemberId)
                             + ",\"assignment_id\":" + q(h.currentAssignmentId)
                             + ",\"node_id\":" + q(h.currentNodeId) + "}"
                         + ",\"new_holder\":{\"member_id\":" + q(actorMemberId)
                             + ",\"assignment_id\":" + q(actorAssignmentId)
                             + ",\"node_id\":" + q(nodeId) + "}"
                         + ",\"obligation_id\":" + q(obligationId)
                         + ",\"owner_member_id\":" + q(h.ownerMemberId) + "}"))
        return rollback(errorJson("db_error", "cannot record handoff acceptance event"));
    HandoffRow updated = h;
    updated.status = "waiting_execution";
    updated.currentMemberId = actorMemberId;
    updated.currentAssignmentId = actorAssignmentId;
    updated.currentNodeId = nodeId;
    updated.handoffVersion = newVersion;
    updated.todoId = obligationId;
    updated.reason = "handoff_accepted";
    updated.nextAction = nextAction;
    updated.wakeCondition = wake;
    if (!updateBlocker(db_, updated, "handoff_waiting_execution", nextAction, nowMs))
        return rollback(errorJson("db_error", "cannot record accepted blocker"));
    const std::string result = "{\"ok\":true,\"accepted\":true,\"status\":\"accepted\","
        "\"handoff_id\":" + q(h.handoffId)
        + ",\"work_id\":" + q(h.workId)
        + ",\"work_version\":" + std::to_string(h.workVersion)
        + ",\"invitation_id\":" + q(invitationId)
        + ",\"request_id\":" + q(requestId)
        + ",\"handoff_version\":" + std::to_string(newVersion)
        + ",\"previous_holder\":{\"member_id\":" + q(h.currentMemberId)
            + ",\"assignment_id\":" + q(h.currentAssignmentId) + "}"
        + ",\"current_holder\":{\"member_id\":" + q(actorMemberId)
            + ",\"assignment_id\":" + q(actorAssignmentId)
            + ",\"node_id\":" + q(nodeId) + "}"
        + ",\"current_member_id\":" + q(actorMemberId)
        + ",\"current_assignment_id\":" + q(actorAssignmentId)
        + ",\"node_id\":" + q(nodeId)
        + ",\"obligation_id\":" + q(obligationId)
        + ",\"todo\":" + obligationJson(db_, h.handoffId, newVersion)
        + ",\"owner_member_id\":" + q(h.ownerMemberId)
        + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
        + ",\"next_action\":" + q(nextAction)
        + ",\"wake_condition\":" + q(wake) + "}";
    if (!storeRequest(db_, requestId, "respond", hash, result, nowMs))
        return rollback(errorJson("db_error", "cannot record handoff acceptance result"));
    return commit(result);
}

namespace {

struct ObligationRow {
    std::string obligationId, handoffId, workId, slotId, nodeId;
    std::string memberId, assignmentId, configId, status, intentId, flowId;
    int handoffVersion = 0;
    int workVersion = 0;
    int64_t createdMs = 0, updatedMs = 0;
};

bool loadObligation(sqlite3* db, const std::string& handoffId, int version,
                    ObligationRow& out)
{
    Stmt stmt;
    if (!prepare(db, "SELECT obligation_id,handoff_id,work_id,work_version,slot_id,node_id,member_id,assignment_id,config_id,status,intent_id,flow_id,handoff_version,created_ms,updated_ms FROM handoff_obligation WHERE handoff_id=? AND handoff_version=?", stmt))
        return false;
    bindText(stmt.get(), 1, handoffId);
    bindInt64(stmt.get(), 2, version);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return false;
    out.obligationId = colText(stmt.get(), 0);
    out.handoffId = colText(stmt.get(), 1);
    out.workId = colText(stmt.get(), 2);
    out.workVersion = static_cast<int>(colInt64(stmt.get(), 3));
    out.slotId = colText(stmt.get(), 4);
    out.nodeId = colText(stmt.get(), 5);
    out.memberId = colText(stmt.get(), 6);
    out.assignmentId = colText(stmt.get(), 7);
    out.configId = colText(stmt.get(), 8);
    out.status = colText(stmt.get(), 9);
    out.intentId = colText(stmt.get(), 10);
    out.flowId = colText(stmt.get(), 11);
    out.handoffVersion = static_cast<int>(colInt64(stmt.get(), 12));
    out.createdMs = colInt64(stmt.get(), 13);
    out.updatedMs = colInt64(stmt.get(), 14);
    return true;
}

std::string jsonStringField(const std::string& json, const char* key)
{
    rapidjson::Document doc;
    doc.Parse(json.c_str(), json.size());
    if (doc.HasParseError() || !doc.IsObject())
        return {};
    auto it = doc.FindMember(key);
    if (it == doc.MemberEnd() || !it->value.IsString())
        return {};
    return std::string(it->value.GetString(), it->value.GetStringLength());
}

bool jsonBoolField(const std::string& json, const char* key)
{
    rapidjson::Document doc;
    doc.Parse(json.c_str(), json.size());
    if (doc.HasParseError() || !doc.IsObject())
        return false;
    auto it = doc.FindMember(key);
    return it != doc.MemberEnd() && it->value.IsBool() && it->value.GetBool();
}

bool parseDoc(const std::string& text, rapidjson::Document& doc)
{
    doc.Parse(text.c_str(), text.size());
    return !doc.HasParseError() && doc.IsObject();
}

bool documentOk(const rapidjson::Document& doc)
{
    auto it = doc.FindMember("ok");
    return it != doc.MemberEnd() && it->value.IsBool() && it->value.GetBool();
}

std::string docStr(const rapidjson::Document& doc, const char* key)
{
    auto it = doc.FindMember(key);
    if (it == doc.MemberEnd() || !it->value.IsString())
        return {};
    return std::string(it->value.GetString(), it->value.GetStringLength());
}

bool docBool(const rapidjson::Document& doc, const char* key)
{
    auto it = doc.FindMember(key);
    return it != doc.MemberEnd() && it->value.IsBool() && it->value.GetBool();
}

void markHolderInvalid(sqlite3* db, const HandoffRow& h, const std::string& detail,
                       int64_t nowMs)
{
    if (!execSql(db, "BEGIN IMMEDIATE"))
        return;
    const std::string nextAction = "holder assignment is no longer valid; owner opens a new handoff or repairs the approved scope";
    Stmt upd;
    if (prepare(db, "UPDATE handoff SET status='blocked',reason='handoff_holder_invalid',next_action=?,wake_condition='owner opens new handoff or candidate qualification change',updated_ms=? WHERE handoff_id=?", upd)) {
        bindText(upd.get(), 1, nextAction);
        bindInt64(upd.get(), 2, nowMs);
        bindText(upd.get(), 3, h.handoffId);
        sqlite3_step(upd.get());
    }
    insertEvent(db, h.handoffId, h.handoffVersion, "holder_invalid",
                "", "", h.currentMemberId, h.currentAssignmentId, nowMs,
                "{\"detail_reason\":" + q(detail) + "}");
    HandoffRow updated = h;
    updated.status = "blocked";
    updated.reason = "handoff_holder_invalid";
    updated.nextAction = nextAction;
    updateBlocker(db, updated, "handoff_holder_invalid", nextAction, nowMs);
    if (!execSql(db, "COMMIT"))
        execSql(db, "ROLLBACK");
}

} // namespace

std::string AppStore::recoverHandoff(const std::string& handoffId,
                                     const std::string& host,
                                     std::uint16_t port, int64_t nowMs)
{
    HandoffRow h;
    if (!loadHandoff(db_, handoffId, h))
        return errorJson("handoff_not_found", handoffId);
    if (h.currentMemberId.empty() || h.currentNodeId.empty())
        return errorJson("handoff_not_accepted", handoffId);
    ObligationRow obligation;
    if (!loadObligation(db_, handoffId, h.handoffVersion, obligation))
        return errorJson("handoff_obligation_missing", handoffId);
    int workCurrent = 0, workAdopted = 0;
    {
        Stmt work;
        if (!prepare(db_, "SELECT current_version,adopted_version FROM work WHERE id=?", work))
            return errorJson("db_error", "cannot read work");
        bindText(work.get(), 1, h.workId);
        if (sqlite3_step(work.get()) != SQLITE_ROW)
            return errorJson("work_not_found", h.workId);
        workCurrent = static_cast<int>(colInt64(work.get(), 0));
        workAdopted = static_cast<int>(colInt64(work.get(), 1));
    }
    if (workCurrent != h.workVersion)
        return errorJson("stale_work_version");
    if (workAdopted >= h.workVersion) {
        return "{\"ok\":true,\"already_adopted\":true,\"handoff_id\":" + q(handoffId)
            + ",\"handoff_status\":" + q(h.status)
            + ",\"intent_id\":" + q(obligation.intentId)
            + ",\"flow_id\":" + q(obligation.flowId)
            + ",\"node_id\":" + q(obligation.nodeId)
            + ",\"dispatched\":false,\"recovered_existing\":true}";
    }
    std::string intentId = obligation.intentId;
    const bool hadIntent = !intentId.empty();
    if (!hadIntent) {
        const AuthorizationResult auth = authorize(h.currentMemberId,
                                                   h.currentAssignmentId,
                                                   "review", nowMs);
        if (!auth.ok) {
            markHolderInvalid(db_, h, auth.reason, nowMs);
            return "{\"ok\":false,\"reason\":\"handoff_holder_invalid\","
                "\"detail_reason\":" + q(auth.reason)
                + ",\"handoff_id\":" + q(handoffId) + "}";
        }
        const std::string key = "handoff:" + h.handoffId + ":"
            + std::to_string(h.handoffVersion) + ":" + obligation.nodeId;
        const std::string preparedText = prepareIntent(
            h.workId, h.workVersion, obligation.configId, {obligation.nodeId},
            key, nowMs, nullptr, h.currentMemberId, h.currentAssignmentId);
        rapidjson::Document prepared;
        if (!parseDoc(preparedText, prepared) || !documentOk(prepared))
            return preparedText;
        intentId = docStr(prepared, "intent_id");
        Stmt upd;
        if (prepare(db_, "UPDATE handoff_obligation SET intent_id=?,updated_ms=? WHERE obligation_id=? AND intent_id=''", upd)) {
            bindText(upd.get(), 1, intentId);
            bindInt64(upd.get(), 2, nowMs);
            bindText(upd.get(), 3, obligation.obligationId);
            sqlite3_step(upd.get());
        }
    }
    const std::string recoveredText = recoverIntent(intentId, host, port, nowMs);
    rapidjson::Document recovered;
    if (!parseDoc(recoveredText, recovered) || !documentOk(recovered)) {
        const std::string reason = docStr(recovered, "reason");
        if (reason == "handoff_holder_invalid" || reason == "assignment_revoked"
            || reason == "assignment_paused" || reason == "assignment_expired"
            || reason == "member_departed" || reason == "assignment_departed") {
            markHolderInvalid(db_, h, reason, nowMs);
            return recoveredText;
        }
        return recoveredText;
    }
    const std::string flowId = docStr(recovered, "flow_id");
    const bool existingFlow = docBool(recovered, "recovered_by_lookup")
        || docBool(recovered, "recovered_by_query");
    const bool newDispatch = docBool(recovered, "submitted_after_lookup")
        || (!existingFlow && recovered.HasMember("flow_id"));
    {
        Stmt upd;
        if (prepare(db_, "UPDATE handoff_obligation SET flow_id=?,intent_id=CASE WHEN intent_id='' THEN ? ELSE intent_id END,status=CASE WHEN status='pending_dispatch' THEN 'dispatched' ELSE status END,updated_ms=? WHERE obligation_id=?", upd)) {
            bindText(upd.get(), 1, flowId);
            bindText(upd.get(), 2, intentId);
            bindInt64(upd.get(), 3, nowMs);
            bindText(upd.get(), 4, obligation.obligationId);
            sqlite3_step(upd.get());
        }
    }
    const std::string waitText = waitFlow(intentId, host, port, 60);
    rapidjson::Document waited;
    if (!parseDoc(waitText, waited) || !documentOk(waited))
        return "{\"ok\":false,\"phase\":\"wait\",\"intent_id\":" + q(intentId)
            + ",\"flow_id\":" + q(flowId) + ",\"detail\":" + waitText + "}";
    const std::string syncText = syncIntent(intentId, host, port, nowMs + 100);
    rapidjson::Document synced;
    if (!parseDoc(syncText, synced) || !documentOk(synced))
        return "{\"ok\":false,\"phase\":\"sync\",\"intent_id\":" + q(intentId)
            + ",\"flow_id\":" + q(flowId) + ",\"detail\":" + syncText + "}";
    HandoffRow after;
    loadHandoff(db_, handoffId, after);
    return "{\"ok\":true,\"process\":\"handoff-recovery\","
        "\"handoff_id\":" + q(handoffId)
        + ",\"work_id\":" + q(h.workId)
        + ",\"work_version\":" + std::to_string(h.workVersion)
        + ",\"handoff_version\":" + std::to_string(after.handoffVersion)
        + ",\"handoff_status\":" + q(after.status)
        + ",\"current_holder\":{\"member_id\":" + q(after.currentMemberId)
            + ",\"assignment_id\":" + q(after.currentAssignmentId)
            + ",\"node_id\":" + q(after.currentNodeId) + "}"
        + ",\"intent_id\":" + q(intentId)
        + ",\"flow_id\":" + q(flowId)
        + ",\"dispatched\":" + (newDispatch ? "true" : "false")
        + ",\"recovered_existing\":" + (existingFlow ? "true" : "false")
        + ",\"recover\":" + recoveredText
        + ",\"wait\":" + waitText
        + ",\"sync\":" + syncText
        + ",\"obligation\":" + obligationJson(db_, handoffId, after.handoffVersion)
        + "}";
}

namespace detail {

namespace {

struct SelectedContribution {
    std::string id, nodeId, role, memberId, assignmentId, judgment;
    bool sealed = false;
};

std::vector<HandoffRow> handoffsForVersion(sqlite3* db, const std::string& workId,
                                           int version)
{
    std::vector<HandoffRow> all;
    handoffsForWork(db, workId, &all);
    std::vector<HandoffRow> out;
    for (auto& row : all) {
        if (row.workVersion == version)
            out.push_back(row);
    }
    return out;
}

std::vector<SelectedContribution> loadSelectedContributions(
    sqlite3* db, const std::string& workId, int version,
    const std::vector<std::string>& ids)
{
    std::vector<SelectedContribution> out;
    for (const auto& id : ids) {
        Stmt stmt;
        if (!prepare(db, "SELECT contribution_id,node_id,role,member_id,assignment_id,sealed,judgment_json FROM contribution WHERE contribution_id=? AND work_id=? AND work_version=?", stmt))
            continue;
        bindText(stmt.get(), 1, id);
        bindText(stmt.get(), 2, workId);
        bindInt64(stmt.get(), 3, version);
        if (sqlite3_step(stmt.get()) != SQLITE_ROW)
            continue;
        SelectedContribution c;
        c.id = colText(stmt.get(), 0);
        c.nodeId = colText(stmt.get(), 1);
        c.role = colText(stmt.get(), 2);
        c.memberId = colText(stmt.get(), 3);
        c.assignmentId = colText(stmt.get(), 4);
        c.sealed = colInt64(stmt.get(), 5) != 0;
        c.judgment = colText(stmt.get(), 6);
        out.push_back(std::move(c));
    }
    return out;
}

bool isSupersededNode(sqlite3* db, const HandoffRow& h, const std::string& nodeId)
{
    if (nodeId == h.originalNodeId)
        return true;
    if (!h.currentNodeId.empty() && nodeId == h.currentNodeId)
        return false;
    Stmt stmt;
    if (!prepare(db, "SELECT 1 FROM handoff_obligation WHERE handoff_id=? AND node_id=? AND node_id<>? LIMIT 1", stmt))
        return false;
    bindText(stmt.get(), 1, h.handoffId);
    bindText(stmt.get(), 2, nodeId);
    bindText(stmt.get(), 3, h.currentNodeId);
    return sqlite3_step(stmt.get()) == SQLITE_ROW;
}

void markDispute(sqlite3* db, const HandoffRow* h, const std::string& workId,
                 int version, const std::vector<SelectedContribution>& selected,
                 const std::string& ownerMember, const std::string& ownerAssignment,
                 int64_t nowMs, std::string& handoffIdOut,
                 std::string& ownerMemberOut, std::string& ownerAssignmentOut,
                 std::string& nextActionOut)
{
    ownerMemberOut = ownerMember;
    ownerAssignmentOut = ownerAssignment;
    nextActionOut = "owner " + ownerMember + "/" + ownerAssignment
        + " must resolve the disagreement between retained review opinions; no automatic adoption or unbounded retry";
    const std::string wake = "owner resolution or new work version";
    for (auto& c : selected) {
        Stmt seal;
        if (prepare(db, "UPDATE contribution SET sealed=1 WHERE contribution_id=?", seal)) {
            bindText(seal.get(), 1, c.id);
            sqlite3_step(seal.get());
        }
    }
    if (h) {
        handoffIdOut = h->handoffId;
        Stmt upd;
        if (prepare(db, "UPDATE handoff SET status='disputed',reason='review_opinions_disagree',next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", upd)) {
            bindText(upd.get(), 1, nextActionOut);
            bindText(upd.get(), 2, wake);
            bindInt64(upd.get(), 3, nowMs);
            bindText(upd.get(), 4, h->handoffId);
            sqlite3_step(upd.get());
        }
        insertEvent(db, h->handoffId, h->handoffVersion, "disagreement", "",
                    "", "", "", nowMs,
                    "{\"reason\":\"review_opinions_disagree\",\"contribution_ids\":["
                        + [&selected]() {
                            std::string out;
                            for (std::size_t i = 0; i < selected.size(); ++i) {
                                if (i) out += ',';
                                out += q(selected[i].id);
                            }
                            return out;
                        }() + "]}");
    }
    std::string ownerPosition;
    {
        Stmt pos;
        if (prepare(db, "SELECT position_id FROM assignment WHERE id=?", pos)) {
            bindText(pos.get(), 1, ownerAssignment);
            if (sqlite3_step(pos.get()) == SQLITE_ROW)
                ownerPosition = colText(pos.get(), 0);
        }
    }
    Stmt blocker;
    if (prepare(db, "INSERT INTO work_blocker(work_id,work_version,reason,responsible_assignment_id,responsible_member_id,position_id,next_action,created_ms) VALUES(?,?,'review_opinions_disagree',?,?,?,?,?) ON CONFLICT(work_id,work_version) DO UPDATE SET reason=excluded.reason,responsible_assignment_id=excluded.responsible_assignment_id,responsible_member_id=excluded.responsible_member_id,position_id=excluded.position_id,next_action=excluded.next_action,created_ms=excluded.created_ms", blocker)) {
        bindText(blocker.get(), 1, workId);
        bindInt64(blocker.get(), 2, version);
        bindText(blocker.get(), 3, ownerAssignment);
        bindText(blocker.get(), 4, ownerMember);
        bindText(blocker.get(), 5, ownerPosition);
        bindText(blocker.get(), 6, nextActionOut);
        bindInt64(blocker.get(), 7, nowMs);
        sqlite3_step(blocker.get());
    }
    Stmt versionStmt;
    if (prepare(db, "UPDATE work_version SET state='blocked' WHERE work_id=? AND version=? AND state NOT IN ('adopted','superseded')", versionStmt)) {
        bindText(versionStmt.get(), 1, workId);
        bindInt64(versionStmt.get(), 2, version);
        sqlite3_step(versionStmt.get());
    }
}

} // namespace

HandoffSealCheck handoffCheckSeal(AppStore& app, sqlite3* db,
                                  const std::string& workId, int version,
                                  const std::vector<std::string>& contributionIds,
                                  int64_t nowMs)
{
    HandoffSealCheck out;
    const auto handoffs = handoffsForVersion(db, workId, version);
    for (const auto& h : handoffs) {
        if (h.status == "disputed") {
            out.handled = true;
            out.commit = false;
            out.resultJson = "{\"ok\":false,\"reason\":\"handoff_disputed\","
                "\"handoff_id\":" + q(h.handoffId)
                + ",\"work_id\":" + q(workId)
                + ",\"owner_member_id\":" + q(h.ownerMemberId)
                + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
                + ",\"next_action\":" + q(h.nextAction) + "}";
            return out;
        }
    }
    const HandoffRow* accepted = nullptr;
    for (const auto& h : handoffs) {
        if (!h.currentNodeId.empty() && h.status != "cancelled")
            accepted = &h;
    }
    const auto selected = loadSelectedContributions(db, workId, version, contributionIds);
    if (accepted) {
        const AuthorizationResult holderAuth = app.authorize(
            accepted->currentMemberId, accepted->currentAssignmentId, "review", nowMs);
        if (!holderAuth.ok) {
            out.handled = true;
            out.commit = false;
            out.resultJson = "{\"ok\":false,\"reason\":\"handoff_holder_invalid\","
                "\"detail_reason\":" + q(holderAuth.reason)
                + ",\"handoff_id\":" + q(accepted->handoffId)
                + ",\"current_holder\":{\"member_id\":" + q(accepted->currentMemberId)
                    + ",\"assignment_id\":" + q(accepted->currentAssignmentId)
                    + ",\"node_id\":" + q(accepted->currentNodeId) + "}}";
            return out;
        }
        for (const auto& c : selected) {
            if (isSupersededNode(db, *accepted, c.nodeId)) {
                out.handled = true;
                out.commit = false;
                out.resultJson = "{\"ok\":false,\"reason\":\"superseded_handoff_contribution\","
                    "\"handoff_id\":" + q(accepted->handoffId)
                    + ",\"contribution_id\":" + q(c.id)
                    + ",\"node_id\":" + q(c.nodeId)
                    + ",\"current_node_id\":" + q(accepted->currentNodeId) + "}";
                return out;
            }
        }
        bool hasCurrent = false;
        for (const auto& c : selected) {
            if (c.nodeId == accepted->currentNodeId
                && c.memberId == accepted->currentMemberId
                && c.assignmentId == accepted->currentAssignmentId)
                hasCurrent = true;
        }
        if (!hasCurrent) {
            out.handled = true;
            out.commit = false;
            out.resultJson = "{\"ok\":false,\"reason\":\"handoff_holder_missing\","
                "\"handoff_id\":" + q(accepted->handoffId)
                + ",\"current_node_id\":" + q(accepted->currentNodeId)
                + ",\"current_member_id\":" + q(accepted->currentMemberId)
                + ",\"current_assignment_id\":" + q(accepted->currentAssignmentId) + "}";
            return out;
        }
    }
    std::map<std::string, std::vector<const SelectedContribution*>> opinions;
    for (const auto& c : selected) {
        if (c.role == "reviewer" || c.role == "reviewer_proposer")
            opinions[canonicalJson(c.judgment)].push_back(&c);
    }
    if (opinions.size() > 1) {
        std::string handoffIdOut, ownerMemberOut, ownerAssignmentOut, nextActionOut;
        std::string ownerMember, ownerAssignment;
        if (accepted) {
            ownerMember = accepted->ownerMemberId;
            ownerAssignment = accepted->ownerAssignmentId;
        } else {
            Stmt work;
            if (prepare(db, "SELECT owner_member_id,owner_assignment_id FROM work WHERE id=?", work)) {
                bindText(work.get(), 1, workId);
                if (sqlite3_step(work.get()) == SQLITE_ROW) {
                    ownerMember = colText(work.get(), 0);
                    ownerAssignment = colText(work.get(), 1);
                }
            }
        }
        markDispute(db, accepted, workId, version, selected, ownerMember,
                    ownerAssignment, nowMs, handoffIdOut, ownerMemberOut,
                    ownerAssignmentOut, nextActionOut);
        std::string opinionsJson = "[";
        bool first = true;
        for (const auto& entry : opinions) {
            for (const SelectedContribution* c : entry.second) {
                if (!first) opinionsJson += ',';
                first = false;
                opinionsJson += "{\"contribution_id\":" + q(c->id)
                    + ",\"member_id\":" + q(c->memberId)
                    + ",\"assignment_id\":" + q(c->assignmentId)
                    + ",\"node_id\":" + q(c->nodeId)
                    + ",\"judgment\":" + (c->judgment.empty() ? "null" : c->judgment) + "}";
            }
        }
        opinionsJson += "]";
        out.handled = true;
        out.commit = true;
        out.resultJson = "{\"ok\":false,\"reason\":\"review_opinions_disagree\","
            "\"disputed\":true,\"work_id\":" + q(workId)
            + ",\"version\":" + std::to_string(version)
            + ",\"handoff_id\":" + q(handoffIdOut)
            + ",\"owner_member_id\":" + q(ownerMemberOut)
            + ",\"owner_assignment_id\":" + q(ownerAssignmentOut)
            + ",\"next_action\":" + q(nextActionOut)
            + ",\"wake_condition\":\"owner resolution or new work version\","
            "\"opinions\":" + opinionsJson + "}";
        return out;
    }
    return out;
}

HandoffAdoptionCheck handoffCheckAdoption(
    AppStore& app, sqlite3* db, const std::string& workId, int version,
    const std::vector<std::string>& contributionIds, int64_t nowMs)
{
    HandoffAdoptionCheck out;
    const auto handoffs = handoffsForVersion(db, workId, version);
    if (handoffs.empty())
        return out;
    const auto selected = loadSelectedContributions(db, workId, version, contributionIds);
    for (const auto& h : handoffs) {
        if (h.status == "disputed") {
            out.ok = false;
            out.reason = "handoff_disputed";
            out.status = "blocked";
            out.extraJson = "\"handoff_id\":" + q(h.handoffId)
                + ",\"handoff_status\":\"disputed\""
                + ",\"owner_member_id\":" + q(h.ownerMemberId)
                + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
                + ",\"next_action\":" + q(h.nextAction);
            return out;
        }
        if (h.currentNodeId.empty()) {
            if (h.status == "cancelled" || h.status == "fulfilled")
                continue;
            out.ok = false;
            out.reason = "handoff_no_valid_holder";
            out.status = "blocked";
            out.extraJson = "\"handoff_id\":" + q(h.handoffId)
                + ",\"handoff_status\":" + q(h.status)
                + ",\"owner_member_id\":" + q(h.ownerMemberId)
                + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
                + ",\"next_action\":" + q(h.nextAction)
                + ",\"wake_condition\":" + q(h.wakeCondition);
            return out;
        }
        const AuthorizationResult holderAuth = app.authorize(
            h.currentMemberId, h.currentAssignmentId, "review", nowMs);
        if (!holderAuth.ok) {
            const std::string nextAction = "holder " + h.currentMemberId + "/"
                + h.currentAssignmentId + " invalid (" + holderAuth.reason
                + "); owner opens a new handoff or repairs the approved scope";
            const std::string wake = "owner opens new handoff or candidate qualification change";
            {
                Stmt upd;
                if (prepare(db, "UPDATE handoff SET status='blocked',reason='handoff_holder_invalid',next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=? AND handoff_version=?", upd)) {
                    bindText(upd.get(), 1, nextAction);
                    bindText(upd.get(), 2, wake);
                    bindInt64(upd.get(), 3, nowMs);
                    bindText(upd.get(), 4, h.handoffId);
                    bindInt64(upd.get(), 5, h.handoffVersion);
                    sqlite3_step(upd.get());
                }
            }
            insertEvent(db, h.handoffId, h.handoffVersion, "holder_invalid",
                        "", "", h.currentMemberId, h.currentAssignmentId,
                        nowMs, "{\"detail_reason\":" + q(holderAuth.reason) + "}");
            HandoffRow updated = h;
            updated.status = "blocked";
            updated.reason = "handoff_holder_invalid";
            updated.nextAction = nextAction;
            updated.wakeCondition = wake;
            updateBlocker(db, updated, "handoff_holder_invalid", nextAction, nowMs);
            out.ok = false;
            out.reason = "handoff_holder_invalid";
            out.status = "blocked";
            out.extraJson = "\"handoff_id\":" + q(h.handoffId)
                + ",\"detail_reason\":" + q(holderAuth.reason)
                + ",\"current_holder\":{\"member_id\":" + q(h.currentMemberId)
                    + ",\"assignment_id\":" + q(h.currentAssignmentId)
                    + ",\"node_id\":" + q(h.currentNodeId) + "}"
                + ",\"owner_member_id\":" + q(h.ownerMemberId)
                + ",\"owner_assignment_id\":" + q(h.ownerAssignmentId)
                + ",\"next_action\":" + q(nextAction);
            return out;
        }
        for (const auto& c : selected) {
            if (isSupersededNode(db, h, c.nodeId)) {
                out.ok = false;
                out.reason = "superseded_handoff_contribution";
                out.status = "rejected";
                out.extraJson = "\"handoff_id\":" + q(h.handoffId)
                    + ",\"contribution_id\":" + q(c.id)
                    + ",\"node_id\":" + q(c.nodeId)
                    + ",\"current_node_id\":" + q(h.currentNodeId)
                    + ",\"next_action\":\"use the current holder contribution; old or superseded nodes cannot be adopted\"";
                return out;
            }
        }
        bool hasCurrent = false;
        for (const auto& c : selected) {
            if (c.nodeId == h.currentNodeId && c.memberId == h.currentMemberId
                && c.assignmentId == h.currentAssignmentId)
                hasCurrent = true;
        }
        if (!hasCurrent) {
            out.ok = false;
            out.reason = "handoff_holder_missing";
            out.status = "rejected";
            out.extraJson = "\"handoff_id\":" + q(h.handoffId)
                + ",\"current_node_id\":" + q(h.currentNodeId)
                + ",\"current_member_id\":" + q(h.currentMemberId)
                + ",\"current_assignment_id\":" + q(h.currentAssignmentId)
                + ",\"next_action\":\"adopt a sealed decision that includes the current holder contribution\"";
            return out;
        }
    }
    return out;
}

void handoffNoteContributionRecorded(sqlite3* db, const std::string& workId,
                                     int version, const std::string& nodeId,
                                     const std::string& intentId,
                                     const std::string& flowId,
                                     const std::string& memberId,
                                     const std::string& assignmentId,
                                     int64_t nowMs)
{
    std::string obligationId, handoffId, previousStatus;
    int obligationVersion = 0;
    {
        Stmt stmt;
        if (!prepare(db, "SELECT obligation_id,handoff_id,handoff_version,status FROM handoff_obligation WHERE work_id=? AND work_version=? AND node_id=? ORDER BY handoff_version DESC LIMIT 1", stmt))
            return;
        bindText(stmt.get(), 1, workId);
        bindInt64(stmt.get(), 2, version);
        bindText(stmt.get(), 3, nodeId);
        if (sqlite3_step(stmt.get()) != SQLITE_ROW)
            return;
        obligationId = colText(stmt.get(), 0);
        handoffId = colText(stmt.get(), 1);
        obligationVersion = static_cast<int>(colInt64(stmt.get(), 2));
        previousStatus = colText(stmt.get(), 3);
    }
    {
        Stmt upd;
        if (prepare(db, "UPDATE handoff_obligation SET intent_id=CASE WHEN intent_id='' THEN ? ELSE intent_id END,flow_id=CASE WHEN flow_id='' THEN ? ELSE flow_id END,status='completed',updated_ms=? WHERE obligation_id=?", upd)) {
            bindText(upd.get(), 1, intentId);
            bindText(upd.get(), 2, flowId);
            bindInt64(upd.get(), 3, nowMs);
            bindText(upd.get(), 4, obligationId);
            sqlite3_step(upd.get());
        }
    }
    HandoffRow h;
    if (!loadHandoff(db, handoffId, h))
        return;
    if (h.handoffVersion != obligationVersion || h.currentNodeId != nodeId
        || h.currentMemberId != memberId || h.currentAssignmentId != assignmentId)
        return;
    if (h.status != "waiting_execution" && h.status != "result_ready")
        return;
    if (h.status == "result_ready" && previousStatus == "completed")
        return;
    const std::string nextAction = "propose a sealed decision using the retained original review and the replacement review " + nodeId;
    const std::string wake = "decision sealed and adopted, holder invalid, or disagreement recorded";
    Stmt upd;
    if (prepare(db, "UPDATE handoff SET status='result_ready',reason='replacement_result_recorded',next_action=?,wake_condition=?,updated_ms=? WHERE handoff_id=?", upd)) {
        bindText(upd.get(), 1, nextAction);
        bindText(upd.get(), 2, wake);
        bindInt64(upd.get(), 3, nowMs);
        bindText(upd.get(), 4, handoffId);
        sqlite3_step(upd.get());
    }
    insertEvent(db, handoffId, obligationVersion, "replacement_result_recorded",
                "", "", memberId, assignmentId, nowMs,
                "{\"node_id\":" + q(nodeId) + ",\"intent_id\":" + q(intentId)
                    + ",\"flow_id\":" + q(flowId) + "}");
    h.status = "result_ready";
    h.reason = "replacement_result_recorded";
    h.nextAction = nextAction;
    h.wakeCondition = wake;
    updateBlocker(db, h, "handoff_result_ready", nextAction, nowMs);
}

void handoffMarkFulfilled(sqlite3* db, const std::string& workId, int version,
                          const std::string& decisionId,
                          const std::string& requestId, int64_t nowMs)
{
    auto handoffs = handoffsForVersion(db, workId, version);
    for (const auto& h : handoffs) {
        if (h.currentNodeId.empty() || h.status == "cancelled")
            continue;
        Stmt upd;
        if (prepare(db, "UPDATE handoff SET status='fulfilled',reason='adopted',next_action='',wake_condition='',updated_ms=? WHERE handoff_id=?", upd)) {
            bindInt64(upd.get(), 1, nowMs);
            bindText(upd.get(), 2, h.handoffId);
            sqlite3_step(upd.get());
        }
        insertEvent(db, h.handoffId, h.handoffVersion, "handoff_fulfilled",
                    "", "", h.currentMemberId, h.currentAssignmentId, nowMs,
                    "{\"decision_id\":" + q(decisionId)
                        + ",\"request_id\":" + q(requestId)
                        + ",\"adopted_holder\":{\"member_id\":" + q(h.currentMemberId)
                            + ",\"assignment_id\":" + q(h.currentAssignmentId)
                            + ",\"node_id\":" + q(h.currentNodeId) + "}}");
    }
}

} // namespace detail
} // namespace continuity
