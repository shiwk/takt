#include "app_store.hpp"

#include <rapidjson/document.h>
#include <sqlite3.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <map>
#include <mutex>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <vector>

#include "takt/agent/json.hpp"
#include "takt/client.hpp"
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
    out += '"';
    return out;
}

std::string errorJson(const std::string& reason, const std::string& message = {})
{
    return "{\"ok\":false,\"reason\":" + q(reason)
        + (message.empty() ? "" : ",\"error\":" + q(message)) + "}";
}

std::string okJson()
{
    return "{\"ok\":true}";
}

void setError(std::string* error, const std::string& value)
{
    if (error)
        *error = value;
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

bool prepare(sqlite3* db, const std::string& sql, Stmt& out, std::string* error = nullptr)
{
    if (!db) {
        setError(error, "database is not open");
        return false;
    }
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &out.stmt, nullptr) != SQLITE_OK) {
        setError(error, sqlite3_errmsg(db));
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

void bindNull(sqlite3_stmt* stmt, int index)
{
    sqlite3_bind_null(stmt, index);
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

bool colNull(sqlite3_stmt* stmt, int index)
{
    return sqlite3_column_type(stmt, index) == SQLITE_NULL;
}

std::string quote(const std::string& value)
{
    return q(value);
}

std::string listJson(const std::vector<std::string>& values)
{
    std::string out = "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i)
            out += ',';
        out += q(values[i]);
    }
    return out + "]";
}

int64_t nowMsDefault()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

AppStore::AppStore(std::string path, bool readOnly)
    : path_(std::move(path))
{
    int flags = readOnly ? SQLITE_OPEN_READONLY
                         : (SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
    if (sqlite3_open_v2(path_.c_str(), &db_, flags, nullptr) != SQLITE_OK) {
        if (db_) {
            sqlite3_close(db_);
            db_ = nullptr;
        }
        return;
    }
    sqlite3_busy_timeout(db_, 8000);
    if (!readOnly) {
        exec("PRAGMA journal_mode=WAL");
        exec("PRAGMA synchronous=NORMAL");
        exec("PRAGMA foreign_keys=ON");
        ensureSchema();
    } else {
        exec("PRAGMA query_only=ON");
    }
}

AppStore::~AppStore()
{
    if (db_) {
        sqlite3_close(db_);
        db_ = nullptr;
    }
}

bool AppStore::ok() const
{
    return db_ != nullptr;
}

bool AppStore::exec(const char* sql)
{
    if (!db_)
        return false;
    char* message = nullptr;
    const int rc = sqlite3_exec(db_, sql, nullptr, nullptr, &message);
    if (message)
        sqlite3_free(message);
    return rc == SQLITE_OK;
}

bool AppStore::ensureSchema()
{
    static const char* schema = R"SQL(
CREATE TABLE IF NOT EXISTS member (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  departed_ms INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS position (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS assignment (
  id TEXT PRIMARY KEY,
  member_id TEXT NOT NULL,
  position_id TEXT NOT NULL,
  org_unit TEXT NOT NULL,
  start_ms INTEGER NOT NULL,
  end_ms INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL,
  permissions TEXT NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS config (
  id TEXT PRIMARY KEY,
  label TEXT NOT NULL,
  version INTEGER NOT NULL,
  runtime TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  model TEXT NOT NULL,
  sandbox TEXT NOT NULL,
  network TEXT NOT NULL,
  tools TEXT NOT NULL,
  max_turns INTEGER NOT NULL,
  wall_seconds INTEGER NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS work (
  id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  title TEXT NOT NULL,
  owner_member_id TEXT NOT NULL,
  owner_assignment_id TEXT NOT NULL,
  created_ms INTEGER NOT NULL,
  current_version INTEGER NOT NULL,
  adopted_version INTEGER NOT NULL DEFAULT 0,
  adopted_decision_id TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS work_version (
  work_id TEXT NOT NULL,
  version INTEGER NOT NULL,
  input_json TEXT NOT NULL,
  input_sha256 TEXT NOT NULL,
  state TEXT NOT NULL,
  created_ms INTEGER NOT NULL,
  PRIMARY KEY (work_id, version)
);
CREATE TABLE IF NOT EXISTS work_event (
  work_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  input_sha256 TEXT NOT NULL,
  version INTEGER NOT NULL,
  created_ms INTEGER NOT NULL,
  PRIMARY KEY (work_id, event_id)
);
CREATE TABLE IF NOT EXISTS work_node (
  work_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  role TEXT NOT NULL,
  member_id TEXT NOT NULL,
  assignment_id TEXT NOT NULL,
  config_id TEXT NOT NULL,
  required_for_adoption INTEGER NOT NULL,
  PRIMARY KEY (work_id, node_id)
);
CREATE TABLE IF NOT EXISTS intent (
  intent_id TEXT PRIMARY KEY,
  work_id TEXT NOT NULL,
  work_version INTEGER NOT NULL,
  config_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  flow_name TEXT NOT NULL,
  status TEXT NOT NULL,
  flow_id TEXT NOT NULL DEFAULT '',
  error TEXT NOT NULL DEFAULT '',
  recoveries INTEGER NOT NULL DEFAULT 0,
  created_ms INTEGER NOT NULL,
  updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS intent_node (
  intent_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  role TEXT NOT NULL,
  member_id TEXT NOT NULL,
  assignment_id TEXT NOT NULL,
  config_id TEXT NOT NULL,
  input_key TEXT NOT NULL,
  input_sha256 TEXT NOT NULL,
  PRIMARY KEY (intent_id, node_id)
);
CREATE TABLE IF NOT EXISTS participation (
  work_id TEXT NOT NULL,
  member_id TEXT NOT NULL,
  assignment_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  role TEXT NOT NULL,
  first_ms INTEGER NOT NULL,
  PRIMARY KEY (work_id, member_id)
);
CREATE TABLE IF NOT EXISTS attempt (
  job_id TEXT NOT NULL,
  lease_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  work_version INTEGER NOT NULL,
  intent_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  role TEXT NOT NULL,
  member_id TEXT NOT NULL,
  assignment_id TEXT NOT NULL,
  config_id TEXT NOT NULL,
  flow_id TEXT NOT NULL,
  runner_id TEXT NOT NULL,
  runtime TEXT NOT NULL,
  observed_model TEXT NOT NULL,
  state TEXT NOT NULL,
  decision TEXT NOT NULL,
  usage_status TEXT NOT NULL,
  usage_source TEXT NOT NULL DEFAULT '',
  usage_event_id TEXT NOT NULL DEFAULT '',
  usage_unit TEXT NOT NULL DEFAULT '',
  usage_measure TEXT NOT NULL DEFAULT '',
  usage_total INTEGER,
  usage_known INTEGER NOT NULL DEFAULT 0,
  usage_conflict_count INTEGER NOT NULL DEFAULT 0,
  usage_currency TEXT NOT NULL DEFAULT '',
  first_synced_ms INTEGER NOT NULL,
  PRIMARY KEY (job_id, lease_id)
);
CREATE TABLE IF NOT EXISTS contribution (
  contribution_id TEXT PRIMARY KEY,
  work_id TEXT NOT NULL,
  work_version INTEGER NOT NULL,
  node_id TEXT NOT NULL,
  role TEXT NOT NULL,
  member_id TEXT NOT NULL,
  assignment_id TEXT NOT NULL,
  config_id TEXT NOT NULL,
  intent_id TEXT NOT NULL,
  flow_id TEXT NOT NULL,
  job_id TEXT NOT NULL,
  lease_id TEXT NOT NULL,
  artifact_uri TEXT NOT NULL,
  artifact_sha256 TEXT NOT NULL,
  judgment_json TEXT NOT NULL,
  sealed INTEGER NOT NULL DEFAULT 0,
  created_ms INTEGER NOT NULL,
  UNIQUE (work_id, work_version, node_id)
);
CREATE TABLE IF NOT EXISTS decision (
  decision_id TEXT PRIMARY KEY,
  work_id TEXT NOT NULL,
  work_version INTEGER NOT NULL,
  proposer_member_id TEXT NOT NULL,
  proposer_assignment_id TEXT NOT NULL,
  verdict_json TEXT NOT NULL,
  contributions_json TEXT NOT NULL,
  sealed INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS adoption_request (
  request_id TEXT PRIMARY KEY,
  request_hash TEXT NOT NULL,
  actor_member_id TEXT NOT NULL,
  actor_assignment_id TEXT NOT NULL,
  work_id TEXT NOT NULL,
  expected_version INTEGER NOT NULL,
  decision_id TEXT NOT NULL,
  status TEXT NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  result_json TEXT NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS adoption (
  adoption_id TEXT PRIMARY KEY,
  request_id TEXT NOT NULL UNIQUE,
  work_id TEXT NOT NULL,
  work_version INTEGER NOT NULL,
  decision_id TEXT NOT NULL,
  actor_member_id TEXT NOT NULL,
  actor_assignment_id TEXT NOT NULL,
  verdict_json TEXT NOT NULL,
  contributions_json TEXT NOT NULL,
  created_ms INTEGER NOT NULL,
  UNIQUE (work_id, work_version)
);
CREATE TABLE IF NOT EXISTS work_blocker (
  work_id TEXT NOT NULL,
  work_version INTEGER NOT NULL,
  reason TEXT NOT NULL,
  responsible_assignment_id TEXT NOT NULL,
  responsible_member_id TEXT NOT NULL,
  position_id TEXT NOT NULL,
  next_action TEXT NOT NULL,
  created_ms INTEGER NOT NULL,
  PRIMARY KEY (work_id, work_version)
);
CREATE TABLE IF NOT EXISTS operation (
  operation_id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  input_hash TEXT NOT NULL,
  result_json TEXT NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS intent_block (
  intent_id TEXT PRIMARY KEY,
  reason TEXT NOT NULL,
  detail TEXT NOT NULL DEFAULT '',
  node_id TEXT NOT NULL DEFAULT '',
  member_id TEXT NOT NULL DEFAULT '',
  assignment_id TEXT NOT NULL DEFAULT '',
  responsible_member_id TEXT NOT NULL DEFAULT '',
  responsible_assignment_id TEXT NOT NULL DEFAULT '',
  next_action TEXT NOT NULL DEFAULT '',
  created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_attempt_work ON attempt(work_id, work_version);
CREATE INDEX IF NOT EXISTS idx_intent_work ON intent(work_id, work_version);
)SQL";
    return exec(schema);
}

bool AppStore::addMember(const std::string& id, const std::string& name,
                         std::string* error)
{
    if (id.empty() || name.empty()) {
        setError(error, "member id/name required");
        return false;
    }
    // Member identifiers are permanent. A replay of the identical fact is
    // safe, but a different name, or any attempt to recreate a departed
    // member, must not clear the historical departed marker.
    Stmt existing;
    if (!prepare(db_, "SELECT name,departed_ms FROM member WHERE id=?", existing, error))
        return false;
    bindText(existing.get(), 1, id);
    if (sqlite3_step(existing.get()) == SQLITE_ROW) {
        const std::string storedName = colText(existing.get(), 0);
        if (storedName != name) {
            setError(error, "member_identity_conflict");
            return false;
        }
        return true;
    }
    existing = Stmt();
    Stmt stmt;
    if (!prepare(db_, "INSERT INTO member(id,name,departed_ms) VALUES(?,?,0)",
                 stmt, error))
        return false;
    bindText(stmt.get(), 1, id);
    bindText(stmt.get(), 2, name);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE) {
        setError(error, sqlite3_errmsg(db_));
        return false;
    }
    return true;
}

bool AppStore::addPosition(const std::string& id, const std::string& title,
                           std::string* error)
{
    Stmt stmt;
    if (!prepare(db_, "INSERT OR REPLACE INTO position(id,title) VALUES(?,?)",
                 stmt, error))
        return false;
    bindText(stmt.get(), 1, id);
    bindText(stmt.get(), 2, title);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE) {
        setError(error, sqlite3_errmsg(db_));
        return false;
    }
    return true;
}

bool AppStore::addAssignment(const AssignmentInput& input, std::string* error)
{
    if (input.id.empty() || input.memberId.empty() || input.positionId.empty()) {
        setError(error, "assignment fields required");
        return false;
    }
    Stmt stmt;
    if (!prepare(db_, "INSERT INTO assignment(id,member_id,position_id,org_unit,start_ms,end_ms,state,permissions,reason,updated_ms) VALUES(?,?,?,?,?,?,?,?,?,?)",
                 stmt, error))
        return false;
    bindText(stmt.get(), 1, input.id);
    bindText(stmt.get(), 2, input.memberId);
    bindText(stmt.get(), 3, input.positionId);
    bindText(stmt.get(), 4, input.orgUnit);
    bindInt64(stmt.get(), 5, input.startMs);
    bindInt64(stmt.get(), 6, input.endMs);
    bindText(stmt.get(), 7, input.state.empty() ? "active" : input.state);
    bindText(stmt.get(), 8, input.permissions);
    bindText(stmt.get(), 9, "");
    bindInt64(stmt.get(), 10, input.startMs);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE) {
        setError(error, sqlite3_errmsg(db_));
        return false;
    }
    return true;
}

bool AppStore::addConfig(const ConfigInput& input, std::string* error)
{
    if (input.id.empty() || input.model.empty() || input.runtime.empty()) {
        setError(error, "config id/model/runtime required");
        return false;
    }
    Stmt stmt;
    if (!prepare(db_, "INSERT INTO config(id,label,version,runtime,agent_id,model,sandbox,network,tools,max_turns,wall_seconds,created_ms) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                 stmt, error))
        return false;
    bindText(stmt.get(), 1, input.id);
    bindText(stmt.get(), 2, input.label.empty() ? input.id : input.label);
    bindInt64(stmt.get(), 3, input.version);
    bindText(stmt.get(), 4, input.runtime);
    bindText(stmt.get(), 5, input.agentId);
    bindText(stmt.get(), 6, input.model);
    bindText(stmt.get(), 7, input.sandbox);
    bindText(stmt.get(), 8, input.network);
    bindText(stmt.get(), 9, input.tools);
    bindInt64(stmt.get(), 10, input.maxTurns);
    bindInt64(stmt.get(), 11, input.wallSeconds);
    bindInt64(stmt.get(), 12, nowMsDefault());
    if (sqlite3_step(stmt.get()) != SQLITE_DONE) {
        setError(error, sqlite3_errmsg(db_));
        return false;
    }
    return true;
}

std::string AppStore::copyConfig(const std::string& sourceId,
                                 const std::string& newId, int64_t nowMs,
                                 std::string* error)
{
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    Stmt stmt;
    if (!prepare(db_, "SELECT label,version,runtime,agent_id,model,sandbox,network,tools,max_turns,wall_seconds FROM config WHERE id=?",
                 stmt, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(stmt.get(), 1, sourceId);
    const int rc = sqlite3_step(stmt.get());
    if (rc != SQLITE_ROW) {
        exec("ROLLBACK");
        return errorJson("config_not_found", sourceId);
    }
    ConfigInput copy;
    copy.id = newId;
    copy.label = colText(stmt.get(), 0) + " copy";
    copy.version = static_cast<int>(colInt64(stmt.get(), 1));
    copy.runtime = colText(stmt.get(), 2);
    copy.agentId = colText(stmt.get(), 3);
    copy.model = colText(stmt.get(), 4);
    copy.sandbox = colText(stmt.get(), 5);
    copy.network = colText(stmt.get(), 6);
    copy.tools = colText(stmt.get(), 7);
    copy.maxTurns = static_cast<int>(colInt64(stmt.get(), 8));
    copy.wallSeconds = static_cast<int>(colInt64(stmt.get(), 9));
    stmt = Stmt();
    if (!addConfig(copy, error)) {
        exec("ROLLBACK");
        return errorJson("config_exists", error ? *error : "copy failed");
    }
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return "{\"ok\":true,\"source_id\":" + q(sourceId) + ",\"copy_id\":" + q(newId)
        + ",\"created_ms\":" + std::to_string(nowMs) + "}";
}

std::string AppStore::setAssignmentState(const std::string& assignmentId,
                                         const std::string& state,
                                         int64_t nowMs,
                                         const std::string& reason,
                                         std::string* error)
{
    if (state.empty())
        return errorJson("invalid_state");
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        exec("ROLLBACK");
        return payload;
    };
    auto commit = [this](const std::string& payload) {
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        return payload;
    };

    Stmt stmt;
    if (!prepare(db_, "SELECT a.member_id,a.state,a.updated_ms,a.start_ms,a.end_ms,COALESCE(m.departed_ms,0),a.reason FROM assignment a LEFT JOIN member m ON m.id=a.member_id WHERE a.id=?",
                 stmt, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(stmt.get(), 1, assignmentId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return rollback(errorJson("assignment_not_found", assignmentId));
    const std::string memberId = colText(stmt.get(), 0);
    const std::string current = colText(stmt.get(), 1);
    const int64_t updatedMs = colInt64(stmt.get(), 2);
    const int64_t departedMs = colInt64(stmt.get(), 5);
    const std::string storedReason = colText(stmt.get(), 6);
    stmt = Stmt();

    const bool terminal = current == "revoked" || current == "departed";
    if (terminal) {
        if (state == current && reason == storedReason) {
            return commit("{\"ok\":true,\"assignment_id\":" + q(assignmentId)
                + ",\"state\":" + q(current) + ",\"duplicate\":true}");
        }
        return rollback("{\"ok\":false,\"reason\":\"assignment_terminal_state\","
            "\"assignment_id\":" + q(assignmentId) + ",\"state\":" + q(current)
            + ",\"requested_state\":" + q(state) + "}");
    }
    if (departedMs > 0) {
        return rollback("{\"ok\":false,\"reason\":\"member_departed\","
            "\"assignment_id\":" + q(assignmentId) + ",\"member_id\":" + q(memberId) + "}");
    }
    if (state != "active" && state != "paused" && state != "revoked"
        && state != "departed") {
        return rollback(errorJson("invalid_state", state));
    }
    if (nowMs < updatedMs) {
        return rollback("{\"ok\":false,\"reason\":\"stale_assignment_update\","
            "\"assignment_id\":" + q(assignmentId)
            + ",\"updated_ms\":" + std::to_string(updatedMs) + "}");
    }
    if (state == "active" && current == "active") {
        return commit("{\"ok\":true,\"assignment_id\":" + q(assignmentId)
            + ",\"state\":\"active\",\"duplicate\":true}");
    }
    if (state == "paused" && current == "paused") {
        return commit("{\"ok\":true,\"assignment_id\":" + q(assignmentId)
            + ",\"state\":\"paused\",\"duplicate\":true}");
    }
    if (state == "active" && current != "paused") {
        return rollback("{\"ok\":false,\"reason\":\"assignment_transition_invalid\","
            "\"assignment_id\":" + q(assignmentId) + ",\"state\":" + q(current)
            + ",\"requested_state\":\"active\"}");
    }
    Stmt update;
    if (!prepare(db_, "UPDATE assignment SET state=?,reason=?,updated_ms=? WHERE id=? AND state=? AND updated_ms=?",
                 update, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(update.get(), 1, state);
    bindText(update.get(), 2, reason);
    bindInt64(update.get(), 3, nowMs);
    bindText(update.get(), 4, assignmentId);
    bindText(update.get(), 5, current);
    bindInt64(update.get(), 6, updatedMs);
    if (sqlite3_step(update.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
        return rollback(errorJson("assignment_update_conflict"));
    return commit("{\"ok\":true,\"assignment_id\":" + q(assignmentId)
        + ",\"state\":" + q(state) + ",\"previous_state\":" + q(current) + "}");
}

std::string AppStore::setAssignmentEnd(const std::string& assignmentId,
                                       int64_t endMs, std::string* error)
{
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        exec("ROLLBACK");
        return payload;
    };
    auto commit = [this](const std::string& payload) {
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        return payload;
    };
    Stmt stmt;
    if (!prepare(db_, "SELECT a.state,a.start_ms,COALESCE(m.departed_ms,0) FROM assignment a LEFT JOIN member m ON m.id=a.member_id WHERE a.id=?",
                 stmt, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(stmt.get(), 1, assignmentId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return rollback(errorJson("assignment_not_found", assignmentId));
    const std::string state = colText(stmt.get(), 0);
    const int64_t startMs = colInt64(stmt.get(), 1);
    const int64_t departedMs = colInt64(stmt.get(), 2);
    stmt = Stmt();
    if (state == "revoked" || state == "departed")
        return rollback("{\"ok\":false,\"reason\":\"assignment_terminal_state\","
            "\"assignment_id\":" + q(assignmentId) + ",\"state\":" + q(state) + "}");
    if (departedMs > 0)
        return rollback("{\"ok\":false,\"reason\":\"member_departed\","
            "\"assignment_id\":" + q(assignmentId) + "}");
    if (endMs != 0 && endMs < startMs)
        return rollback(errorJson("invalid_end_time", "end before start"));
    Stmt update;
    if (!prepare(db_, "UPDATE assignment SET end_ms=? WHERE id=? AND state=?",
                 update, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindInt64(update.get(), 1, endMs);
    bindText(update.get(), 2, assignmentId);
    bindText(update.get(), 3, state);
    if (sqlite3_step(update.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
        return rollback(errorJson("assignment_update_conflict"));
    return commit("{\"ok\":true,\"assignment_id\":" + q(assignmentId)
        + ",\"end_ms\":" + std::to_string(endMs) + "}");
}

std::string AppStore::departMember(const std::string& memberId, int64_t nowMs,
                                   std::string* error)
{
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        exec("ROLLBACK");
        return payload;
    };
    auto commit = [this](const std::string& payload) {
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        return payload;
    };
    Stmt member;
    if (!prepare(db_, "SELECT departed_ms FROM member WHERE id=?", member, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(member.get(), 1, memberId);
    if (sqlite3_step(member.get()) != SQLITE_ROW)
        return rollback(errorJson("member_not_found", memberId));
    const int64_t existingDeparted = colInt64(member.get(), 0);
    member = Stmt();
    if (existingDeparted > 0) {
        return commit("{\"ok\":true,\"member_id\":" + q(memberId)
            + ",\"departed_ms\":" + std::to_string(existingDeparted)
            + ",\"duplicate\":true}");
    }
    Stmt update;
    if (!prepare(db_, "UPDATE assignment SET state='departed',reason='member_departed',updated_ms=? WHERE member_id=? AND state IN ('active','paused')",
                 update, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindInt64(update.get(), 1, nowMs);
    bindText(update.get(), 2, memberId);
    if (sqlite3_step(update.get()) != SQLITE_DONE)
        return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    update = Stmt();
    if (!prepare(db_, "UPDATE member SET departed_ms=? WHERE id=? AND departed_ms=0", update, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindInt64(update.get(), 1, nowMs);
    bindText(update.get(), 2, memberId);
    if (sqlite3_step(update.get()) != SQLITE_DONE || sqlite3_changes(db_) != 1)
        return rollback(errorJson("member_update_conflict"));
    return commit("{\"ok\":true,\"member_id\":" + q(memberId)
        + ",\"departed_ms\":" + std::to_string(nowMs) + "}");
}

std::string AppStore::checkAuthorization(const std::string& memberId,
                                         const std::string& assignmentId,
                                         const std::string& action,
                                         int64_t nowMs)
{
    Stmt member;
    if (!prepare(db_, "SELECT departed_ms FROM member WHERE id=?", member)) {
        return "{\"ok\":false,\"reason\":\"db_error\"}";
    }
    bindText(member.get(), 1, memberId);
    if (sqlite3_step(member.get()) != SQLITE_ROW)
        return "{\"ok\":false,\"reason\":\"member_not_found\",\"member_id\":" + q(memberId) + "}";
    const int64_t departedMs = colInt64(member.get(), 0);
    member = Stmt();

    Stmt stmt;
    if (!prepare(db_, "SELECT member_id,position_id,start_ms,end_ms,state,permissions,reason FROM assignment WHERE id=?", stmt)) {
        return "{\"ok\":false,\"reason\":\"db_error\"}";
    }
    bindText(stmt.get(), 1, assignmentId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW) {
        return "{\"ok\":false,\"reason\":\"assignment_not_found\",\"assignment_id\":" + q(assignmentId) + "}";
    }
    const std::string subject = colText(stmt.get(), 0);
    const std::string position = colText(stmt.get(), 1);
    const int64_t startMs = colInt64(stmt.get(), 2);
    const int64_t endMs = colInt64(stmt.get(), 3);
    const std::string state = colText(stmt.get(), 4);
    const std::string permissions = colText(stmt.get(), 5);

    auto deny = [&](const std::string& reason) {
        return "{\"ok\":false,\"reason\":" + q(reason)
            + ",\"member_id\":" + q(memberId)
            + ",\"assignment_id\":" + q(assignmentId)
            + ",\"position_id\":" + q(position)
            + ",\"subject_member_id\":" + q(subject) + "}";
    };
    if (subject != memberId)
        return deny("member_assignment_mismatch");
    if (departedMs > 0 && nowMs >= departedMs)
        return deny("member_departed");
    if (state != "active")
        return deny("assignment_" + state);
    if (startMs > nowMs)
        return deny("assignment_not_started");
    if (endMs > 0 && nowMs >= endMs)
        return deny("assignment_expired");
    if (!action.empty()) {
        std::stringstream stream(permissions);
        std::string item;
        bool allowed = false;
        while (std::getline(stream, item, ',')) {
            if (item == action) {
                allowed = true;
                break;
            }
        }
        if (!allowed)
            return deny("permission_denied");
    }
    return "{\"ok\":true,\"member_id\":" + q(memberId)
        + ",\"assignment_id\":" + q(assignmentId)
        + ",\"position_id\":" + q(position)
        + ",\"member_assignment_matches\":" + (subject == memberId ? "true" : "false")
        + "}";
}

std::string AppStore::assignmentStatus(const std::string& assignmentId,
                                       int64_t nowMs)
{
    Stmt stmt;
    if (!prepare(db_, "SELECT member_id,position_id,start_ms,end_ms,state,permissions FROM assignment WHERE id=?", stmt))
        return "{\"ok\":false,\"reason\":\"db_error\"}";
    bindText(stmt.get(), 1, assignmentId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return "{\"ok\":false,\"reason\":\"assignment_not_found\"}";
    const std::string memberId = colText(stmt.get(), 0);
    const std::string check = checkAuthorization(memberId, assignmentId, "", nowMs);
    return "{\"assignment_id\":" + q(assignmentId)
        + ",\"member_id\":" + q(memberId)
        + ",\"position_id\":" + q(colText(stmt.get(), 1))
        + ",\"stored_state\":" + q(colText(stmt.get(), 4))
        + ",\"check\":" + check + "}";
}

std::string AppStore::createWork(const std::string& workId,
                                 const std::string& kind,
                                 const std::string& title,
                                 const std::string& ownerMemberId,
                                 const std::string& ownerAssignmentId,
                                 const std::string& inputJson, int64_t nowMs,
                                 std::string* error)
{
    if (workId.empty() || inputJson.empty())
        return errorJson("invalid_arguments");
    rapidjson::Document doc;
    doc.Parse(inputJson.c_str(), inputJson.size());
    if (doc.HasParseError() || !doc.IsObject())
        return errorJson("invalid_input_json");
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    const std::string check = checkAuthorization(ownerMemberId, ownerAssignmentId, "own", nowMs);
    if (check.find("\"ok\":true") == std::string::npos) {
        exec("ROLLBACK");
        return "{\"ok\":false,\"reason\":\"owner_assignment_invalid\",\"check\":" + check + "}";
    }
    Stmt stmt;
    if (!prepare(db_, "INSERT INTO work(id,kind,title,owner_member_id,owner_assignment_id,created_ms,current_version,adopted_version,adopted_decision_id) VALUES(?,?,?,?,?,?,1,0,'')",
                 stmt, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(stmt.get(), 1, workId);
    bindText(stmt.get(), 2, kind);
    bindText(stmt.get(), 3, title);
    bindText(stmt.get(), 4, ownerMemberId);
    bindText(stmt.get(), 5, ownerAssignmentId);
    bindInt64(stmt.get(), 6, nowMs);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("work_exists", sqlite3_errmsg(db_));
    }
    stmt = Stmt();
    const std::string hash = sha256Hex(inputJson);
    if (!prepare(db_, "INSERT INTO work_version(work_id,version,input_json,input_sha256,state,created_ms) VALUES(?,1,?,?,'open',?)",
                 stmt, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(stmt.get(), 1, workId);
    bindText(stmt.get(), 2, inputJson);
    bindText(stmt.get(), 3, hash);
    bindInt64(stmt.get(), 4, nowMs);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("db_error", sqlite3_errmsg(db_));
    }
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return "{\"ok\":true,\"work_id\":" + q(workId)
        + ",\"version\":1,\"input_sha256\":" + q(hash) + "}";
}

std::string AppStore::applyWorkEvent(const std::string& workId,
                                     const std::string& eventId,
                                     const std::string& eventType,
                                     const std::string& newInputJson,
                                     int64_t nowMs, std::string* error)
{
    if (workId.empty() || eventId.empty() || newInputJson.empty())
        return errorJson("invalid_arguments");
    rapidjson::Document doc;
    doc.Parse(newInputJson.c_str(), newInputJson.size());
    if (doc.HasParseError() || !doc.IsObject())
        return errorJson("invalid_input_json");
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    Stmt existing;
    if (!prepare(db_, "SELECT event_type,input_sha256,version FROM work_event WHERE work_id=? AND event_id=?",
                 existing, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(existing.get(), 1, workId);
    bindText(existing.get(), 2, eventId);
    const std::string newHash = sha256Hex(newInputJson);
    if (sqlite3_step(existing.get()) == SQLITE_ROW) {
        const std::string storedType = colText(existing.get(), 0);
        const std::string storedHash = colText(existing.get(), 1);
        const int64_t version = colInt64(existing.get(), 2);
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        if (storedType == eventType && storedHash == newHash) {
            return "{\"ok\":true,\"duplicate\":true,\"work_id\":" + q(workId)
                + ",\"version\":" + std::to_string(version)
                + ",\"event_id\":" + q(eventId) + "}";
        }
        return "{\"ok\":false,\"reason\":\"event_conflict\",\"work_id\":" + q(workId)
            + ",\"event_id\":" + q(eventId) + "}";
    }
    existing = Stmt();
    Stmt work;
    if (!prepare(db_, "SELECT current_version FROM work WHERE id=?", work, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(work.get(), 1, workId);
    if (sqlite3_step(work.get()) != SQLITE_ROW) {
        exec("ROLLBACK");
        return errorJson("work_not_found", workId);
    }
    const int64_t currentVersion = colInt64(work.get(), 0);
    const int64_t newVersion = currentVersion + 1;
    work = Stmt();
    if (!prepare(db_, "UPDATE work_version SET state='superseded' WHERE work_id=? AND version=? AND state='open'", work, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(work.get(), 1, workId);
    bindInt64(work.get(), 2, currentVersion);
    if (sqlite3_step(work.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("db_error", sqlite3_errmsg(db_));
    }
    work = Stmt();
    if (!prepare(db_, "INSERT INTO work_version(work_id,version,input_json,input_sha256,state,created_ms) VALUES(?,?,?,?,'open',?)", work, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(work.get(), 1, workId);
    bindInt64(work.get(), 2, newVersion);
    bindText(work.get(), 3, newInputJson);
    bindText(work.get(), 4, newHash);
    bindInt64(work.get(), 5, nowMs);
    if (sqlite3_step(work.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("db_error", sqlite3_errmsg(db_));
    }
    work = Stmt();
    if (!prepare(db_, "UPDATE work SET current_version=? WHERE id=?", work, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindInt64(work.get(), 1, newVersion);
    bindText(work.get(), 2, workId);
    sqlite3_step(work.get());
    work = Stmt();
    if (!prepare(db_, "INSERT INTO work_event(work_id,event_id,event_type,input_sha256,version,created_ms) VALUES(?,?,?,?,?,?)", work, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(work.get(), 1, workId);
    bindText(work.get(), 2, eventId);
    bindText(work.get(), 3, eventType);
    bindText(work.get(), 4, newHash);
    bindInt64(work.get(), 5, newVersion);
    bindInt64(work.get(), 6, nowMs);
    if (sqlite3_step(work.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("db_error", sqlite3_errmsg(db_));
    }
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return "{\"ok\":true,\"duplicate\":false,\"work_id\":" + q(workId)
        + ",\"version\":" + std::to_string(newVersion)
        + ",\"event_id\":" + q(eventId) + ",\"input_sha256\":" + q(newHash) + "}";
}

std::string AppStore::addWorkNode(const NodeInput& node, std::string* error)
{
    if (node.workId.empty() || node.nodeId.empty() || node.memberId.empty()
        || node.assignmentId.empty() || node.configId.empty())
        return errorJson("invalid_arguments");
    Stmt stmt;
    if (!prepare(db_, "INSERT INTO work_node(work_id,node_id,role,member_id,assignment_id,config_id,required_for_adoption) VALUES(?,?,?,?,?,?,?)",
                 stmt, error))
        return errorJson("db_error", error ? *error : "prepare failed");
    bindText(stmt.get(), 1, node.workId);
    bindText(stmt.get(), 2, node.nodeId);
    bindText(stmt.get(), 3, node.role);
    bindText(stmt.get(), 4, node.memberId);
    bindText(stmt.get(), 5, node.assignmentId);
    bindText(stmt.get(), 6, node.configId);
    sqlite3_bind_int(stmt.get(), 7, node.requiredForAdoption ? 1 : 0);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE)
        return errorJson("node_exists", sqlite3_errmsg(db_));
    return "{\"ok\":true,\"work_id\":" + q(node.workId) + ",\"node_id\":"
        + q(node.nodeId) + "}";
}

std::string AppStore::canonicalInput(const std::string& workId, int version,
                                     const std::string& nodeId,
                                     const std::string& role,
                                     const std::string& workInputJson) const
{
    return "{\"node_id\":" + q(nodeId) + ",\"role\":" + q(role)
        + ",\"work_id\":" + q(workId)
        + ",\"work_version\":" + std::to_string(version)
        + ",\"materials\":" + workInputJson + "}";
}


namespace {

struct IntentNodeRow {
    std::string nodeId;
    std::string role;
    std::string memberId;
    std::string assignmentId;
    std::string configId;
    std::string inputKey;
    std::string inputSha;
};

struct IntentRow {
    std::string intentId;
    std::string workId;
    int workVersion = 0;
    std::string configId;
    std::string idempotencyKey;
    std::string flowName;
    std::string status;
    std::string flowId;
    std::string error;
    int recoveries = 0;
    std::string createdAtMs;
    ConfigInput config;
    std::vector<IntentNodeRow> nodes;
};

std::string jsonReason(const std::string& json)
{
    rapidjson::Document doc;
    doc.Parse(json.c_str(), json.size());
    if (doc.HasParseError() || !doc.IsObject())
        return "unknown";
    auto it = doc.FindMember("reason");
    if (it != doc.MemberEnd() && it->value.IsString())
        return std::string(it->value.GetString(), it->value.GetStringLength());
    return "unknown";
}

bool loadIntent(sqlite3* db, const std::string& intentId, IntentRow& out,
                std::string* error = nullptr)
{
    Stmt stmt;
    if (!prepare(db, "SELECT work_id,work_version,config_id,idempotency_key,flow_name,status,flow_id,error,recoveries,created_ms FROM intent WHERE intent_id=?",
                 stmt, error))
        return false;
    bindText(stmt.get(), 1, intentId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW) {
        setError(error, "intent_not_found");
        return false;
    }
    out.intentId = intentId;
    out.workId = colText(stmt.get(), 0);
    out.workVersion = static_cast<int>(colInt64(stmt.get(), 1));
    out.configId = colText(stmt.get(), 2);
    out.idempotencyKey = colText(stmt.get(), 3);
    out.flowName = colText(stmt.get(), 4);
    out.status = colText(stmt.get(), 5);
    out.flowId = colText(stmt.get(), 6);
    out.error = colText(stmt.get(), 7);
    out.recoveries = static_cast<int>(colInt64(stmt.get(), 8));
    out.createdAtMs = std::to_string(colInt64(stmt.get(), 9));
    stmt = Stmt();

    Stmt cfg;
    if (!prepare(db, "SELECT label,version,runtime,agent_id,model,sandbox,network,tools,max_turns,wall_seconds FROM config WHERE id=?",
                 cfg, error))
        return false;
    bindText(cfg.get(), 1, out.configId);
    if (sqlite3_step(cfg.get()) != SQLITE_ROW) {
        setError(error, "config_not_found");
        return false;
    }
    out.config.id = out.configId;
    out.config.label = colText(cfg.get(), 0);
    out.config.version = static_cast<int>(colInt64(cfg.get(), 1));
    out.config.runtime = colText(cfg.get(), 2);
    out.config.agentId = colText(cfg.get(), 3);
    out.config.model = colText(cfg.get(), 4);
    out.config.sandbox = colText(cfg.get(), 5);
    out.config.network = colText(cfg.get(), 6);
    out.config.tools = colText(cfg.get(), 7);
    out.config.maxTurns = static_cast<int>(colInt64(cfg.get(), 8));
    out.config.wallSeconds = static_cast<int>(colInt64(cfg.get(), 9));
    cfg = Stmt();

    Stmt nodes;
    if (!prepare(db, "SELECT node_id,role,member_id,assignment_id,config_id,input_key,input_sha256 FROM intent_node WHERE intent_id=? ORDER BY rowid",
                 nodes, error))
        return false;
    bindText(nodes.get(), 1, intentId);
    while (sqlite3_step(nodes.get()) == SQLITE_ROW) {
        IntentNodeRow row;
        row.nodeId = colText(nodes.get(), 0);
        row.role = colText(nodes.get(), 1);
        row.memberId = colText(nodes.get(), 2);
        row.assignmentId = colText(nodes.get(), 3);
        row.configId = colText(nodes.get(), 4);
        row.inputKey = colText(nodes.get(), 5);
        row.inputSha = colText(nodes.get(), 6);
        out.nodes.push_back(std::move(row));
    }
    if (out.nodes.empty()) {
        setError(error, "intent_has_no_nodes");
        return false;
    }
    return true;
}

std::string readWorkInput(sqlite3* db, const std::string& workId, int version)
{
    Stmt stmt;
    if (!prepare(db, "SELECT input_json FROM work_version WHERE work_id=? AND version=?", stmt))
        return {};
    bindText(stmt.get(), 1, workId);
    bindInt64(stmt.get(), 2, version);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return {};
    return colText(stmt.get(), 0);
}

std::string canonicalInputText(const std::string& workId, int version,
                               const std::string& nodeId,
                               const std::string& role,
                               const std::string& workInputJson)
{
    return "{\"node_id\":" + q(nodeId) + ",\"role\":" + q(role)
        + ",\"work_id\":" + q(workId)
        + ",\"work_version\":" + std::to_string(version)
        + ",\"materials\":" + workInputJson + "}";
}

takt::sdk::ClientConfig makeClientConfig(const ConfigInput& cfg,
                                         const std::string& host,
                                         std::uint16_t port)
{
    takt::sdk::ClientConfig client;
    client.host = host;
    client.port = port;
    client.agentId = cfg.agentId;
    client.runtime = cfg.runtime;
    client.model = cfg.model;
    client.sandbox = cfg.sandbox;
    client.network = cfg.network;
    client.tools = cfg.tools;
    client.maxTurns = cfg.maxTurns;
    client.wallSeconds = cfg.wallSeconds;
    client.requestTimeoutSeconds = 10;
    client.flowTimeoutSeconds = 60;
    client.pollMs = 20;
    return client;
}

takt::sdk::FlowSpec buildFlowSpec(const IntentRow& intent)
{
    takt::sdk::FlowSpec spec;
    spec.name = intent.flowName;
    for (const auto& node : intent.nodes) {
        takt::sdk::FlowNodeSpec nodeSpec;
        nodeSpec.id = node.nodeId;
        nodeSpec.agentId = node.nodeId + "-" + intent.config.agentId;
        nodeSpec.inputUri = "artifact://" + node.inputKey;
        nodeSpec.outputs = {"result"};
        spec.nodes.push_back(std::move(nodeSpec));
        spec.outputs[node.nodeId] = takt::sdk::FlowOutputSpec{node.nodeId, "result"};
    }
    return spec;
}

bool uploadInputs(sqlite3* db, takt::sdk::Client& client,
                  const IntentRow& intent, std::string& error)
{
    const std::string workInput = readWorkInput(db, intent.workId, intent.workVersion);
    if (workInput.empty()) {
        error = "work_version_input_missing";
        return false;
    }
    for (const auto& node : intent.nodes) {
        const std::string content = canonicalInputText(
            intent.workId, intent.workVersion, node.nodeId, node.role, workInput);
        const std::string hash = sha256Hex(content);
        if (hash != node.inputSha) {
            error = "input_hash_mismatch";
            return false;
        }
        const auto uploaded = client.putArtifact(node.inputKey, content);
        if (!uploaded.ok || (uploaded.status != 200 && uploaded.status != 201)) {
            error = "artifact_upload_failed: " + uploaded.error;
            return false;
        }
    }
    return true;
}

std::string updateIntentFlow(sqlite3* db, const std::string& intentId,
                             const std::string& status,
                             const std::string& flowId,
                             const std::string& errorText,
                             bool incrementRecoveries, int64_t nowMs)
{
    Stmt stmt;
    if (!prepare(db, "UPDATE intent SET status=?,flow_id=?,error=?,recoveries=recoveries+?,updated_ms=? WHERE intent_id=?",
                 stmt))
        return "db_error";
    bindText(stmt.get(), 1, status);
    bindText(stmt.get(), 2, flowId);
    bindText(stmt.get(), 3, errorText);
    sqlite3_bind_int(stmt.get(), 4, incrementRecoveries ? 1 : 0);
    bindInt64(stmt.get(), 5, nowMs);
    bindText(stmt.get(), 6, intentId);
    if (sqlite3_step(stmt.get()) != SQLITE_DONE)
        return sqlite3_errmsg(db);
    return {};
}

bool verifyRecoveredFlow(const IntentRow& intent, const std::string& flowId,
                         const takt::sdk::HttpResult& detail, std::string& error)
{
    if (!detail.ok || detail.status != 200) {
        error = "flow_detail_unavailable";
        return false;
    }
    rapidjson::Document doc;
    doc.Parse(detail.body.c_str(), detail.body.size());
    if (doc.HasParseError() || !doc.IsObject()) {
        error = "invalid_flow_detail";
        return false;
    }
    auto flowIt = doc.FindMember("flow");
    if (flowIt == doc.MemberEnd() || !flowIt->value.IsObject()) {
        error = "invalid_flow_detail";
        return false;
    }
    auto specIt = flowIt->value.FindMember("spec");
    if (specIt == flowIt->value.MemberEnd() || !specIt->value.IsObject()) {
        error = "invalid_flow_detail";
        return false;
    }
    auto nameIt = specIt->value.FindMember("name");
    if (nameIt == specIt->value.MemberEnd() || !nameIt->value.IsString()
        || std::string(nameIt->value.GetString(), nameIt->value.GetStringLength())
            != intent.flowName) {
        error = "idempotency_key_conflict";
        return false;
    }
    auto nodesIt = specIt->value.FindMember("nodes");
    if (nodesIt == specIt->value.MemberEnd() || !nodesIt->value.IsArray()) {
        error = "invalid_flow_detail";
        return false;
    }
    std::map<std::string, std::string> expected;
    for (const auto& node : intent.nodes)
        expected[node.nodeId] = "artifact://" + node.inputKey;
    if (nodesIt->value.Size() != expected.size()) {
        error = "idempotency_key_conflict";
        return false;
    }
    for (const auto& value : nodesIt->value.GetArray()) {
        if (!value.IsObject())
            return error = "invalid_flow_detail", false;
        auto idIt = value.FindMember("id");
        auto uriIt = value.FindMember("input_uri");
        if (idIt == value.MemberEnd() || !idIt->value.IsString()
            || uriIt == value.MemberEnd() || !uriIt->value.IsString())
            return error = "invalid_flow_detail", false;
        const std::string id = std::string(idIt->value.GetString(), idIt->value.GetStringLength());
        const std::string uri = std::string(uriIt->value.GetString(), uriIt->value.GetStringLength());
        auto found = expected.find(id);
        if (found == expected.end() || found->second != uri) {
            error = "idempotency_key_conflict";
            return false;
        }
    }
    auto jobsIt = doc.FindMember("jobs");
    if (jobsIt != doc.MemberEnd() && jobsIt->value.IsArray()) {
        for (const auto& job : jobsIt->value.GetArray()) {
            if (!job.IsObject())
                continue;
            auto modelIt = job.FindMember("model");
            auto runtimeIt = job.FindMember("runtime");
            if (modelIt != job.MemberEnd() && modelIt->value.IsString()) {
                const std::string model(modelIt->value.GetString(), modelIt->value.GetStringLength());
                if (model != intent.config.model) {
                    error = "idempotency_key_conflict";
                    return false;
                }
            }
            if (runtimeIt != job.MemberEnd() && runtimeIt->value.IsString()) {
                const std::string runtime(runtimeIt->value.GetString(), runtimeIt->value.GetStringLength());
                if (runtime != intent.config.runtime) {
                    error = "idempotency_key_conflict";
                    return false;
                }
            }
        }
    }
    (void)flowId;
    return true;
}

} // namespace

namespace {

std::string actionForRole(const std::string& role)
{
    if (role == "reviewer")
        return "review";
    if (role == "reviewer_proposer")
        return "review";
    if (role == "proposer")
        return "propose";
    return "execute";
}

void recordIntentBlock(sqlite3* db, const std::string& intentId,
                       const std::string& reason, const std::string& detail,
                       const std::string& nodeId, const std::string& memberId,
                       const std::string& assignmentId,
                       const std::string& responsibleMember,
                       const std::string& responsibleAssignment,
                       const std::string& nextAction, int64_t nowMs)
{
    Stmt block;
    if (prepare(db, "INSERT INTO intent_block(intent_id,reason,detail,node_id,member_id,assignment_id,responsible_member_id,responsible_assignment_id,next_action,created_ms) VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(intent_id) DO UPDATE SET reason=excluded.reason,detail=excluded.detail,node_id=excluded.node_id,member_id=excluded.member_id,assignment_id=excluded.assignment_id,responsible_member_id=excluded.responsible_member_id,responsible_assignment_id=excluded.responsible_assignment_id,next_action=excluded.next_action,created_ms=excluded.created_ms",
                block)) {
        bindText(block.get(), 1, intentId);
        bindText(block.get(), 2, reason);
        bindText(block.get(), 3, detail);
        bindText(block.get(), 4, nodeId);
        bindText(block.get(), 5, memberId);
        bindText(block.get(), 6, assignmentId);
        bindText(block.get(), 7, responsibleMember);
        bindText(block.get(), 8, responsibleAssignment);
        bindText(block.get(), 9, nextAction);
        bindInt64(block.get(), 10, nowMs);
        sqlite3_step(block.get());
    }
    Stmt update;
    if (prepare(db, "UPDATE intent SET status='send_blocked',error=?,updated_ms=? WHERE intent_id=?",
                update)) {
        bindText(update.get(), 1, reason);
        bindInt64(update.get(), 2, nowMs);
        bindText(update.get(), 3, intentId);
        sqlite3_step(update.get());
    }
}

void clearIntentBlock(sqlite3* db, const std::string& intentId)
{
    Stmt clear;
    if (prepare(db, "DELETE FROM intent_block WHERE intent_id=?", clear)) {
        bindText(clear.get(), 1, intentId);
        sqlite3_step(clear.get());
    }
}

// Shared pre-send validation for both initial submission and the recover path
// that is about to create a new flow. Read-only lookups of already accepted
// flows deliberately do not call this check.
std::string validateIntentForSend(sqlite3* db, AppStore& app,
                                  const IntentRow& intent, int64_t nowMs)
{
    Stmt work;
    if (!prepare(db, "SELECT current_version,adopted_version,owner_member_id,owner_assignment_id FROM work WHERE id=?", work))
        return errorJson("db_error", "cannot read work");
    bindText(work.get(), 1, intent.workId);
    if (sqlite3_step(work.get()) != SQLITE_ROW)
        return errorJson("work_not_found", intent.workId);
    const int currentVersion = static_cast<int>(colInt64(work.get(), 0));
    const int adoptedVersion = static_cast<int>(colInt64(work.get(), 1));
    const std::string ownerMember = colText(work.get(), 2);
    const std::string ownerAssignment = colText(work.get(), 3);
    work = Stmt();

    Stmt version;
    if (!prepare(db, "SELECT state FROM work_version WHERE work_id=? AND version=?", version))
        return errorJson("db_error", "cannot read work version");
    bindText(version.get(), 1, intent.workId);
    bindInt64(version.get(), 2, intent.workVersion);
    if (sqlite3_step(version.get()) != SQLITE_ROW)
        return errorJson("work_version_not_found");
    const std::string versionState = colText(version.get(), 0);
    version = Stmt();

    auto denied = [&](const std::string& reason, const std::string& detail,
                      const std::string& nodeId, const std::string& memberId,
                      const std::string& assignmentId,
                      const std::string& nextAction) {
        recordIntentBlock(db, intent.intentId, reason, detail, nodeId, memberId,
                          assignmentId, ownerMember, ownerAssignment, nextAction,
                          nowMs);
        return "{\"ok\":false,\"reason\":" + q(reason)
            + ",\"stage\":\"send_precheck\",\"intent_id\":" + q(intent.intentId)
            + ",\"work_id\":" + q(intent.workId)
            + ",\"version\":" + std::to_string(intent.workVersion)
            + ",\"node_id\":" + q(nodeId)
            + ",\"member_id\":" + q(memberId)
            + ",\"assignment_id\":" + q(assignmentId)
            + ",\"detail\":" + q(detail)
            + ",\"responsible_member_id\":" + q(ownerMember)
            + ",\"responsible_assignment_id\":" + q(ownerAssignment)
            + ",\"next_action\":" + q(nextAction) + "}";
    };

    if (adoptedVersion >= intent.workVersion || versionState == "adopted") {
        return denied("work_already_adopted",
                      "work version is already adopted; create a new version for new material",
                      "", "", "",
                      "owner " + ownerMember + "/" + ownerAssignment
                          + " creates a new work version for new execution");
    }
    if (currentVersion != intent.workVersion || versionState == "superseded") {
        return denied("stale_work_version",
                      "intent targets a non-current work version",
                      "", "", "",
                      "use a new intent for work version " + std::to_string(currentVersion));
    }

    for (const auto& node : intent.nodes) {
        Stmt nodeRow;
        if (!prepare(db, "SELECT role,member_id,assignment_id,config_id FROM work_node WHERE work_id=? AND node_id=?",
                     nodeRow))
            return errorJson("db_error", "cannot read work node");
        bindText(nodeRow.get(), 1, intent.workId);
        bindText(nodeRow.get(), 2, node.nodeId);
        if (sqlite3_step(nodeRow.get()) != SQLITE_ROW) {
            return denied("node_binding_changed", "node missing from work",
                          node.nodeId, node.memberId, node.assignmentId,
                          "owner " + ownerMember + "/" + ownerAssignment
                              + " reviews work node mapping");
        }
        const std::string role = colText(nodeRow.get(), 0);
        const std::string memberId = colText(nodeRow.get(), 1);
        const std::string assignmentId = colText(nodeRow.get(), 2);
        const std::string configId = colText(nodeRow.get(), 3);
        nodeRow = Stmt();
        if (role != node.role || memberId != node.memberId
            || assignmentId != node.assignmentId || configId != node.configId) {
            return denied("node_binding_changed",
                          "work node binding changed after intent preparation",
                          node.nodeId, node.memberId, node.assignmentId,
                          "owner " + ownerMember + "/" + ownerAssignment
                              + " reviews work node mapping");
        }
        Stmt sealed;
        if (!prepare(db, "SELECT contribution_id FROM contribution WHERE work_id=? AND work_version=? AND node_id=? AND sealed=1",
                     sealed))
            return errorJson("db_error", "cannot read sealed contribution");
        bindText(sealed.get(), 1, intent.workId);
        bindInt64(sealed.get(), 2, intent.workVersion);
        bindText(sealed.get(), 3, node.nodeId);
        if (sqlite3_step(sealed.get()) == SQLITE_ROW) {
            return denied("node_already_sealed",
                          "node already has a sealed contribution; late/late-new execution cannot replace it",
                          node.nodeId, node.memberId, node.assignmentId,
                          "create a new work version for new material");
        }
        const std::string check = app.checkAuthorization(
            node.memberId, node.assignmentId, actionForRole(node.role), nowMs);
        if (check.find("\"ok\":true") == std::string::npos) {
            const std::string reason = jsonReason(check);
            std::string next = "owner " + ownerMember + "/" + ownerAssignment
                + " reappoints or repairs the assignment; no substitute or relabel";
            if (reason == "assignment_expired")
                next = "owner " + ownerMember + "/" + ownerAssignment
                    + " starts a new valid assignment for the required role";
            return denied(reason, "pre-send authorization re-check failed",
                          node.nodeId, node.memberId, node.assignmentId, next);
        }
    }
    return {};
}

} // namespace

std::string AppStore::prepareIntent(const std::string& workId, int version,
                                    const std::string& configId,
                                    const std::vector<std::string>& nodeIds,
                                    const std::string& idempotencyKey,
                                    int64_t nowMs, std::string* error,
                                    const std::string& actorMemberId,
                                    const std::string& actorAssignmentId)
{
    if (workId.empty() || configId.empty() || nodeIds.empty() || idempotencyKey.empty())
        return errorJson("invalid_arguments");
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        exec("ROLLBACK");
        return payload;
    };

    Stmt existing;
    if (!prepare(db_, "SELECT intent_id,work_id,work_version,config_id FROM intent WHERE idempotency_key=?",
                 existing, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(existing.get(), 1, idempotencyKey);
    if (sqlite3_step(existing.get()) == SQLITE_ROW) {
        const std::string existingId = colText(existing.get(), 0);
        const std::string existingWork = colText(existing.get(), 1);
        const int existingVersion = static_cast<int>(colInt64(existing.get(), 2));
        const std::string existingConfig = colText(existing.get(), 3);
        existing = Stmt();
        Stmt existingNodes;
        if (!prepare(db_, "SELECT node_id FROM intent_node WHERE intent_id=? ORDER BY node_id", existingNodes, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(existingNodes.get(), 1, existingId);
        std::vector<std::string> stored;
        while (sqlite3_step(existingNodes.get()) == SQLITE_ROW)
            stored.push_back(colText(existingNodes.get(), 0));
        std::vector<std::string> requested = nodeIds;
        std::sort(stored.begin(), stored.end());
        std::sort(requested.begin(), requested.end());
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        if (existingWork == workId && existingVersion == version
            && existingConfig == configId && stored == requested) {
            return "{\"ok\":true,\"duplicate\":true,\"intent_id\":" + q(existingId)
                + ",\"work_id\":" + q(workId) + ",\"version\":" + std::to_string(version)
                + ",\"config_id\":" + q(configId) + "}";
        }
        return errorJson("idempotency_key_conflict");
    }
    existing = Stmt();

    Stmt cfg;
    if (!prepare(db_, "SELECT 1 FROM config WHERE id=?", cfg, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(cfg.get(), 1, configId);
    if (sqlite3_step(cfg.get()) != SQLITE_ROW)
        return rollback(errorJson("config_not_found", configId));
    cfg = Stmt();

    Stmt work;
    if (!prepare(db_, "SELECT current_version,adopted_version FROM work WHERE id=?", work, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(work.get(), 1, workId);
    if (sqlite3_step(work.get()) != SQLITE_ROW)
        return rollback(errorJson("work_not_found", workId));
    const int currentVersion = static_cast<int>(colInt64(work.get(), 0));
    const int adoptedVersion = static_cast<int>(colInt64(work.get(), 1));
    work = Stmt();
    if (adoptedVersion >= version && adoptedVersion > 0) {
        return rollback("{\"ok\":false,\"reason\":\"work_already_adopted\","
            "\"work_id\":" + q(workId) + ",\"version\":" + std::to_string(version) + "}");
    }
    if (version != currentVersion)
        return rollback(errorJson("stale_work_version"));

    Stmt versionStmt;
    if (!prepare(db_, "SELECT input_json,state FROM work_version WHERE work_id=? AND version=?", versionStmt, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(versionStmt.get(), 1, workId);
    bindInt64(versionStmt.get(), 2, version);
    if (sqlite3_step(versionStmt.get()) != SQLITE_ROW)
        return rollback(errorJson("work_version_not_found"));
    const std::string workInput = colText(versionStmt.get(), 0);
    const std::string versionState = colText(versionStmt.get(), 1);
    versionStmt = Stmt();
    if (versionState == "adopted") {
        return rollback("{\"ok\":false,\"reason\":\"work_already_adopted\","
            "\"work_id\":" + q(workId) + ",\"version\":" + std::to_string(version) + "}");
    }

    struct Selected {
        std::string nodeId;
        std::string role;
        std::string memberId;
        std::string assignmentId;
        std::string configId;
        std::string inputKey;
        std::string inputSha;
    };
    std::vector<Selected> selected;
    std::set<std::string> seen;
    for (const std::string& nodeId : nodeIds) {
        if (nodeId.empty() || !seen.insert(nodeId).second)
            return rollback(errorJson("invalid_arguments", "duplicate/empty node"));
        Stmt node;
        if (!prepare(db_, "SELECT role,member_id,assignment_id,config_id FROM work_node WHERE work_id=? AND node_id=?",
                     node, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(node.get(), 1, workId);
        bindText(node.get(), 2, nodeId);
        if (sqlite3_step(node.get()) != SQLITE_ROW)
            return rollback(errorJson("node_not_found", nodeId));
        Selected item;
        item.nodeId = nodeId;
        item.role = colText(node.get(), 0);
        item.memberId = colText(node.get(), 1);
        item.assignmentId = colText(node.get(), 2);
        item.configId = colText(node.get(), 3);
        node = Stmt();
        if (item.configId != configId)
            return rollback(errorJson("config_mismatch", nodeId));
        {
            Stmt sealed;
            if (!prepare(db_, "SELECT contribution_id FROM contribution WHERE work_id=? AND work_version=? AND node_id=? AND sealed=1",
                         sealed, error))
                return rollback(errorJson("db_error", error ? *error : "prepare failed"));
            bindText(sealed.get(), 1, workId);
            bindInt64(sealed.get(), 2, version);
            bindText(sealed.get(), 3, nodeId);
            if (sqlite3_step(sealed.get()) == SQLITE_ROW) {
                return rollback("{\"ok\":false,\"reason\":\"node_already_sealed\","
                    "\"node_id\":" + q(nodeId) + ",\"work_id\":" + q(workId)
                    + ",\"version\":" + std::to_string(version) + "}");
            }
        }
        if (!actorMemberId.empty() || !actorAssignmentId.empty()) {
            if (actorMemberId != item.memberId || actorAssignmentId != item.assignmentId) {
                return rollback("{\"ok\":false,\"reason\":\"identity_or_assignment_mismatch\","
                    "\"node_id\":" + q(nodeId) + ",\"actor_member_id\":" + q(actorMemberId)
                    + ",\"actor_assignment_id\":" + q(actorAssignmentId)
                    + ",\"node_member_id\":" + q(item.memberId)
                    + ",\"node_assignment_id\":" + q(item.assignmentId) + "}");
            }
        }
        std::string action = "execute";
        if (item.role == "reviewer")
            action = "review";
        else if (item.role == "reviewer_proposer")
            action = "review";
        else if (item.role == "proposer")
            action = "propose";
        const std::string check = checkAuthorization(item.memberId, item.assignmentId, action, nowMs);
        if (check.find("\"ok\":true") == std::string::npos) {
            return rollback("{\"ok\":false,\"reason\":\"node_assignment_invalid\","
                "\"node_id\":" + q(nodeId) + ",\"assignment_reason\":"
                + q(jsonReason(check)) + ",\"check\":" + check + "}");
        }
        if (item.role == "reviewer" || item.role == "reviewer_proposer"
            || item.role == "proposer") {
            Stmt participation;
            if (!prepare(db_, "SELECT role,node_id FROM participation WHERE work_id=? AND member_id=?",
                         participation, error))
                return rollback(errorJson("db_error", error ? *error : "prepare failed"));
            bindText(participation.get(), 1, workId);
            bindText(participation.get(), 2, item.memberId);
            if (sqlite3_step(participation.get()) == SQLITE_ROW) {
                return rollback("{\"ok\":false,\"reason\":\"conflict_of_interest\","
                    "\"node_id\":" + q(nodeId) + ",\"member_id\":" + q(item.memberId)
                    + ",\"assignment_id\":" + q(item.assignmentId)
                    + ",\"existing_role\":" + q(colText(participation.get(), 0))
                    + ",\"existing_node_id\":" + q(colText(participation.get(), 1)) + "}");
            }
        }
        item.inputKey = "continuity/" + workId + "/v" + std::to_string(version)
            + "/" + nodeId + "/input.json";
        const std::string content = canonicalInputText(workId, version, nodeId,
                                                        item.role, workInput);
        item.inputSha = sha256Hex(content);
        selected.push_back(item);
    }

    const std::string keyHash = sha256Hex(idempotencyKey);
    const std::string intentId = "intent-" + keyHash.substr(0, 24);
    const std::string flowName = "continuity-" + workId + "-v"
        + std::to_string(version) + "-" + keyHash.substr(0, 12);

    Stmt ins;
    if (!prepare(db_, "INSERT INTO intent(intent_id,work_id,work_version,config_id,idempotency_key,flow_name,status,flow_id,error,recoveries,created_ms,updated_ms) VALUES(?,?,?,?,?,?,'prepared','','',0,?,?)",
                 ins, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(ins.get(), 1, intentId);
    bindText(ins.get(), 2, workId);
    bindInt64(ins.get(), 3, version);
    bindText(ins.get(), 4, configId);
    bindText(ins.get(), 5, idempotencyKey);
    bindText(ins.get(), 6, flowName);
    bindInt64(ins.get(), 7, nowMs);
    bindInt64(ins.get(), 8, nowMs);
    if (sqlite3_step(ins.get()) != SQLITE_DONE)
        return rollback(errorJson("intent_exists", sqlite3_errmsg(db_)));
    ins = Stmt();
    for (const auto& item : selected) {
        Stmt nodeIns;
        if (!prepare(db_, "INSERT INTO intent_node(intent_id,node_id,role,member_id,assignment_id,config_id,input_key,input_sha256) VALUES(?,?,?,?,?,?,?,?)",
                     nodeIns, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(nodeIns.get(), 1, intentId);
        bindText(nodeIns.get(), 2, item.nodeId);
        bindText(nodeIns.get(), 3, item.role);
        bindText(nodeIns.get(), 4, item.memberId);
        bindText(nodeIns.get(), 5, item.assignmentId);
        bindText(nodeIns.get(), 6, item.configId);
        bindText(nodeIns.get(), 7, item.inputKey);
        bindText(nodeIns.get(), 8, item.inputSha);
        if (sqlite3_step(nodeIns.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        Stmt participant;
        if (!prepare(db_, "INSERT OR IGNORE INTO participation(work_id,member_id,assignment_id,node_id,role,first_ms) VALUES(?,?,?,?,?,?)",
                     participant, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(participant.get(), 1, workId);
        bindText(participant.get(), 2, item.memberId);
        bindText(participant.get(), 3, item.assignmentId);
        bindText(participant.get(), 4, item.nodeId);
        bindText(participant.get(), 5, item.role);
        bindInt64(participant.get(), 6, nowMs);
        if (sqlite3_step(participant.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    }
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return "{\"ok\":true,\"duplicate\":false,\"intent_id\":" + q(intentId)
        + ",\"work_id\":" + q(workId) + ",\"version\":" + std::to_string(version)
        + ",\"config_id\":" + q(configId) + ",\"flow_name\":" + q(flowName)
        + ",\"nodes\":" + listJson(nodeIds) + "}";
}

std::string AppStore::submitIntent(const std::string& intentId,
                                   const std::string& host, std::uint16_t port,
                                   int64_t nowMs, bool persistFlowId,
                                   std::string* error)
{
    IntentRow intent;
    std::string loadError;
    if (!loadIntent(db_, intentId, intent, &loadError)) {
        setError(error, loadError);
        return errorJson(loadError.empty() ? "intent_not_found" : loadError);
    }
    if (!intent.flowId.empty()) {
        return "{\"ok\":true,\"already_submitted\":true,\"intent_id\":" + q(intentId)
            + ",\"flow_id\":" + q(intent.flowId) + "}";
    }
    const std::string precheck = validateIntentForSend(db_, *this, intent, nowMs);
    if (!precheck.empty()) {
        setError(error, precheck);
        return precheck;
    }
    takt::sdk::Client client(makeClientConfig(intent.config, host, port));
    std::string uploadError;
    if (!uploadInputs(db_, client, intent, uploadError)) {
        if (persistFlowId)
            updateIntentFlow(db_, intentId, "error", "", uploadError, false, nowMs);
        setError(error, uploadError);
        return errorJson("input_upload_failed", uploadError);
    }
    const std::string finalPrecheck = validateIntentForSend(db_, *this, intent, nowMs);
    if (!finalPrecheck.empty()) {
        setError(error, finalPrecheck);
        return finalPrecheck;
    }
    const takt::sdk::FlowSpec spec = buildFlowSpec(intent);
    const takt::sdk::FlowResult result = client.submitFlow(spec, intent.idempotencyKey);
    if (!result.ok || result.flowId.empty()) {
        const std::string reason = result.rejected ? "submit_rejected"
            : (result.unconfirmed ? "submit_unconfirmed" : "submit_failed");
        const std::string errorText = result.error.empty() ? reason : result.error;
        if (persistFlowId)
            updateIntentFlow(db_, intentId, result.unconfirmed ? "submit_unconfirmed" : "submit_error",
                             "", errorText, false, nowMs);
        setError(error, errorText);
        return "{\"ok\":false,\"reason\":" + q(reason)
            + ",\"intent_id\":" + q(intentId)
            + ",\"http_status\":" + std::to_string(result.httpStatus)
            + ",\"error\":" + q(errorText) + "}";
    }
    if (!persistFlowId) {
        clearIntentBlock(db_, intentId);
        // Controller accepted the flow, but the caller crashed before the
        // application recorded the flow id. Do not write it here: recovery
        // must go through the same real idempotency key in a new process.
        return "{\"ok\":true,\"intent_id\":" + q(intentId)
            + ",\"controller_accepted\":true,\"persisted\":false}";
    }
    clearIntentBlock(db_, intentId);
    const std::string updateError = updateIntentFlow(
        db_, intentId, "submitted", result.flowId, "", false, nowMs);
    if (!updateError.empty()) {
        setError(error, updateError);
        return errorJson("db_error", updateError);
    }
    return "{\"ok\":true,\"intent_id\":" + q(intentId)
        + ",\"controller_accepted\":true,\"persisted\":true,\"flow_id\":"
        + q(result.flowId) + "}";
}

std::string AppStore::recoverIntent(const std::string& intentId,
                                    const std::string& host, std::uint16_t port,
                                    int64_t nowMs, std::string* error)
{
    IntentRow intent;
    std::string loadError;
    if (!loadIntent(db_, intentId, intent, &loadError)) {
        setError(error, loadError);
        return errorJson(loadError.empty() ? "intent_not_found" : loadError);
    }
    takt::sdk::Client client(makeClientConfig(intent.config, host, port));
    if (!intent.flowId.empty()) {
        const auto detail = client.get("/v1/flows/" + intent.flowId);
        if (!detail.ok || detail.status != 200) {
            const std::string text = "recorded_flow_not_found";
            setError(error, text);
            return "{\"ok\":false,\"reason\":" + q(text)
                + ",\"intent_id\":" + q(intentId)
                + ",\"flow_id\":" + q(intent.flowId) + "}";
        }
        const std::string updateError = updateIntentFlow(
            db_, intentId, intent.status, intent.flowId, "", true, nowMs);
        if (!updateError.empty())
            return errorJson("db_error", updateError);
        return "{\"ok\":true,\"intent_id\":" + q(intentId)
            + ",\"recovered_by_query\":true,\"recovered_by_lookup\":false"
            + ",\"query_first\":false,\"flow_id\":" + q(intent.flowId)
            + ",\"recoveries\":" + std::to_string(intent.recoveries + 1) + "}";
    }

    const takt::sdk::FlowResult found = client.lookup(intent.idempotencyKey);
    if (found.ok && !found.flowId.empty()) {
        const auto detail = client.get("/v1/flows/" + found.flowId);
        std::string verifyError;
        if (!verifyRecoveredFlow(intent, found.flowId, detail, verifyError)) {
            setError(error, verifyError);
            return "{\"ok\":false,\"reason\":" + q(verifyError)
                + ",\"intent_id\":" + q(intentId)
                + ",\"found_flow_id\":" + q(found.flowId) + "}";
        }
        clearIntentBlock(db_, intentId);
        const std::string updateError = updateIntentFlow(
            db_, intentId, "submitted", found.flowId, "", true, nowMs);
        if (!updateError.empty())
            return errorJson("db_error", updateError);
        return "{\"ok\":true,\"intent_id\":" + q(intentId)
            + ",\"recovered_by_query\":false,\"recovered_by_lookup\":true"
            + ",\"query_first\":true,\"flow_id\":" + q(found.flowId)
            + ",\"recoveries\":" + std::to_string(intent.recoveries + 1) + "}";
    }
    const bool keyNotFound = found.error.find("HTTP 404") != std::string::npos
        || found.error.find("not found") != std::string::npos;
    if (!keyNotFound) {
        const std::string text = found.error.empty() ? "lookup_unconfirmed" : found.error;
        const std::string updateError = updateIntentFlow(
            db_, intentId, "lookup_unconfirmed", "", text, true, nowMs);
        (void)updateError;
        setError(error, text);
        return "{\"ok\":false,\"reason\":\"lookup_unconfirmed\",\"intent_id\":"
            + q(intentId) + ",\"error\":" + q(text) + "}";
    }

    const std::string precheck = validateIntentForSend(db_, *this, intent, nowMs);
    if (!precheck.empty()) {
        setError(error, precheck);
        return precheck;
    }
    std::string uploadError;
    if (!uploadInputs(db_, client, intent, uploadError)) {
        updateIntentFlow(db_, intentId, "error", "", uploadError, true, nowMs);
        setError(error, uploadError);
        return errorJson("input_upload_failed", uploadError);
    }
    const std::string finalPrecheck = validateIntentForSend(db_, *this, intent, nowMs);
    if (!finalPrecheck.empty()) {
        setError(error, finalPrecheck);
        return finalPrecheck;
    }
    const takt::sdk::FlowSpec spec = buildFlowSpec(intent);
    const takt::sdk::FlowResult submitted = client.submitFlow(spec, intent.idempotencyKey);
    if (!submitted.ok || submitted.flowId.empty()) {
        const std::string reason = submitted.rejected ? "submit_rejected"
            : (submitted.unconfirmed ? "submit_unconfirmed" : "submit_failed");
        const std::string errorText = submitted.error.empty() ? reason : submitted.error;
        updateIntentFlow(db_, intentId, submitted.unconfirmed ? "submit_unconfirmed" : "submit_error",
                         "", errorText, true, nowMs);
        setError(error, errorText);
        return "{\"ok\":false,\"reason\":" + q(reason)
            + ",\"intent_id\":" + q(intentId) + ",\"error\":" + q(errorText) + "}";
    }
    clearIntentBlock(db_, intentId);
    const std::string updateError = updateIntentFlow(
        db_, intentId, "submitted", submitted.flowId, "", true, nowMs);
    if (!updateError.empty())
        return errorJson("db_error", updateError);
    return "{\"ok\":true,\"intent_id\":" + q(intentId)
        + ",\"recovered_by_query\":false,\"recovered_by_lookup\":false"
        + ",\"query_first\":true,\"submitted_after_lookup\":true"
        + ",\"flow_id\":" + q(submitted.flowId)
        + ",\"recoveries\":" + std::to_string(intent.recoveries + 1) + "}";
}

std::string AppStore::waitFlow(const std::string& intentId,
                               const std::string& host, std::uint16_t port,
                               int timeoutSeconds, std::string* error)
{
    IntentRow intent;
    std::string loadError;
    if (!loadIntent(db_, intentId, intent, &loadError)) {
        setError(error, loadError);
        return errorJson(loadError.empty() ? "intent_not_found" : loadError);
    }
    if (intent.flowId.empty()) {
        setError(error, "flow_id_not_recorded");
        return errorJson("flow_id_not_recorded");
    }
    takt::sdk::ClientConfig cfg = makeClientConfig(intent.config, host, port);
    if (timeoutSeconds > 0)
        cfg.flowTimeoutSeconds = timeoutSeconds;
    takt::sdk::Client client(cfg);
    const takt::sdk::FlowResult result = client.wait(intent.flowId);
    if (!result.ok) {
        setError(error, result.error);
        return "{\"ok\":false,\"reason\":\"flow_wait_failed\",\"flow_id\":"
            + q(intent.flowId) + ",\"status\":" + q(result.status)
            + ",\"error\":" + q(result.error) + "}";
    }
    return "{\"ok\":true,\"flow_id\":" + q(intent.flowId)
        + ",\"status\":" + q(result.status) + "}";
}

std::string AppStore::syncIntent(const std::string& intentId,
                                 const std::string& host, std::uint16_t port,
                                 int64_t nowMs, std::string* error)
{
    IntentRow intent;
    std::string loadError;
    if (!loadIntent(db_, intentId, intent, &loadError)) {
        setError(error, loadError);
        return errorJson(loadError.empty() ? "intent_not_found" : loadError);
    }
    if (intent.flowId.empty()) {
        setError(error, "flow_id_not_recorded");
        return errorJson("flow_id_not_recorded");
    }
    takt::sdk::Client client(makeClientConfig(intent.config, host, port));
    const auto detail = client.get("/v1/flows/" + intent.flowId);
    if (!detail.ok || detail.status != 200) {
        setError(error, "flow_detail_unavailable");
        return errorJson("flow_detail_unavailable");
    }
    rapidjson::Document doc;
    doc.Parse(detail.body.c_str(), detail.body.size());
    if (doc.HasParseError() || !doc.IsObject()) {
        setError(error, "invalid_flow_detail");
        return errorJson("invalid_flow_detail");
    }
    const auto usage = client.flowUsage(intent.flowId);
    if (!usage.ok) {
        setError(error, usage.error);
        return errorJson("usage_query_failed", usage.error);
    }
    const auto flowIt = doc.FindMember("flow");
    std::string flowStatus = "unknown";
    if (flowIt != doc.MemberEnd() && flowIt->value.IsObject()) {
        auto statusIt = flowIt->value.FindMember("status");
        if (statusIt != flowIt->value.MemberEnd() && statusIt->value.IsString())
            flowStatus = std::string(statusIt->value.GetString(), statusIt->value.GetStringLength());
    }

    std::map<std::string, IntentNodeRow> nodeMap;
    for (const auto& node : intent.nodes)
        nodeMap[node.nodeId] = node;

    // Read the raw R4 usage detail for each attempt. The SDK attempt summary
    // intentionally exposes dispatch/config model; the app ledger must keep
    // the observed effective usage model and currency separately.
    struct RawUsage {
        std::string model;
        std::string currency;
        int conflicts = 0;
    };
    std::map<std::string, RawUsage> rawUsage;
    rapidjson::Document usageDoc;
    usageDoc.Parse(usage.body.c_str(), usage.body.size());
    if (!usageDoc.HasParseError() && usageDoc.IsObject()) {
        auto attemptsIt = usageDoc.FindMember("attempts");
        if (attemptsIt != usageDoc.MemberEnd() && attemptsIt->value.IsArray()) {
            for (const auto& item : attemptsIt->value.GetArray()) {
                if (!item.IsObject())
                    continue;
                auto jobIt = item.FindMember("job_id");
                auto leaseIt = item.FindMember("lease_id");
                if (jobIt == item.MemberEnd() || !jobIt->value.IsString()
                    || leaseIt == item.MemberEnd() || !leaseIt->value.IsString())
                    continue;
                RawUsage info;
                auto usageIt = item.FindMember("usage");
                if (usageIt != item.MemberEnd() && usageIt->value.IsObject()) {
                    auto modelIt = usageIt->value.FindMember("model");
                    if (modelIt != usageIt->value.MemberEnd() && modelIt->value.IsString())
                        info.model = std::string(modelIt->value.GetString(),
                                                 modelIt->value.GetStringLength());
                    auto cur = usageIt->value.FindMember("currency");
                    if (cur != usageIt->value.MemberEnd() && cur->value.IsString())
                        info.currency = std::string(cur->value.GetString(),
                                                    cur->value.GetStringLength());
                }
                if (info.currency.empty()) {
                    auto cur = item.FindMember("currency");
                    if (cur != item.MemberEnd() && cur->value.IsString())
                        info.currency = std::string(cur->value.GetString(),
                                                    cur->value.GetStringLength());
                }
                auto conflicts = item.FindMember("conflicts");
                if (conflicts != item.MemberEnd() && conflicts->value.IsArray())
                    info.conflicts = static_cast<int>(conflicts->value.Size());
                rawUsage[std::string(jobIt->value.GetString(), jobIt->value.GetStringLength())
                    + "|" + std::string(leaseIt->value.GetString(), leaseIt->value.GetStringLength())] = info;
            }
        }
    }

    // Fetch all result artifacts before opening the short local write
    // transaction, so an artifact endpoint stall cannot hold the application
    // write lock and block a concurrent revocation/adoption.
    struct PendingContribution {
        std::string nodeId;
        std::string role;
        std::string memberId;
        std::string assignmentId;
        std::string configId;
        std::string jobId;
        std::string leaseId;
        std::string resultUri;
        std::string actualHash;
        std::string body;
    };
    std::vector<PendingContribution> pendingContributions;
    auto jobsIt = doc.FindMember("jobs");
    if (jobsIt != doc.MemberEnd() && jobsIt->value.IsArray()) {
        for (const auto& job : jobsIt->value.GetArray()) {
            if (!job.IsObject())
                continue;
            auto nodeItMember = job.FindMember("node_id");
            auto jobIdMember = job.FindMember("id");
            if (nodeItMember == job.MemberEnd() || !nodeItMember->value.IsString()
                || jobIdMember == job.MemberEnd() || !jobIdMember->value.IsString())
                continue;
            const std::string nodeId(nodeItMember->value.GetString(), nodeItMember->value.GetStringLength());
            const std::string jobId(jobIdMember->value.GetString(), jobIdMember->value.GetStringLength());
            auto nodeIt = nodeMap.find(nodeId);
            if (nodeIt == nodeMap.end())
                continue;
            auto statusIt = job.FindMember("status");
            const std::string jobStatus = (statusIt != job.MemberEnd() && statusIt->value.IsString())
                ? std::string(statusIt->value.GetString(), statusIt->value.GetStringLength()) : "";
            if (jobStatus != "succeeded")
                continue;
            auto uriIt = job.FindMember("result_uri");
            if (uriIt == job.MemberEnd() || !uriIt->value.IsString())
                continue;
            const std::string resultUri(uriIt->value.GetString(), uriIt->value.GetStringLength());
            const std::string key = takt::sdk::Client::artifactKey(resultUri);
            if (key.empty()) {
                setError(error, "invalid_result_artifact_uri");
                return errorJson("invalid_result_artifact_uri", resultUri);
            }
            const auto artifact = client.getArtifact(key);
            if (!artifact.ok || artifact.status != 200) {
                setError(error, artifact.error);
                return errorJson("result_artifact_unavailable", artifact.error);
            }
            const std::string actualHash = sha256Hex(artifact.body);
            auto expectedHashIt = job.FindMember("result_sha256");
            if (expectedHashIt != job.MemberEnd() && expectedHashIt->value.IsString()) {
                const std::string expected(expectedHashIt->value.GetString(),
                                           expectedHashIt->value.GetStringLength());
                if (!expected.empty() && expected != actualHash) {
                    setError(error, "result_hash_mismatch");
                    return errorJson("result_hash_mismatch", nodeId);
                }
            }
            std::string leaseId;
            auto completedLease = job.FindMember("completed_lease_id");
            if (completedLease != job.MemberEnd() && completedLease->value.IsString())
                leaseId = std::string(completedLease->value.GetString(), completedLease->value.GetStringLength());
            if (leaseId.empty()) {
                auto leaseIt = job.FindMember("lease_id");
                if (leaseIt != job.MemberEnd() && leaseIt->value.IsString())
                    leaseId = std::string(leaseIt->value.GetString(), leaseIt->value.GetStringLength());
            }
            const IntentNodeRow& node = nodeIt->second;
            PendingContribution pending;
            pending.nodeId = nodeId;
            pending.role = node.role;
            pending.memberId = node.memberId;
            pending.assignmentId = node.assignmentId;
            pending.configId = node.configId;
            pending.jobId = jobId;
            pending.leaseId = leaseId;
            pending.resultUri = resultUri;
            pending.actualHash = actualHash;
            pending.body = artifact.body;
            pendingContributions.push_back(std::move(pending));
        }
    }

    if (!exec("BEGIN IMMEDIATE")) {
        setError(error, "transaction_failed");
        return errorJson("transaction_failed");
    }
    auto rollback = [this](const std::string& payload) {
        exec("ROLLBACK");
        return payload;
    };

    int adoptedVersion = 0;
    std::string versionState;
    {
        Stmt work;
        if (!prepare(db_, "SELECT adopted_version FROM work WHERE id=?", work))
            return rollback(errorJson("db_error", "cannot read work"));
        bindText(work.get(), 1, intent.workId);
        if (sqlite3_step(work.get()) == SQLITE_ROW)
            adoptedVersion = static_cast<int>(colInt64(work.get(), 0));
    }
    {
        Stmt ver;
        if (!prepare(db_, "SELECT state FROM work_version WHERE work_id=? AND version=?", ver))
            return rollback(errorJson("db_error", "cannot read work version"));
        bindText(ver.get(), 1, intent.workId);
        bindInt64(ver.get(), 2, intent.workVersion);
        if (sqlite3_step(ver.get()) == SQLITE_ROW)
            versionState = colText(ver.get(), 0);
    }
    const bool versionAdopted = adoptedVersion >= intent.workVersion
        || versionState == "adopted";

    int attemptsUpserted = 0;
    for (const auto& att : usage.attempts) {
        auto nodeIt = nodeMap.find(att.nodeId);
        if (nodeIt == nodeMap.end()) {
            exec("ROLLBACK");
            setError(error, "attempt_node_not_bound");
            return errorJson("attempt_node_not_bound", att.nodeId);
        }
        const IntentNodeRow& node = nodeIt->second;
        const RawUsage raw = rawUsage.count(att.jobId + "|" + att.leaseId)
            ? rawUsage[att.jobId + "|" + att.leaseId] : RawUsage{};
        const std::string observedModel = raw.model.empty() ? att.model : raw.model;
        const std::string currency = raw.currency.empty() ? "unknown" : raw.currency;
        const int conflicts = std::max(att.conflictCount, raw.conflicts);
        const bool known = (att.usageStatus == "reported" || att.usageStatus == "recorded")
            && att.hasTotal;
        Stmt ins;
        if (!prepare(db_, "INSERT INTO attempt(job_id,lease_id,work_id,work_version,intent_id,node_id,role,member_id,assignment_id,config_id,flow_id,runner_id,runtime,observed_model,state,decision,usage_status,usage_source,usage_event_id,usage_unit,usage_measure,usage_total,usage_known,usage_conflict_count,usage_currency,first_synced_ms) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(job_id,lease_id) DO UPDATE SET runner_id=excluded.runner_id,runtime=excluded.runtime,observed_model=excluded.observed_model,state=excluded.state,decision=excluded.decision,usage_status=excluded.usage_status,usage_source=excluded.usage_source,usage_event_id=excluded.usage_event_id,usage_unit=excluded.usage_unit,usage_measure=excluded.usage_measure,usage_total=excluded.usage_total,usage_known=excluded.usage_known,usage_conflict_count=excluded.usage_conflict_count,usage_currency=excluded.usage_currency",
                     ins)) {
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        }
        bindText(ins.get(), 1, att.jobId);
        bindText(ins.get(), 2, att.leaseId);
        bindText(ins.get(), 3, intent.workId);
        bindInt64(ins.get(), 4, intent.workVersion);
        bindText(ins.get(), 5, intent.intentId);
        bindText(ins.get(), 6, node.nodeId);
        bindText(ins.get(), 7, node.role);
        bindText(ins.get(), 8, node.memberId);
        bindText(ins.get(), 9, node.assignmentId);
        bindText(ins.get(), 10, node.configId);
        bindText(ins.get(), 11, intent.flowId);
        bindText(ins.get(), 12, att.runnerId);
        bindText(ins.get(), 13, att.runtime);
        bindText(ins.get(), 14, observedModel);
        bindText(ins.get(), 15, att.state);
        bindText(ins.get(), 16, att.decision);
        bindText(ins.get(), 17, att.usageStatus);
        bindText(ins.get(), 18, att.source);
        bindText(ins.get(), 19, att.eventId);
        bindText(ins.get(), 20, att.unit);
        bindText(ins.get(), 21, att.measure);
        if (known)
            bindInt64(ins.get(), 22, att.total);
        else
            bindNull(ins.get(), 22);
        sqlite3_bind_int(ins.get(), 23, known ? 1 : 0);
        sqlite3_bind_int(ins.get(), 24, conflicts);
        bindText(ins.get(), 25, currency);
        bindInt64(ins.get(), 26, nowMs);
        if (sqlite3_step(ins.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        ++attemptsUpserted;
    }

    int contributionsUpserted = 0;
    int contributionsPreserved = 0;
    for (const auto& pending : pendingContributions) {
        const std::string contributionId = "contrib-" + intent.workId + "-v"
            + std::to_string(intent.workVersion) + "-" + pending.nodeId;
        std::string existingId, existingIntent, existingFlow, existingJob, existingLease;
        bool existingSealed = false;
        bool exists = false;
        {
            Stmt existing;
            if (!prepare(db_, "SELECT contribution_id,intent_id,flow_id,job_id,lease_id,sealed FROM contribution WHERE work_id=? AND work_version=? AND node_id=?",
                         existing))
                return rollback(errorJson("db_error", "cannot read contribution"));
            bindText(existing.get(), 1, intent.workId);
            bindInt64(existing.get(), 2, intent.workVersion);
            bindText(existing.get(), 3, pending.nodeId);
            if (sqlite3_step(existing.get()) == SQLITE_ROW) {
                exists = true;
                existingId = colText(existing.get(), 0);
                existingIntent = colText(existing.get(), 1);
                existingFlow = colText(existing.get(), 2);
                existingJob = colText(existing.get(), 3);
                existingLease = colText(existing.get(), 4);
                existingSealed = colInt64(existing.get(), 5) != 0;
            }
        }
        if (exists) {
            const bool sameBinding = existingIntent == intent.intentId
                && existingFlow == intent.flowId && existingJob == pending.jobId
                && existingLease == pending.leaseId;
            if (existingSealed || versionAdopted || !sameBinding) {
                ++contributionsPreserved;
                continue;
            }
            Stmt update;
            if (!prepare(db_, "UPDATE contribution SET artifact_uri=?,artifact_sha256=?,judgment_json=?,created_ms=? WHERE contribution_id=? AND sealed=0",
                         update))
                return rollback(errorJson("db_error", "cannot update contribution"));
            bindText(update.get(), 1, pending.resultUri);
            bindText(update.get(), 2, pending.actualHash);
            bindText(update.get(), 3, pending.body);
            bindInt64(update.get(), 4, nowMs);
            bindText(update.get(), 5, existingId);
            if (sqlite3_step(update.get()) != SQLITE_DONE)
                return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
            ++contributionsUpserted;
            continue;
        }
        if (versionAdopted) {
            ++contributionsPreserved;
            continue;
        }
        Stmt contribution;
        if (!prepare(db_, "INSERT INTO contribution(contribution_id,work_id,work_version,node_id,role,member_id,assignment_id,config_id,intent_id,flow_id,job_id,lease_id,artifact_uri,artifact_sha256,judgment_json,sealed,created_ms) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?)",
                     contribution))
            return rollback(errorJson("db_error", "cannot insert contribution"));
        bindText(contribution.get(), 1, contributionId);
        bindText(contribution.get(), 2, intent.workId);
        bindInt64(contribution.get(), 3, intent.workVersion);
        bindText(contribution.get(), 4, pending.nodeId);
        bindText(contribution.get(), 5, pending.role);
        bindText(contribution.get(), 6, pending.memberId);
        bindText(contribution.get(), 7, pending.assignmentId);
        bindText(contribution.get(), 8, pending.configId);
        bindText(contribution.get(), 9, intent.intentId);
        bindText(contribution.get(), 10, intent.flowId);
        bindText(contribution.get(), 11, pending.jobId);
        bindText(contribution.get(), 12, pending.leaseId);
        bindText(contribution.get(), 13, pending.resultUri);
        bindText(contribution.get(), 14, pending.actualHash);
        bindText(contribution.get(), 15, pending.body);
        bindInt64(contribution.get(), 16, nowMs);
        if (sqlite3_step(contribution.get()) != SQLITE_DONE)
            return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
        ++contributionsUpserted;
    }

    std::string newStatus = intent.status;
    if (flowStatus == "succeeded")
        newStatus = "completed";
    else if (flowStatus == "failed" || flowStatus == "canceled")
        newStatus = flowStatus;
    else if (flowStatus == "running" || flowStatus == "queued" || flowStatus == "blocked")
        newStatus = "submitted";
    Stmt statusStmt;
    if (!prepare(db_, "UPDATE intent SET status=?,updated_ms=? WHERE intent_id=?", statusStmt))
        return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    bindText(statusStmt.get(), 1, newStatus);
    bindInt64(statusStmt.get(), 2, nowMs);
    bindText(statusStmt.get(), 3, intentId);
    if (sqlite3_step(statusStmt.get()) != SQLITE_DONE)
        return rollback(errorJson("db_error", sqlite3_errmsg(db_)));
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return "{\"ok\":true,\"intent_id\":" + q(intentId)
        + ",\"flow_id\":" + q(intent.flowId)
        + ",\"flow_status\":" + q(flowStatus)
        + ",\"attempts\":" + std::to_string(attemptsUpserted)
        + ",\"contributions\":" + std::to_string(contributionsUpserted)
        + ",\"contributions_preserved\":" + std::to_string(contributionsPreserved)
        + ",\"usage_complete\":" + (usage.complete ? "true" : "false")
        + ",\"missing_attempts\":" + std::to_string(usage.missingAttempts) + "}";
}

std::string AppStore::sealDecision(const std::string& workId, int version,
                                   const std::string& decisionId,
                                   const std::string& proposerMemberId,
                                   const std::string& proposerAssignmentId,
                                   const std::string& verdictJson,
                                   const std::vector<std::string>& contributionIds,
                                   int64_t nowMs, std::string* error)
{
    if (workId.empty() || decisionId.empty() || contributionIds.empty())
        return errorJson("invalid_arguments");
    rapidjson::Document verdictDoc;
    verdictDoc.Parse(verdictJson.c_str(), verdictJson.size());
    if (verdictDoc.HasParseError() || !verdictDoc.IsObject())
        return errorJson("invalid_verdict_json");
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");
    auto rollback = [this](const std::string& payload) {
        exec("ROLLBACK");
        return payload;
    };

    Stmt versionStmt;
    if (!prepare(db_, "SELECT input_json,state FROM work_version WHERE work_id=? AND version=?",
                 versionStmt, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(versionStmt.get(), 1, workId);
    bindInt64(versionStmt.get(), 2, version);
    if (sqlite3_step(versionStmt.get()) != SQLITE_ROW)
        return rollback(errorJson("work_version_not_found"));
    const std::string workInput = colText(versionStmt.get(), 0);
    const std::string versionState = colText(versionStmt.get(), 1);
    versionStmt = Stmt();
    if (versionState == "superseded")
        return rollback(errorJson("stale_work_version"));

    const std::string auth = checkAuthorization(proposerMemberId, proposerAssignmentId, "propose", nowMs);
    if (auth.find("\"ok\":true") == std::string::npos) {
        return rollback("{\"ok\":false,\"reason\":\"proposer_assignment_invalid\","
            "\"assignment_reason\":" + q(jsonReason(auth)) + ",\"check\":" + auth + "}");
    }

    Stmt nodeStmt;
    if (!prepare(db_, "SELECT node_id,required_for_adoption FROM work_node WHERE work_id=? ORDER BY node_id",
                 nodeStmt, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(nodeStmt.get(), 1, workId);
    std::set<std::string> nodeIds;
    while (sqlite3_step(nodeStmt.get()) == SQLITE_ROW)
        nodeIds.insert(colText(nodeStmt.get(), 0));
    nodeStmt = Stmt();
    if (nodeIds.empty())
        return rollback(errorJson("work_has_no_nodes"));

    std::set<std::string> selectedIds(contributionIds.begin(), contributionIds.end());
    if (selectedIds.size() != contributionIds.size())
        return rollback(errorJson("duplicate_contribution_id"));

    // Every selected contribution must be bound to this exact work version
    // and its input artifact must still match the canonical, node-isolated
    // input derived from the immutable work version.
    for (const std::string& contribId : contributionIds) {
        Stmt con;
        if (!prepare(db_, "SELECT work_id,work_version,node_id,role,intent_id,judgment_json,sealed FROM contribution WHERE contribution_id=?",
                     con, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(con.get(), 1, contribId);
        if (sqlite3_step(con.get()) != SQLITE_ROW)
            return rollback("{\"ok\":false,\"reason\":\"contribution_not_found\",\"contribution_id\":" + q(contribId) + "}");
        const std::string cWork = colText(con.get(), 0);
        const int cVersion = static_cast<int>(colInt64(con.get(), 1));
        const std::string cNode = colText(con.get(), 2);
        const std::string cRole = colText(con.get(), 3);
        const std::string cIntent = colText(con.get(), 4);
        const std::string cJudgment = colText(con.get(), 5);
        con = Stmt();
        if (cWork != workId || cVersion != version)
            return rollback("{\"ok\":false,\"reason\":\"contribution_version_mismatch\",\"contribution_id\":" + q(contribId) + "}");
        if (cJudgment.empty())
            return rollback("{\"ok\":false,\"reason\":\"contribution_empty\",\"contribution_id\":" + q(contribId) + "}");
        Stmt intentNode;
        if (!prepare(db_, "SELECT input_sha256 FROM intent_node WHERE intent_id=? AND node_id=?",
                     intentNode, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(intentNode.get(), 1, cIntent);
        bindText(intentNode.get(), 2, cNode);
        if (sqlite3_step(intentNode.get()) != SQLITE_ROW)
            return rollback("{\"ok\":false,\"reason\":\"intent_binding_missing\"}");
        const std::string storedInputSha = colText(intentNode.get(), 0);
        intentNode = Stmt();
        const std::string expectedInput = canonicalInputText(workId, version, cNode, cRole, workInput);
        if (sha256Hex(expectedInput) != storedInputSha)
            return rollback("{\"ok\":false,\"reason\":\"input_isolation_mismatch\",\"node_id\":" + q(cNode) + "}");
        Stmt mark;
        if (!prepare(db_, "UPDATE contribution SET sealed=1 WHERE contribution_id=?", mark, error))
            return rollback(errorJson("db_error", error ? *error : "prepare failed"));
        bindText(mark.get(), 1, contribId);
        sqlite3_step(mark.get());
    }

    std::string selectedJson = listJson(contributionIds);
    std::string effectiveVerdict = verdictJson;
    if (effectiveVerdict.empty()) {
        Stmt first;
        if (prepare(db_, "SELECT judgment_json FROM contribution WHERE contribution_id=?", first)) {
            bindText(first.get(), 1, contributionIds.front());
            if (sqlite3_step(first.get()) == SQLITE_ROW)
                effectiveVerdict = colText(first.get(), 0);
        }
    }
    Stmt insert;
    if (!prepare(db_, "INSERT INTO decision(decision_id,work_id,work_version,proposer_member_id,proposer_assignment_id,verdict_json,contributions_json,sealed,status,created_ms) VALUES(?,?,?,?,?,?,?,1,'candidate',?)",
                 insert, error))
        return rollback(errorJson("db_error", error ? *error : "prepare failed"));
    bindText(insert.get(), 1, decisionId);
    bindText(insert.get(), 2, workId);
    bindInt64(insert.get(), 3, version);
    bindText(insert.get(), 4, proposerMemberId);
    bindText(insert.get(), 5, proposerAssignmentId);
    bindText(insert.get(), 6, effectiveVerdict);
    bindText(insert.get(), 7, selectedJson);
    bindInt64(insert.get(), 8, nowMs);
    if (sqlite3_step(insert.get()) != SQLITE_DONE)
        return rollback(errorJson("decision_exists", sqlite3_errmsg(db_)));
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return "{\"ok\":true,\"decision_id\":" + q(decisionId)
        + ",\"work_id\":" + q(workId) + ",\"version\":" + std::to_string(version)
        + ",\"sealed\":true,\"contributions\":" + selectedJson
        + ",\"verdict\":" + effectiveVerdict + "}";
}

std::string AppStore::adopt(const std::string& requestId,
                            const std::string& actorMemberId,
                            const std::string& actorAssignmentId,
                            const std::string& workId, int expectedVersion,
                            const std::string& decisionId, int64_t nowMs,
                            std::string* error)
{
    if (requestId.empty() || actorMemberId.empty() || actorAssignmentId.empty()
        || workId.empty() || decisionId.empty())
        return errorJson("invalid_arguments");
    const std::string requestHash = sha256Hex(
        "adopt|" + actorMemberId + "|" + actorAssignmentId + "|" + workId + "|"
        + std::to_string(expectedVersion) + "|" + decisionId);
    if (!exec("BEGIN IMMEDIATE"))
        return errorJson("transaction_failed", "cannot begin");

    auto recordAndReject = [this, &requestId, &requestHash, &actorMemberId,
                               &actorAssignmentId, &workId, &expectedVersion,
                               &decisionId, nowMs](const std::string& reason,
                                                   const std::string& extraJson,
                                                   const std::string& status = "rejected") {
        std::string result = "{\"ok\":false,\"effective\":false,\"status\":" + q(status)
            + ",\"reason\":" + q(reason)
            + ",\"request_id\":" + q(requestId)
            + ",\"actor_member_id\":" + q(actorMemberId)
            + ",\"actor_assignment_id\":" + q(actorAssignmentId)
            + ",\"work_id\":" + q(workId)
            + ",\"expected_version\":" + std::to_string(expectedVersion)
            + ",\"decision_id\":" + q(decisionId)
            + (extraJson.empty() ? "" : "," + extraJson) + "}";
        Stmt ins;
        if (prepare(db_, "INSERT INTO adoption_request(request_id,request_hash,actor_member_id,actor_assignment_id,work_id,expected_version,decision_id,status,reason,result_json,created_ms) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    ins)) {
            bindText(ins.get(), 1, requestId);
            bindText(ins.get(), 2, requestHash);
            bindText(ins.get(), 3, actorMemberId);
            bindText(ins.get(), 4, actorAssignmentId);
            bindText(ins.get(), 5, workId);
            bindInt64(ins.get(), 6, expectedVersion);
            bindText(ins.get(), 7, decisionId);
            bindText(ins.get(), 8, status);
            bindText(ins.get(), 9, reason);
            bindText(ins.get(), 10, result);
            bindInt64(ins.get(), 11, nowMs);
            sqlite3_step(ins.get());
        }
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        return result;
    };

    // Exact replay of a recorded request returns the original outcome,
    // including the original effective adoption, without a second effect.
    Stmt existing;
    if (!prepare(db_, "SELECT request_hash,result_json FROM adoption_request WHERE request_id=?",
                 existing, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(existing.get(), 1, requestId);
    if (sqlite3_step(existing.get()) == SQLITE_ROW) {
        const std::string storedHash = colText(existing.get(), 0);
        const std::string storedResult = colText(existing.get(), 1);
        existing = Stmt();
        if (!exec("COMMIT")) {
            const std::string message = sqlite3_errmsg(db_);
            exec("ROLLBACK");
            return errorJson("commit_failed", message);
        }
        if (storedHash != requestHash)
            return errorJson("request_id_conflict");
        return storedResult;
    }
    existing = Stmt();

    Stmt work;
    if (!prepare(db_, "SELECT current_version,adopted_version,owner_member_id,owner_assignment_id FROM work WHERE id=?",
                 work, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(work.get(), 1, workId);
    if (sqlite3_step(work.get()) != SQLITE_ROW) {
        work = Stmt();
        return recordAndReject("work_not_found", "");
    }
    const int currentVersion = static_cast<int>(colInt64(work.get(), 0));
    const int adoptedVersion = static_cast<int>(colInt64(work.get(), 1));
    const std::string ownerMember = colText(work.get(), 2);
    const std::string ownerAssignment = colText(work.get(), 3);
    work = Stmt();

    if (adoptedVersion == expectedVersion) {
        return recordAndReject("already_adopted",
            "\"work_current_version\":" + std::to_string(currentVersion));
    }
    if (expectedVersion != currentVersion) {
        return recordAndReject("stale_work_version",
            "\"work_current_version\":" + std::to_string(currentVersion));
    }
    Stmt versionRow;
    if (!prepare(db_, "SELECT state FROM work_version WHERE work_id=? AND version=?",
                 versionRow, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(versionRow.get(), 1, workId);
    bindInt64(versionRow.get(), 2, expectedVersion);
    if (sqlite3_step(versionRow.get()) != SQLITE_ROW) {
        versionRow = Stmt();
        return recordAndReject("work_version_not_found", "");
    }
    const std::string verState = colText(versionRow.get(), 0);
    versionRow = Stmt();
    if (verState == "adopted") {
        return recordAndReject("already_adopted",
            "\"work_current_version\":" + std::to_string(currentVersion));
    }
    if (verState == "superseded")
        return recordAndReject("stale_work_version",
            "\"work_current_version\":" + std::to_string(currentVersion));

    const std::string actorCheck = checkAuthorization(actorMemberId, actorAssignmentId, "adopt", nowMs);
    if (actorCheck.find("\"ok\":true") == std::string::npos) {
        const std::string reason = jsonReason(actorCheck);
        return recordAndReject("actor_assignment_invalid",
            "\"actor_reason\":" + q(reason) + ",\"check\":" + actorCheck);
    }

    Stmt participation;
    if (!prepare(db_, "SELECT role,node_id,assignment_id FROM participation WHERE work_id=? AND member_id=?",
                 participation, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(participation.get(), 1, workId);
    bindText(participation.get(), 2, actorMemberId);
    if (sqlite3_step(participation.get()) == SQLITE_ROW) {
        const std::string existingRole = colText(participation.get(), 0);
        const std::string existingNode = colText(participation.get(), 1);
        participation = Stmt();
        return recordAndReject("conflict_of_interest",
            "\"existing_role\":" + q(existingRole)
            + ",\"existing_node_id\":" + q(existingNode));
    }
    participation = Stmt();

    Stmt decision;
    if (!prepare(db_, "SELECT verdict_json,contributions_json,sealed,status FROM decision WHERE decision_id=? AND work_id=? AND work_version=?",
                 decision, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(decision.get(), 1, decisionId);
    bindText(decision.get(), 2, workId);
    bindInt64(decision.get(), 3, expectedVersion);
    if (sqlite3_step(decision.get()) != SQLITE_ROW) {
        decision = Stmt();
        return recordAndReject("decision_not_found", "");
    }
    const std::string verdict = colText(decision.get(), 0);
    const std::string contributionsJson = colText(decision.get(), 1);
    const bool decisionSealed = colInt64(decision.get(), 2) != 0;
    decision = Stmt();
    if (!decisionSealed)
        return recordAndReject("decision_not_sealed", "");

    rapidjson::Document contributionsDoc;
    contributionsDoc.Parse(contributionsJson.c_str(), contributionsJson.size());
    if (contributionsDoc.HasParseError() || !contributionsDoc.IsArray()) {
        exec("ROLLBACK");
        return errorJson("invalid_decision_contributions");
    }
    std::vector<std::string> contributionIds;
    for (const auto& item : contributionsDoc.GetArray()) {
        if (!item.IsString()) {
            exec("ROLLBACK");
            return errorJson("invalid_decision_contributions");
        }
        contributionIds.emplace_back(item.GetString(), item.GetStringLength());
    }
    if (contributionIds.empty())
        return recordAndReject("decision_not_ready", "");

    // Required nodes must all be represented by sealed contributions.
    Stmt required;
    if (!prepare(db_, "SELECT node_id,required_for_adoption,member_id,assignment_id,role FROM work_node WHERE work_id=? ORDER BY node_id",
                 required, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(required.get(), 1, workId);
    std::set<std::string> contributedNodes;
    for (const auto& contribId : contributionIds) {
        Stmt con;
        if (!prepare(db_, "SELECT node_id,role,member_id,assignment_id,sealed FROM contribution WHERE contribution_id=? AND work_id=? AND work_version=?",
                     con, error)) {
            exec("ROLLBACK");
            return errorJson("db_error", error ? *error : "prepare failed");
        }
        bindText(con.get(), 1, contribId);
        bindText(con.get(), 2, workId);
        bindInt64(con.get(), 3, expectedVersion);
        if (sqlite3_step(con.get()) != SQLITE_ROW) {
            con = Stmt();
            return recordAndReject("contribution_not_found",
                "\"contribution_id\":" + q(contribId));
        }
        const std::string nodeId = colText(con.get(), 0);
        const std::string role = colText(con.get(), 1);
        const std::string memberId = colText(con.get(), 2);
        const std::string assignmentId = colText(con.get(), 3);
        const bool sealed = colInt64(con.get(), 4) != 0;
        con = Stmt();
        if (!sealed)
            return recordAndReject("contribution_not_sealed",
                "\"contribution_id\":" + q(contribId));
        std::string action = "execute";
        if (role == "reviewer" || role == "reviewer_proposer")
            action = "review";
        else if (role == "proposer")
            action = "propose";
        const std::string check = checkAuthorization(memberId, assignmentId, action, nowMs);
        if (check.find("\"ok\":true") == std::string::npos) {
            const std::string blockerReason = jsonReason(check);
            Stmt pos;
            std::string positionId;
            if (prepare(db_, "SELECT position_id FROM assignment WHERE id=?", pos)) {
                bindText(pos.get(), 1, assignmentId);
                if (sqlite3_step(pos.get()) == SQLITE_ROW)
                    positionId = colText(pos.get(), 0);
            }
            std::string ownerPosition;
            Stmt ownerPos;
            if (prepare(db_, "SELECT position_id FROM assignment WHERE id=?", ownerPos)) {
                bindText(ownerPos.get(), 1, ownerAssignment);
                if (sqlite3_step(ownerPos.get()) == SQLITE_ROW)
                    ownerPosition = colText(ownerPos.get(), 0);
            }
            const std::string nextAction = "owner " + ownerMember + "/" + ownerAssignment
                + " must appoint a replacement for position " + positionId
                + " and create a new sealed decision; no substitute or silent retry";
            Stmt blocker;
            if (prepare(db_, "INSERT INTO work_blocker(work_id,work_version,reason,responsible_assignment_id,responsible_member_id,position_id,next_action,created_ms) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(work_id,work_version) DO UPDATE SET reason=excluded.reason,responsible_assignment_id=excluded.responsible_assignment_id,responsible_member_id=excluded.responsible_member_id,position_id=excluded.position_id,next_action=excluded.next_action,created_ms=excluded.created_ms",
                        blocker)) {
                bindText(blocker.get(), 1, workId);
                bindInt64(blocker.get(), 2, expectedVersion);
                bindText(blocker.get(), 3, "contributor_assignment_invalid");
                bindText(blocker.get(), 4, ownerAssignment);
                bindText(blocker.get(), 5, ownerMember);
                bindText(blocker.get(), 6, positionId);
                bindText(blocker.get(), 7, nextAction);
                bindInt64(blocker.get(), 8, nowMs);
                sqlite3_step(blocker.get());
            }
            Stmt blockVersion;
            if (prepare(db_, "UPDATE work_version SET state='blocked' WHERE work_id=? AND version=?",
                        blockVersion)) {
                bindText(blockVersion.get(), 1, workId);
                bindInt64(blockVersion.get(), 2, expectedVersion);
                sqlite3_step(blockVersion.get());
            }
            const std::string extra = "\"contributor_status\":" + q(blockerReason)
                + ",\"blocked_node_id\":" + q(nodeId)
                + ",\"blocked_member_id\":" + q(memberId)
                + ",\"blocked_assignment_id\":" + q(assignmentId)
                + ",\"blocked_position_id\":" + q(positionId)
                + ",\"blocked_reason\":" + q(blockerReason)
                + ",\"blocker_owner_member_id\":" + q(ownerMember)
                + ",\"blocker_owner_assignment_id\":" + q(ownerAssignment)
                + ",\"next_action\":" + q(nextAction)
                + ",\"artifacts_retained\":true,\"usage_retained\":true"
                + ",\"substitute_allowed\":false";
            return recordAndReject("contributor_assignment_invalid", extra, "blocked");
        }
        contributedNodes.insert(nodeId);
    }
    // Check required nodes are all present in the decision.
    while (sqlite3_step(required.get()) == SQLITE_ROW) {
        const std::string nodeId = colText(required.get(), 0);
        const bool needed = colInt64(required.get(), 1) != 0;
        if (needed && contributedNodes.count(nodeId) == 0) {
            required = Stmt();
            return recordAndReject("required_contribution_missing",
                "\"missing_node_id\":" + q(nodeId));
        }
    }
    required = Stmt();

    const std::string adoptionId = "adoption-" + requestId;
    const std::string effectiveResult = "{\"ok\":true,\"effective\":true,\"status\":\"effective\""
        ",\"request_id\":" + q(requestId)
        + ",\"adoption_id\":" + q(adoptionId)
        + ",\"work_id\":" + q(workId)
        + ",\"version\":" + std::to_string(expectedVersion)
        + ",\"decision_id\":" + q(decisionId)
        + ",\"actor_member_id\":" + q(actorMemberId)
        + ",\"actor_assignment_id\":" + q(actorAssignmentId)
        + ",\"contributions\":" + contributionsJson
        + ",\"verdict\":" + verdict + "}";
    Stmt reqIns;
    if (!prepare(db_, "INSERT INTO adoption_request(request_id,request_hash,actor_member_id,actor_assignment_id,work_id,expected_version,decision_id,status,reason,result_json,created_ms) VALUES(?,?,?,?,?,?,?,'effective','',?,?)",
                 reqIns, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(reqIns.get(), 1, requestId);
    bindText(reqIns.get(), 2, requestHash);
    bindText(reqIns.get(), 3, actorMemberId);
    bindText(reqIns.get(), 4, actorAssignmentId);
    bindText(reqIns.get(), 5, workId);
    bindInt64(reqIns.get(), 6, expectedVersion);
    bindText(reqIns.get(), 7, decisionId);
    bindText(reqIns.get(), 8, effectiveResult);
    bindInt64(reqIns.get(), 9, nowMs);
    if (sqlite3_step(reqIns.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("db_error", sqlite3_errmsg(db_));
    }
    reqIns = Stmt();
    Stmt adoptIns;
    if (!prepare(db_, "INSERT INTO adoption(adoption_id,request_id,work_id,work_version,decision_id,actor_member_id,actor_assignment_id,verdict_json,contributions_json,created_ms) VALUES(?,?,?,?,?,?,?,?,?,?)",
                 adoptIns, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindText(adoptIns.get(), 1, adoptionId);
    bindText(adoptIns.get(), 2, requestId);
    bindText(adoptIns.get(), 3, workId);
    bindInt64(adoptIns.get(), 4, expectedVersion);
    bindText(adoptIns.get(), 5, decisionId);
    bindText(adoptIns.get(), 6, actorMemberId);
    bindText(adoptIns.get(), 7, actorAssignmentId);
    bindText(adoptIns.get(), 8, verdict);
    bindText(adoptIns.get(), 9, contributionsJson);
    bindInt64(adoptIns.get(), 10, nowMs);
    if (sqlite3_step(adoptIns.get()) != SQLITE_DONE) {
        const std::string sqliteError = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        if (sqliteError.find("UNIQUE") != std::string::npos)
            return errorJson("already_adopted");
        return errorJson("db_error", sqliteError);
    }
    adoptIns = Stmt();
    Stmt updateWork;
    if (!prepare(db_, "UPDATE work SET adopted_version=?,adopted_decision_id=? WHERE id=?",
                 updateWork, error)) {
        exec("ROLLBACK");
        return errorJson("db_error", error ? *error : "prepare failed");
    }
    bindInt64(updateWork.get(), 1, expectedVersion);
    bindText(updateWork.get(), 2, decisionId);
    bindText(updateWork.get(), 3, workId);
    if (sqlite3_step(updateWork.get()) != SQLITE_DONE) {
        exec("ROLLBACK");
        return errorJson("db_error", sqlite3_errmsg(db_));
    }
    updateWork = Stmt();
    if (prepare(db_, "UPDATE work_version SET state='adopted' WHERE work_id=? AND version=?",
                updateWork)) {
        bindText(updateWork.get(), 1, workId);
        bindInt64(updateWork.get(), 2, expectedVersion);
        sqlite3_step(updateWork.get());
    }
    updateWork = Stmt();
    if (prepare(db_, "UPDATE decision SET status='adopted' WHERE decision_id=?",
                updateWork)) {
        bindText(updateWork.get(), 1, decisionId);
        sqlite3_step(updateWork.get());
    }
    updateWork = Stmt();
    if (prepare(db_, "DELETE FROM work_blocker WHERE work_id=? AND work_version=?",
                updateWork)) {
        bindText(updateWork.get(), 1, workId);
        bindInt64(updateWork.get(), 2, expectedVersion);
        sqlite3_step(updateWork.get());
    }
    if (!exec("COMMIT")) {
        const std::string message = sqlite3_errmsg(db_);
        exec("ROLLBACK");
        return errorJson("commit_failed", message);
    }
    return effectiveResult;
}


namespace {

std::string intentsJson(sqlite3* db, const std::string& workId)
{
    std::string out = "[";
    Stmt stmt;
    if (!prepare(db, "SELECT intent_id,work_id,work_version,config_id,idempotency_key,flow_name,status,flow_id,error,recoveries,created_ms,updated_ms FROM intent WHERE work_id=? ORDER BY work_version, created_ms, intent_id",
                 stmt))
        return out + "]";
    bindText(stmt.get(), 1, workId);
    struct Row {
        std::string id, workId, configId, key, flowName, status, flowId, error;
        int version = 0;
        int recoveries = 0;
        int64_t created = 0, updated = 0;
    };
    std::vector<Row> rows;
    while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
        Row row;
        row.id = colText(stmt.get(), 0);
        row.workId = colText(stmt.get(), 1);
        row.version = static_cast<int>(colInt64(stmt.get(), 2));
        row.configId = colText(stmt.get(), 3);
        row.key = colText(stmt.get(), 4);
        row.flowName = colText(stmt.get(), 5);
        row.status = colText(stmt.get(), 6);
        row.flowId = colText(stmt.get(), 7);
        row.error = colText(stmt.get(), 8);
        row.recoveries = static_cast<int>(colInt64(stmt.get(), 9));
        row.created = colInt64(stmt.get(), 10);
        row.updated = colInt64(stmt.get(), 11);
        rows.push_back(std::move(row));
    }
    for (std::size_t i = 0; i < rows.size(); ++i) {
        const Row& row = rows[i];
        if (i)
            out += ',';
        out += "{\"intent_id\":" + q(row.id)
            + ",\"work_id\":" + q(row.workId)
            + ",\"version\":" + std::to_string(row.version)
            + ",\"config_id\":" + q(row.configId)
            + ",\"idempotency_key\":" + q(row.key)
            + ",\"flow_name\":" + q(row.flowName)
            + ",\"status\":" + q(row.status)
            + ",\"flow_id\":" + q(row.flowId)
            + ",\"error\":" + q(row.error)
            + ",\"recoveries\":" + std::to_string(row.recoveries)
            + ",\"created_ms\":" + std::to_string(row.created)
            + ",\"updated_ms\":" + std::to_string(row.updated)
            + ",\"nodes\":[";
        Stmt nodes;
        if (prepare(db, "SELECT node_id,role,member_id,assignment_id,config_id,input_key,input_sha256 FROM intent_node WHERE intent_id=? ORDER BY node_id",
                    nodes)) {
            bindText(nodes.get(), 1, row.id);
            bool first = true;
            while (sqlite3_step(nodes.get()) == SQLITE_ROW) {
                if (!first)
                    out += ',';
                first = false;
                out += "{\"node_id\":" + q(colText(nodes.get(), 0))
                    + ",\"role\":" + q(colText(nodes.get(), 1))
                    + ",\"member_id\":" + q(colText(nodes.get(), 2))
                    + ",\"assignment_id\":" + q(colText(nodes.get(), 3))
                    + ",\"config_id\":" + q(colText(nodes.get(), 4))
                    + ",\"input_key\":" + q(colText(nodes.get(), 5))
                    + ",\"input_sha256\":" + q(colText(nodes.get(), 6)) + "}";
            }
        }
        out += "],\"block\":";
        Stmt block;
        if (prepare(db, "SELECT reason,detail,node_id,member_id,assignment_id,responsible_member_id,responsible_assignment_id,next_action,created_ms FROM intent_block WHERE intent_id=?",
                    block)) {
            bindText(block.get(), 1, row.id);
            if (sqlite3_step(block.get()) == SQLITE_ROW) {
                out += "{\"reason\":" + q(colText(block.get(), 0))
                    + ",\"detail\":" + q(colText(block.get(), 1))
                    + ",\"node_id\":" + q(colText(block.get(), 2))
                    + ",\"member_id\":" + q(colText(block.get(), 3))
                    + ",\"assignment_id\":" + q(colText(block.get(), 4))
                    + ",\"responsible_member_id\":" + q(colText(block.get(), 5))
                    + ",\"responsible_assignment_id\":" + q(colText(block.get(), 6))
                    + ",\"next_action\":" + q(colText(block.get(), 7))
                    + ",\"created_ms\":" + std::to_string(colInt64(block.get(), 8)) + "}";
            } else {
                out += "null";
            }
        } else {
            out += "null";
        }
        out += "}";
    }
    return out + "]";
}

std::string blockerJson(sqlite3* db, const std::string& workId)
{
    Stmt stmt;
    if (!prepare(db, "SELECT work_version,reason,responsible_assignment_id,responsible_member_id,position_id,next_action,created_ms FROM work_blocker WHERE work_id=? ORDER BY work_version DESC LIMIT 1",
                 stmt))
        return "null";
    bindText(stmt.get(), 1, workId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return "null";
    Stmt pos;
    std::string positionTitle;
    if (prepare(db, "SELECT title FROM position WHERE id=?", pos)) {
        bindText(pos.get(), 1, colText(stmt.get(), 4));
        if (sqlite3_step(pos.get()) == SQLITE_ROW)
            positionTitle = colText(pos.get(), 0);
    }
    return "{\"work_id\":" + q(workId)
        + ",\"work_version\":" + std::to_string(colInt64(stmt.get(), 0))
        + ",\"reason\":" + q(colText(stmt.get(), 1))
        + ",\"responsible_assignment_id\":" + q(colText(stmt.get(), 2))
        + ",\"responsible_member_id\":" + q(colText(stmt.get(), 3))
        + ",\"position_id\":" + q(colText(stmt.get(), 4))
        + ",\"position_title\":" + q(positionTitle)
        + ",\"next_action\":" + q(colText(stmt.get(), 5))
        + ",\"created_ms\":" + std::to_string(colInt64(stmt.get(), 6)) + "}";
}

} // namespace

std::string AppStore::queryWork(const std::string& workId) const
{
    sqlite3* db = db_;
    Stmt work;
    if (!prepare(db, "SELECT kind,title,owner_member_id,owner_assignment_id,created_ms,current_version,adopted_version,adopted_decision_id FROM work WHERE id=?", work))
        return errorJson("db_error");
    bindText(work.get(), 1, workId);
    if (sqlite3_step(work.get()) != SQLITE_ROW)
        return errorJson("work_not_found", workId);
    std::string out = "{\"ok\":true,\"work\":{\"id\":" + q(workId)
        + ",\"kind\":" + q(colText(work.get(), 0))
        + ",\"title\":" + q(colText(work.get(), 1))
        + ",\"owner_member_id\":" + q(colText(work.get(), 2))
        + ",\"owner_assignment_id\":" + q(colText(work.get(), 3))
        + ",\"created_ms\":" + std::to_string(colInt64(work.get(), 4))
        + ",\"current_version\":" + std::to_string(colInt64(work.get(), 5))
        + ",\"adopted_version\":" + std::to_string(colInt64(work.get(), 6))
        + ",\"adopted_decision_id\":" + q(colText(work.get(), 7));

    out += ",\"versions\":[";
    Stmt versions;
    if (prepare(db, "SELECT version,input_json,input_sha256,state,created_ms FROM work_version WHERE work_id=? ORDER BY version", versions)) {
        bindText(versions.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(versions.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"version\":" + std::to_string(colInt64(versions.get(), 0))
                + ",\"input\":" + colText(versions.get(), 1)
                + ",\"input_sha256\":" + q(colText(versions.get(), 2))
                + ",\"state\":" + q(colText(versions.get(), 3))
                + ",\"created_ms\":" + std::to_string(colInt64(versions.get(), 4)) + "}";
        }
    }
    out += "],\"events\":[";
    Stmt events;
    if (prepare(db, "SELECT event_id,event_type,input_sha256,version,created_ms FROM work_event WHERE work_id=? ORDER BY created_ms, rowid", events)) {
        bindText(events.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(events.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"event_id\":" + q(colText(events.get(), 0))
                + ",\"event_type\":" + q(colText(events.get(), 1))
                + ",\"input_sha256\":" + q(colText(events.get(), 2))
                + ",\"version\":" + std::to_string(colInt64(events.get(), 3))
                + ",\"created_ms\":" + std::to_string(colInt64(events.get(), 4)) + "}";
        }
    }
    out += "],\"nodes\":[";
    Stmt nodes;
    if (prepare(db, "SELECT node_id,role,member_id,assignment_id,config_id,required_for_adoption FROM work_node WHERE work_id=? ORDER BY node_id", nodes)) {
        bindText(nodes.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(nodes.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"node_id\":" + q(colText(nodes.get(), 0))
                + ",\"role\":" + q(colText(nodes.get(), 1))
                + ",\"member_id\":" + q(colText(nodes.get(), 2))
                + ",\"assignment_id\":" + q(colText(nodes.get(), 3))
                + ",\"config_id\":" + q(colText(nodes.get(), 4))
                + ",\"required_for_adoption\":" + (colInt64(nodes.get(), 5) ? "true" : "false") + "}";
        }
    }
    out += "],\"intents\":" + intentsJson(db, workId);

    out += ",\"contributions\":[";
    Stmt contributions;
    if (prepare(db, "SELECT contribution_id,work_version,node_id,role,member_id,assignment_id,config_id,intent_id,flow_id,job_id,lease_id,artifact_uri,artifact_sha256,judgment_json,sealed,created_ms FROM contribution WHERE work_id=? ORDER BY work_version,node_id", contributions)) {
        bindText(contributions.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(contributions.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"contribution_id\":" + q(colText(contributions.get(), 0))
                + ",\"version\":" + std::to_string(colInt64(contributions.get(), 1))
                + ",\"node_id\":" + q(colText(contributions.get(), 2))
                + ",\"role\":" + q(colText(contributions.get(), 3))
                + ",\"member_id\":" + q(colText(contributions.get(), 4))
                + ",\"assignment_id\":" + q(colText(contributions.get(), 5))
                + ",\"config_id\":" + q(colText(contributions.get(), 6))
                + ",\"intent_id\":" + q(colText(contributions.get(), 7))
                + ",\"flow_id\":" + q(colText(contributions.get(), 8))
                + ",\"job_id\":" + q(colText(contributions.get(), 9))
                + ",\"lease_id\":" + q(colText(contributions.get(), 10))
                + ",\"artifact_uri\":" + q(colText(contributions.get(), 11))
                + ",\"artifact_sha256\":" + q(colText(contributions.get(), 12))
                + ",\"judgment\":" + colText(contributions.get(), 13)
                + ",\"sealed\":" + (colInt64(contributions.get(), 14) ? "true" : "false")
                + ",\"created_ms\":" + std::to_string(colInt64(contributions.get(), 15)) + "}";
        }
    }
    out += "],\"decisions\":[";
    Stmt decisions;
    if (prepare(db, "SELECT decision_id,work_version,proposer_member_id,proposer_assignment_id,verdict_json,contributions_json,sealed,status,created_ms FROM decision WHERE work_id=? ORDER BY created_ms, decision_id", decisions)) {
        bindText(decisions.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(decisions.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"decision_id\":" + q(colText(decisions.get(), 0))
                + ",\"version\":" + std::to_string(colInt64(decisions.get(), 1))
                + ",\"proposer_member_id\":" + q(colText(decisions.get(), 2))
                + ",\"proposer_assignment_id\":" + q(colText(decisions.get(), 3))
                + ",\"verdict\":" + colText(decisions.get(), 4)
                + ",\"contributions\":" + colText(decisions.get(), 5)
                + ",\"sealed\":" + (colInt64(decisions.get(), 6) ? "true" : "false")
                + ",\"status\":" + q(colText(decisions.get(), 7))
                + ",\"created_ms\":" + std::to_string(colInt64(decisions.get(), 8)) + "}";
        }
    }
    out += "],\"adoptions\":[";
    Stmt adoptions;
    if (prepare(db, "SELECT adoption_id,request_id,work_version,decision_id,actor_member_id,actor_assignment_id,verdict_json,contributions_json,created_ms FROM adoption WHERE work_id=? ORDER BY created_ms", adoptions)) {
        bindText(adoptions.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(adoptions.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"adoption_id\":" + q(colText(adoptions.get(), 0))
                + ",\"request_id\":" + q(colText(adoptions.get(), 1))
                + ",\"version\":" + std::to_string(colInt64(adoptions.get(), 2))
                + ",\"decision_id\":" + q(colText(adoptions.get(), 3))
                + ",\"actor_member_id\":" + q(colText(adoptions.get(), 4))
                + ",\"actor_assignment_id\":" + q(colText(adoptions.get(), 5))
                + ",\"verdict\":" + colText(adoptions.get(), 6)
                + ",\"contributions\":" + colText(adoptions.get(), 7)
                + ",\"created_ms\":" + std::to_string(colInt64(adoptions.get(), 8)) + "}";
        }
    }
    out += "],\"adoption_requests\":[";
    Stmt requests;
    if (prepare(db, "SELECT request_id,actor_member_id,actor_assignment_id,expected_version,decision_id,status,reason,result_json,created_ms FROM adoption_request WHERE work_id=? ORDER BY created_ms, request_id", requests)) {
        bindText(requests.get(), 1, workId);
        bool first = true;
        while (sqlite3_step(requests.get()) == SQLITE_ROW) {
            if (!first)
                out += ',';
            first = false;
            out += "{\"request_id\":" + q(colText(requests.get(), 0))
                + ",\"actor_member_id\":" + q(colText(requests.get(), 1))
                + ",\"actor_assignment_id\":" + q(colText(requests.get(), 2))
                + ",\"expected_version\":" + std::to_string(colInt64(requests.get(), 3))
                + ",\"decision_id\":" + q(colText(requests.get(), 4))
                + ",\"status\":" + q(colText(requests.get(), 5))
                + ",\"reason\":" + q(colText(requests.get(), 6))
                + ",\"result\":" + colText(requests.get(), 7)
                + ",\"created_ms\":" + std::to_string(colInt64(requests.get(), 8)) + "}";
        }
    }
    out += "],\"blocker\":" + blockerJson(db, workId);
    out += ",\"ledger\":" + queryLedger(workId);
    out += "}}";
    return out;
}

std::string AppStore::listWorkIntents(const std::string& workId) const
{
    return "{\"ok\":true,\"work_id\":" + q(workId) + ",\"intents\":"
        + intentsJson(db_, workId) + "}";
}

std::string AppStore::getAttempt(const std::string& jobId,
                                 const std::string& leaseId) const
{
    Stmt stmt;
    if (!prepare(db_, "SELECT work_id,work_version,intent_id,node_id,role,member_id,assignment_id,config_id,flow_id,runner_id,runtime,observed_model,state,decision,usage_status,usage_source,usage_event_id,usage_unit,usage_measure,usage_total,usage_known,usage_conflict_count,usage_currency,first_synced_ms FROM attempt WHERE job_id=? AND lease_id=?", stmt))
        return errorJson("db_error");
    bindText(stmt.get(), 1, jobId);
    bindText(stmt.get(), 2, leaseId);
    if (sqlite3_step(stmt.get()) != SQLITE_ROW)
        return errorJson("attempt_not_found");
    const bool known = !colNull(stmt.get(), 19) && colInt64(stmt.get(), 20) != 0;
    const std::string usageStatus = colText(stmt.get(), 14);
    const std::string measure = colText(stmt.get(), 18);
    const int conflictCount = static_cast<int>(colInt64(stmt.get(), 21));
    const bool needsReview = conflictCount > 0 || usageStatus == "unreadable";
    const bool usageComplete = known && conflictCount == 0
        && (usageStatus == "reported" || usageStatus == "recorded")
        && measure == "measured";
    return "{\"ok\":true,\"job_id\":" + q(jobId)
        + ",\"lease_id\":" + q(leaseId)
        + ",\"work_id\":" + q(colText(stmt.get(), 0))
        + ",\"work_version\":" + std::to_string(colInt64(stmt.get(), 1))
        + ",\"intent_id\":" + q(colText(stmt.get(), 2))
        + ",\"node_id\":" + q(colText(stmt.get(), 3))
        + ",\"role\":" + q(colText(stmt.get(), 4))
        + ",\"member_id\":" + q(colText(stmt.get(), 5))
        + ",\"assignment_id\":" + q(colText(stmt.get(), 6))
        + ",\"config_id\":" + q(colText(stmt.get(), 7))
        + ",\"flow_id\":" + q(colText(stmt.get(), 8))
        + ",\"runner_id\":" + q(colText(stmt.get(), 9))
        + ",\"runtime\":" + q(colText(stmt.get(), 10))
        + ",\"model\":" + q(colText(stmt.get(), 11))
        + ",\"state\":" + q(colText(stmt.get(), 12))
        + ",\"decision\":" + q(colText(stmt.get(), 13))
        + ",\"usage_status\":" + q(colText(stmt.get(), 14))
        + ",\"usage_source\":" + q(colText(stmt.get(), 15))
        + ",\"usage_event_id\":" + q(colText(stmt.get(), 16))
        + ",\"usage_unit\":" + q(colText(stmt.get(), 17))
        + ",\"usage_measure\":" + q(colText(stmt.get(), 18))
        + ",\"usage_total\":" + (known ? std::to_string(colInt64(stmt.get(), 19)) : "null")
        + ",\"usage_known\":" + (known ? "true" : "false")
        + ",\"usage_conflict_count\":" + std::to_string(conflictCount)
        + ",\"usage_currency\":" + q(colText(stmt.get(), 22))
        + ",\"needs_review\":" + (needsReview ? "true" : "false")
        + ",\"usage_complete\":" + (usageComplete ? "true" : "false")
        + ",\"first_synced_ms\":" + std::to_string(colInt64(stmt.get(), 23)) + "}";
}


std::string AppStore::queryLedger(const std::string& workId) const
{
    sqlite3* db = db_;
    Stmt stmt;
    if (!prepare(db, "SELECT job_id,lease_id,work_version,node_id,role,member_id,assignment_id,config_id,flow_id,runner_id,runtime,observed_model,state,decision,usage_status,usage_source,usage_event_id,usage_unit,usage_measure,usage_total,usage_known,usage_conflict_count,usage_currency,first_synced_ms FROM attempt WHERE work_id=? ORDER BY work_version,node_id,first_synced_ms,job_id,lease_id", stmt))
        return errorJson("db_error");
    bindText(stmt.get(), 1, workId);

    struct UsageAgg {
        std::string model, unit, measure, currency;
        int64_t total = 0;
        int attempts = 0;
    };
    struct Aggregate {
        std::string memberId, assignmentId, configId;
        std::set<std::string> runners;
        std::map<std::string, UsageAgg> groups;
        int attempts = 0;
        int knownAttempts = 0;
        int reportedAttempts = 0;
        int missing = 0;
        int unreadable = 0;
        int unknownMeasure = 0;
        int measured = 0;
        int estimated = 0;
        int partial = 0;
        int conflicts = 0;
        int64_t failedKnownTotal = 0;
        std::vector<std::string> attemptJson;
        std::vector<std::string> missingJson;
    };
    std::map<std::string, Aggregate> members;
    Aggregate workAgg;
    std::set<std::string> flows;
    std::set<std::string> versions;
    int duplicateExecutions = 0;
    std::map<std::pair<std::string, std::string>, int> acceptedPerFlowNode;

    auto addKnown = [](Aggregate& agg, const std::string& model,
                       const std::string& unit, const std::string& measure,
                       const std::string& currency, int64_t total,
                       const std::string& memberId, const std::string& assignmentId,
                       const std::string& configId) {
        const std::string key = model + "\x1f" + unit + "\x1f" + measure
            + "\x1f" + currency;
        UsageAgg& group = agg.groups[key];
        group.model = model;
        group.unit = unit;
        group.measure = measure;
        group.currency = currency;
        group.total += total;
        group.attempts += 1;
        agg.memberId = memberId;
        agg.assignmentId = assignmentId;
        agg.configId = configId;
    };

    while (sqlite3_step(stmt.get()) == SQLITE_ROW) {
        const std::string jobId = colText(stmt.get(), 0);
        const std::string leaseId = colText(stmt.get(), 1);
        const int version = static_cast<int>(colInt64(stmt.get(), 2));
        const std::string nodeId = colText(stmt.get(), 3);
        const std::string role = colText(stmt.get(), 4);
        const std::string memberId = colText(stmt.get(), 5);
        const std::string assignmentId = colText(stmt.get(), 6);
        const std::string configId = colText(stmt.get(), 7);
        const std::string flowId = colText(stmt.get(), 8);
        const std::string runnerId = colText(stmt.get(), 9);
        const std::string runtime = colText(stmt.get(), 10);
        const std::string model = colText(stmt.get(), 11);
        const std::string state = colText(stmt.get(), 12);
        const std::string decision = colText(stmt.get(), 13);
        const std::string usageStatus = colText(stmt.get(), 14);
        const std::string source = colText(stmt.get(), 15);
        const std::string eventId = colText(stmt.get(), 16);
        const std::string unit = colText(stmt.get(), 17);
        const std::string measure = colText(stmt.get(), 18);
        const bool known = !colNull(stmt.get(), 19) && colInt64(stmt.get(), 20) != 0;
        const int64_t total = known ? colInt64(stmt.get(), 19) : 0;
        const int conflicts = static_cast<int>(colInt64(stmt.get(), 21));
        const std::string currency = colText(stmt.get(), 22);
        const int64_t synced = colInt64(stmt.get(), 23);
        const bool reported = usageStatus == "reported"
            || usageStatus == "recorded" || usageStatus == "unknown";

        if (decision == "accepted") {
            const auto versionNode = std::make_pair(std::to_string(version), nodeId);
            if (++acceptedPerFlowNode[versionNode] > 1)
                ++duplicateExecutions;
        }

        const std::string key = memberId + "\x1f" + assignmentId + "\x1f" + configId;
        Aggregate& agg = members[key];
        agg.memberId = memberId;
        agg.assignmentId = assignmentId;
        agg.configId = configId;
        agg.runners.insert(runnerId);
        ++agg.attempts;
        ++workAgg.attempts;
        if (!flowId.empty())
            flows.insert(flowId);
        versions.insert(std::to_string(version));
        workAgg.runners.insert(runnerId);

        auto countAttempt = [&](Aggregate& target) {
            if (reported)
                ++target.reportedAttempts;
            if (usageStatus == "unreadable")
                ++target.unreadable;
            else if (usageStatus == "unknown"
                     || (reported && measure == "unknown"))
                ++target.unknownMeasure;
            else if (usageStatus == "missing")
                ++target.missing;
            else if (!known)
                ++target.missing;
            if (reported) {
                if (measure == "measured")
                    ++target.measured;
                else if (measure == "estimated")
                    ++target.estimated;
                else if (measure == "partial")
                    ++target.partial;
            }
            target.conflicts += conflicts;
        };
        countAttempt(agg);
        countAttempt(workAgg);

        if (known) {
            ++agg.knownAttempts;
            ++workAgg.knownAttempts;
            addKnown(agg, model, unit, measure, currency, total, memberId,
                     assignmentId, configId);
            addKnown(workAgg, model, unit, measure, currency, total, memberId,
                     assignmentId, configId);
            if (decision != "accepted") {
                agg.failedKnownTotal += total;
                workAgg.failedKnownTotal += total;
            }
        }

        const bool needsReview = conflicts > 0 || usageStatus == "unreadable";
        const bool usageComplete = known && conflicts == 0 && reported
            && measure == "measured";
        const std::string attemptEntry = "{\"job_id\":" + q(jobId)
            + ",\"lease_id\":" + q(leaseId)
            + ",\"version\":" + std::to_string(version)
            + ",\"node_id\":" + q(nodeId)
            + ",\"role\":" + q(role)
            + ",\"member_id\":" + q(memberId)
            + ",\"assignment_id\":" + q(assignmentId)
            + ",\"config_id\":" + q(configId)
            + ",\"flow_id\":" + q(flowId)
            + ",\"runner_id\":" + q(runnerId)
            + ",\"runtime\":" + q(runtime)
            + ",\"model\":" + q(model)
            + ",\"state\":" + q(state)
            + ",\"decision\":" + q(decision)
            + ",\"usage_status\":" + q(usageStatus)
            + ",\"usage_source\":" + q(source)
            + ",\"usage_event_id\":" + q(eventId)
            + ",\"usage_unit\":" + q(unit)
            + ",\"usage_measure\":" + q(measure)
            + ",\"usage_total\":" + (known ? std::to_string(total) : "null")
            + ",\"usage_known\":" + (known ? "true" : "false")
            + ",\"usage_currency\":" + q(currency)
            + ",\"usage_conflict_count\":" + std::to_string(conflicts)
            + ",\"needs_review\":" + (needsReview ? "true" : "false")
            + ",\"usage_complete\":" + (usageComplete ? "true" : "false")
            + ",\"first_synced_ms\":" + std::to_string(synced) + "}";
        agg.attemptJson.push_back(attemptEntry);
        workAgg.attemptJson.push_back(attemptEntry);
        if (!known) {
            agg.missingJson.push_back("{\"job_id\":" + q(jobId)
                + ",\"lease_id\":" + q(leaseId)
                + ",\"node_id\":" + q(nodeId)
                + ",\"member_id\":" + q(memberId)
                + ",\"assignment_id\":" + q(assignmentId)
                + ",\"config_id\":" + q(configId)
                + ",\"runner_id\":" + q(runnerId)
                + ",\"usage_status\":" + q(usageStatus)
                + ",\"decision\":" + q(decision) + "}");
        }
    }
    Stmt intentsCount;
    int intentCount = 0;
    int64_t recoveryCount = 0;
    if (prepare(db, "SELECT COUNT(*),COALESCE(SUM(recoveries),0) FROM intent WHERE work_id=?", intentsCount)) {
        bindText(intentsCount.get(), 1, workId);
        if (sqlite3_step(intentsCount.get()) == SQLITE_ROW) {
            intentCount = static_cast<int>(colInt64(intentsCount.get(), 0));
            recoveryCount = colInt64(intentsCount.get(), 1);
        }
    }

    auto totalsJson = [](const Aggregate& agg) {
        std::string out = "[";
        bool first = true;
        for (const auto& entry : agg.groups) {
            const UsageAgg& usage = entry.second;
            if (!first)
                out += ',';
            first = false;
            out += "{\"model\":" + q(usage.model)
                + ",\"unit\":" + q(usage.unit)
                + ",\"measure\":" + q(usage.measure)
                + ",\"currency\":" + q(usage.currency)
                + ",\"total\":" + std::to_string(usage.total)
                + ",\"attempts\":" + std::to_string(usage.attempts) + "}";
        }
        return out + "]";
    };
    auto comparableOf = [](const Aggregate& agg) {
        return agg.groups.size() <= 1;
    };
    auto hasKnownTotalOf = [&](const Aggregate& agg) {
        return comparableOf(agg) && agg.groups.size() == 1 && agg.knownAttempts > 0;
    };
    auto knownTotalStr = [&](const Aggregate& agg) {
        if (!hasKnownTotalOf(agg))
            return std::string("null");
        return std::to_string(agg.groups.begin()->second.total);
    };
    auto completeOf = [](const Aggregate& agg) {
        return agg.attempts > 0 && agg.missing == 0 && agg.unreadable == 0
            && agg.unknownMeasure == 0 && agg.estimated == 0 && agg.partial == 0
            && agg.conflicts == 0 && agg.knownAttempts == agg.attempts;
    };
    auto statusOf = [&](const Aggregate& agg) {
        const bool complete = completeOf(agg);
        if (complete)
            return std::string("complete");
        if (agg.conflicts > 0)
            return std::string("conflict");
        if (agg.unreadable > 0)
            return std::string("needs_review");
        return std::string("incomplete");
    };
    auto usageStatusOf = [&](const Aggregate& agg) {
        if (agg.attempts == 0)
            return std::string("no_attempts");
        if (agg.conflicts > 0 || agg.unreadable > 0)
            return std::string("needs_review");
        if (agg.reportedAttempts == 0)
            return std::string("unavailable");
        if (completeOf(agg))
            return std::string("complete");
        return std::string("partial");
    };
    auto currencyLabelOf = [](const Aggregate& agg) {
        if (agg.groups.empty())
            return std::string("unknown");
        const std::string first = agg.groups.begin()->second.currency;
        for (const auto& entry : agg.groups) {
            if (entry.second.currency != first)
                return std::string("mixed");
        }
        return first;
    };
    auto mainFields = [&](const Aggregate& agg) {
        return ",\"attempt_count\":" + std::to_string(agg.attempts)
            + ",\"known_attempts\":" + std::to_string(agg.knownAttempts)
            + ",\"reported_attempts\":" + std::to_string(agg.reportedAttempts)
            + ",\"measured_attempts\":" + std::to_string(agg.measured)
            + ",\"estimated_attempts\":" + std::to_string(agg.estimated)
            + ",\"partial_attempts\":" + std::to_string(agg.partial)
            + ",\"missing_attempts\":" + std::to_string(agg.missing)
            + ",\"unreadable_attempts\":" + std::to_string(agg.unreadable)
            + ",\"unknown_measure_attempts\":" + std::to_string(agg.unknownMeasure)
            + ",\"conflict_count\":" + std::to_string(agg.conflicts)
            + ",\"comparable\":" + (comparableOf(agg) ? "true" : "false")
            + ",\"has_known_total\":" + (hasKnownTotalOf(agg) ? "true" : "false")
            + ",\"known_total\":" + knownTotalStr(agg)
            + ",\"complete\":" + (completeOf(agg) ? "true" : "false")
            + ",\"needs_review\":" + ((agg.conflicts > 0 || agg.unreadable > 0) ? "true" : "false")
            + ",\"status\":" + q(statusOf(agg))
            + ",\"usage_status\":" + q(usageStatusOf(agg))
            + ",\"currency\":" + q(currencyLabelOf(agg))
            + ",\"totals\":" + totalsJson(agg);
    };

    std::string out = "{\"ok\":true,\"work_id\":" + q(workId)
        + ",\"attempt_count\":" + std::to_string(workAgg.attempts)
        + ",\"flow_count\":" + std::to_string(flows.size())
        + ",\"intent_count\":" + std::to_string(intentCount)
        + ",\"recovery_count\":" + std::to_string(recoveryCount)
        + ",\"duplicate_executions\":" + std::to_string(duplicateExecutions)
        + ",\"failed_known_total\":" + std::to_string(workAgg.failedKnownTotal)
        + mainFields(workAgg)
        + ",\"version_keys\":" + listJson(std::vector<std::string>(versions.begin(), versions.end()))
        + ",\"members\":[";
    bool firstMember = true;
    for (const auto& entry : members) {
        const Aggregate& agg = entry.second;
        if (!firstMember)
            out += ',';
        firstMember = false;
        out += "{\"member_id\":" + q(agg.memberId)
            + ",\"assignment_id\":" + q(agg.assignmentId)
            + ",\"config_id\":" + q(agg.configId)
            + ",\"runner_ids\":" + listJson(std::vector<std::string>(agg.runners.begin(), agg.runners.end()))
            + ",\"attempts\":" + std::to_string(agg.attempts)
            + ",\"failed_known_total\":" + std::to_string(agg.failedKnownTotal)
            + mainFields(agg)
            + ",\"usage\":" + totalsJson(agg)
            + ",\"missing\":[";
        for (std::size_t i = 0; i < agg.missingJson.size(); ++i) {
            if (i)
                out += ',';
            out += agg.missingJson[i];
        }
        out += "],\"attempt_details\":[";
        for (std::size_t i = 0; i < agg.attemptJson.size(); ++i) {
            if (i)
                out += ',';
            out += agg.attemptJson[i];
        }
        out += "]}";
    }
    out += "],\"attempts\":[";
    for (std::size_t i = 0; i < workAgg.attemptJson.size(); ++i) {
        if (i)
            out += ',';
        out += workAgg.attemptJson[i];
    }
    out += "]}";
    return out;
}

std::string AppStore::listIncomplete() const
{
    sqlite3* db = db_;
    std::vector<std::string> workIds;
    {
        Stmt stmt;
        if (prepare(db, "SELECT id FROM work ORDER BY id", stmt)) {
            while (sqlite3_step(stmt.get()) == SQLITE_ROW)
                workIds.push_back(colText(stmt.get(), 0));
        }
    }
    std::string out = "{\"ok\":true,\"works\":[";
    bool firstWork = true;
    for (const std::string& workId : workIds) {
        Stmt work;
        if (!prepare(db, "SELECT current_version,adopted_version,owner_member_id,owner_assignment_id,title FROM work WHERE id=?", work))
            continue;
        bindText(work.get(), 1, workId);
        if (sqlite3_step(work.get()) != SQLITE_ROW)
            continue;
        const int currentVersion = static_cast<int>(colInt64(work.get(), 0));
        const int adoptedVersion = static_cast<int>(colInt64(work.get(), 1));
        const std::string ownerMember = colText(work.get(), 2);
        const std::string ownerAssignment = colText(work.get(), 3);
        const std::string title = colText(work.get(), 4);
        if (adoptedVersion == currentVersion) {
            int pendingUsage = 0;
            Stmt missing;
            if (prepare(db, "SELECT COUNT(*) FROM attempt WHERE work_id=? AND usage_known=0", missing)) {
                bindText(missing.get(), 1, workId);
                if (sqlite3_step(missing.get()) == SQLITE_ROW)
                    pendingUsage = static_cast<int>(colInt64(missing.get(), 0));
            }
            if (pendingUsage == 0)
                continue;
            if (!firstWork)
                out += ',';
            firstWork = false;
            out += "{\"work_id\":" + q(workId)
                + ",\"title\":" + q(title)
                + ",\"version\":" + std::to_string(currentVersion)
                + ",\"version_state\":\"adopted\""
                + ",\"owner_member_id\":" + q(ownerMember)
                + ",\"owner_assignment_id\":" + q(ownerAssignment)
                + ",\"reason\":\"adopted_usage_missing\""
                + ",\"next_action\":\"obtain trusted late usage for the missing adopted attempt\""
                + ",\"waiting_on\":\"usage\""
                + ",\"waiting_nodes\":["
                + "{\"missing_usage_attempts\":" + std::to_string(pendingUsage) + "}]"
                + ",\"blocker\":" + blockerJson(db, workId) + "}";
            continue;
        }
        std::string versionState;
        Stmt version;
        if (prepare(db, "SELECT state FROM work_version WHERE work_id=? AND version=?", version)) {
            bindText(version.get(), 1, workId);
            bindInt64(version.get(), 2, currentVersion);
            if (sqlite3_step(version.get()) == SQLITE_ROW)
                versionState = colText(version.get(), 0);
        }
        const std::string blocker = blockerJson(db, workId);
        std::vector<std::string> waitingNodes;
        bool invalidWaitingAssignment = false;
        Stmt nodes;
        if (prepare(db, "SELECT n.node_id,n.member_id,n.assignment_id,n.role,COALESCE(a.state,'missing'),COALESCE(m.departed_ms,0) FROM work_node n LEFT JOIN assignment a ON a.id=n.assignment_id LEFT JOIN member m ON m.id=n.member_id WHERE n.work_id=? AND n.required_for_adoption=1 AND NOT EXISTS (SELECT 1 FROM contribution c WHERE c.work_id=n.work_id AND c.work_version=? AND c.node_id=n.node_id) ORDER BY n.node_id", nodes)) {
            bindText(nodes.get(), 1, workId);
            bindInt64(nodes.get(), 2, currentVersion);
            while (sqlite3_step(nodes.get()) == SQLITE_ROW) {
                const std::string assignmentState = colText(nodes.get(), 4);
                const int64_t departedMs = colInt64(nodes.get(), 5);
                if (assignmentState != "active" || departedMs > 0)
                    invalidWaitingAssignment = true;
                waitingNodes.push_back("{\"node_id\":" + q(colText(nodes.get(), 0))
                    + ",\"member_id\":" + q(colText(nodes.get(), 1))
                    + ",\"assignment_id\":" + q(colText(nodes.get(), 2))
                    + ",\"role\":" + q(colText(nodes.get(), 3))
                    + ",\"assignment_state\":" + q(assignmentState) + "}");
            }
        }
        int versionIntents = 0;
        Stmt intentCountStmt;
        if (prepare(db, "SELECT COUNT(*) FROM intent WHERE work_id=? AND work_version=?", intentCountStmt)) {
            bindText(intentCountStmt.get(), 1, workId);
            bindInt64(intentCountStmt.get(), 2, currentVersion);
            if (sqlite3_step(intentCountStmt.get()) == SQLITE_ROW)
                versionIntents = static_cast<int>(colInt64(intentCountStmt.get(), 0));
        }
        std::string reason;
        std::string nextAction;
        std::string waitingOn;
        if (blocker != "null") {
            reason = "blocked";
            nextAction = "resolve blocker recorded on work";
            waitingOn = "owner " + ownerMember + "/" + ownerAssignment;
            rapidjson::Document blockerDoc;
            blockerDoc.Parse(blocker.c_str(), blocker.size());
            if (!blockerDoc.HasParseError() && blockerDoc.IsObject()) {
                if (const char* value = [&blockerDoc]() -> const char* {
                        auto it = blockerDoc.FindMember("next_action");
                        return (it != blockerDoc.MemberEnd() && it->value.IsString())
                            ? it->value.GetString() : nullptr;
                    }()) {
                    nextAction = value;
                }
                const std::string respMember = [&blockerDoc]() -> std::string {
                    auto it = blockerDoc.FindMember("responsible_member_id");
                    return (it != blockerDoc.MemberEnd() && it->value.IsString())
                        ? std::string(it->value.GetString(), it->value.GetStringLength())
                        : std::string();
                }();
                const std::string respAssignment = [&blockerDoc]() -> std::string {
                    auto it = blockerDoc.FindMember("responsible_assignment_id");
                    return (it != blockerDoc.MemberEnd() && it->value.IsString())
                        ? std::string(it->value.GetString(), it->value.GetStringLength())
                        : std::string();
                }();
                if (!respMember.empty() && !respAssignment.empty())
                    waitingOn = "owner " + respMember + "/" + respAssignment;
            }
        } else if (waitingNodes.empty()) {
            Stmt decision;
            int sealed = 0;
            if (prepare(db, "SELECT COUNT(*) FROM decision WHERE work_id=? AND work_version=? AND sealed=1", decision)) {
                bindText(decision.get(), 1, workId);
                bindInt64(decision.get(), 2, currentVersion);
                if (sqlite3_step(decision.get()) == SQLITE_ROW)
                    sealed = static_cast<int>(colInt64(decision.get(), 0));
            }
            if (sealed > 0) {
                reason = "pending_adoption";
                nextAction = "authorized owner adopts sealed decision for version " + std::to_string(currentVersion);
                waitingOn = "owner " + ownerMember + "/" + ownerAssignment;
            } else {
                reason = "pending_seal";
                nextAction = "proposer seals independent contributions into decision";
                waitingOn = "proposer/owner";
            }
        } else if (invalidWaitingAssignment) {
            reason = "assignment_invalid";
            nextAction = "replace invalid or departed assignment before dispatching required nodes; no substitute";
            waitingOn = "owner " + ownerMember + "/" + ownerAssignment;
        } else if (versionIntents == 0) {
            reason = "pending_dispatch";
            nextAction = "dispatch assigned nodes for version " + std::to_string(currentVersion);
            waitingOn = "nodes:" + std::to_string(waitingNodes.size());
        } else {
            reason = "pending_result";
            nextAction = "sync or recover flow results for missing required nodes";
            waitingOn = "nodes:" + std::to_string(waitingNodes.size());
        }
        if (!firstWork)
            out += ',';
        firstWork = false;
        out += "{\"work_id\":" + q(workId)
            + ",\"title\":" + q(title)
            + ",\"version\":" + std::to_string(currentVersion)
            + ",\"version_state\":" + q(versionState)
            + ",\"owner_member_id\":" + q(ownerMember)
            + ",\"owner_assignment_id\":" + q(ownerAssignment)
            + ",\"reason\":" + q(reason)
            + ",\"next_action\":" + q(nextAction)
            + ",\"waiting_on\":" + q(waitingOn)
            + ",\"waiting_nodes\":[";
        for (std::size_t i = 0; i < waitingNodes.size(); ++i) {
            if (i)
                out += ',';
            out += waitingNodes[i];
        }
        out += "],\"blocker\":" + blocker + "}";
    }
    out += "]}";
    return out;
}

std::string AppStore::queryAll() const
{
    sqlite3* db = db_;
    std::vector<std::string> workIds;
    {
        Stmt stmt;
        if (prepare(db, "SELECT id FROM work ORDER BY id", stmt)) {
            while (sqlite3_step(stmt.get()) == SQLITE_ROW)
                workIds.push_back(colText(stmt.get(), 0));
        }
    }
    std::string out = "{\"ok\":true,\"works\":[";
    for (std::size_t i = 0; i < workIds.size(); ++i) {
        if (i)
            out += ',';
        out += queryWork(workIds[i]);
    }
    out += "],\"incomplete\":" + listIncomplete() + "}";
    return out;
}

} // namespace continuity
