#include "takt/agent/sqlite_store.hpp"

#include <sqlite3.h>

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "takt/agent/json.hpp"

namespace takt::agent {
namespace {

std::string textColumn(sqlite3_stmt* stmt, int index)
{
    const unsigned char* text = sqlite3_column_text(stmt, index);
    return text ? reinterpret_cast<const char*>(text) : std::string{};
}

bool execSql(sqlite3* db, const char* sql)
{
    return db && sqlite3_exec(db, sql, nullptr, nullptr, nullptr) == SQLITE_OK;
}

[[noreturn]] void throwSqlite(sqlite3* db, const char* operation)
{
    throw std::runtime_error(std::string(operation) + ": "
                             + (db ? sqlite3_errmsg(db) : "database is closed"));
}

std::optional<Flow> readFlow(sqlite3* db, const std::string& flowId)
{
    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT flow_json FROM flow WHERE flow_id=?";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db, "prepare flow read");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    std::optional<Flow> result;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        result = flowFromJson(document);
    }
    sqlite3_finalize(stmt);
    return result;
}

std::optional<Job> readJob(sqlite3* db, const std::string& jobId)
{
    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT job_json FROM job WHERE job_id=?";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db, "prepare job read");
    sqlite3_bind_text(stmt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
    std::optional<Job> result;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        result = jobFromJson(document);
    }
    sqlite3_finalize(stmt);
    return result;
}

bool writeJob(sqlite3* db, const Job& job)
{
    sqlite3_stmt* stmt = nullptr;
    const char* sql = "UPDATE job SET job_json=?, status=?, available_at_ms=? WHERE job_id=?";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db, "prepare job update");
    const std::string json = toJson(job);
    sqlite3_bind_text(stmt, 1, json.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, jobStatusName(job.status), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, 3, job.availableAtMs);
    sqlite3_bind_text(stmt, 4, job.id.c_str(), -1, SQLITE_TRANSIENT);
    const bool ok = sqlite3_step(stmt) == SQLITE_DONE;
    sqlite3_finalize(stmt);
    return ok;
}

std::optional<Event> readEvent(sqlite3_stmt* stmt)
{
    const std::string json = textColumn(stmt, 0);
    if (json.empty())
        return std::nullopt;
    const auto document = parseJsonObject(json);
    return eventFromJson(document);
}

std::optional<AttemptDispatch> readAttempt(sqlite3* db,
                                            const std::string& jobId,
                                            const std::string& leaseId)
{
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(
            db, "SELECT attempt_json FROM attempt WHERE job_id=? AND lease_id=?",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db, "prepare attempt read");
    sqlite3_bind_text(stmt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
    std::optional<AttemptDispatch> result;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        AttemptDispatch dispatch;
        if (attemptDispatchFromJson(textColumn(stmt, 0), dispatch))
            result = dispatch;
    }
    sqlite3_finalize(stmt);
    return result;
}

bool writeAttemptState(sqlite3* db, const std::string& jobId,
                       const std::string& leaseId, const std::string& state,
                       Timestamp nowMs)
{
    auto attempt = readAttempt(db, jobId, leaseId);
    if (!attempt)
        return false;
    attempt->state = state;
    attempt->updatedAtMs = nowMs;
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db,
            "UPDATE attempt SET attempt_json=? WHERE job_id=? AND lease_id=?",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db, "prepare attempt update");
    const std::string json = attemptDispatchToJson(*attempt);
    sqlite3_bind_text(stmt, 1, json.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, jobId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 3, leaseId.c_str(), -1, SQLITE_TRANSIENT);
    const bool ok = sqlite3_step(stmt) == SQLITE_DONE;
    sqlite3_finalize(stmt);
    return ok;
}

} // namespace

SqliteStateStore::SqliteStateStore(const std::string& path)
{
    if (sqlite3_open(path.c_str(), &db_) != SQLITE_OK) {
        if (db_) {
            sqlite3_close(db_);
            db_ = nullptr;
        }
        return;
    }
    sqlite3_busy_timeout(db_, 5000);
    ensureSchema();
}

SqliteStateStore::~SqliteStateStore()
{
    if (db_)
        sqlite3_close(db_);
}

bool SqliteStateStore::exec(const std::string& sql)
{
    return execSql(db_, sql.c_str());
}

void SqliteStateStore::ensureSchema()
{
    exec("PRAGMA journal_mode=WAL");
    exec("CREATE TABLE IF NOT EXISTS flow ("
         "flow_id TEXT PRIMARY KEY,"
         "flow_json TEXT NOT NULL)");
    exec("CREATE TABLE IF NOT EXISTS flow_idempotency ("
         "key TEXT PRIMARY KEY,"
         "flow_id TEXT NOT NULL)");
    // Added after the first release; existing rows keep an empty digest and
    // are treated as legacy submissions.
    exec("ALTER TABLE flow_idempotency ADD COLUMN digest TEXT NOT NULL DEFAULT ''");
    exec("CREATE TABLE IF NOT EXISTS attempt_receipt ("
         "job_id TEXT NOT NULL,"
         "lease_id TEXT NOT NULL,"
         "job_json TEXT NOT NULL,"
         "PRIMARY KEY(job_id, lease_id))");
    exec("CREATE TABLE IF NOT EXISTS pending_flow ("
         "flow_id TEXT PRIMARY KEY)");
    exec("CREATE TABLE IF NOT EXISTS attempt ("
         "job_id TEXT NOT NULL,"
         "lease_id TEXT NOT NULL,"
         "flow_id TEXT NOT NULL,"
         "attempt_json TEXT NOT NULL,"
         "PRIMARY KEY(job_id, lease_id))");
    exec("CREATE INDEX IF NOT EXISTS idx_attempt_flow ON attempt(flow_id)");
    exec("CREATE TABLE IF NOT EXISTS usage_record ("
         "job_id TEXT NOT NULL,"
         "lease_id TEXT NOT NULL,"
         "usage_json TEXT NOT NULL,"
         "PRIMARY KEY(job_id, lease_id))");
    exec("CREATE TABLE IF NOT EXISTS usage_conflict ("
         "seq INTEGER PRIMARY KEY AUTOINCREMENT,"
         "flow_id TEXT NOT NULL,"
         "conflict_json TEXT NOT NULL)");
    exec("CREATE INDEX IF NOT EXISTS idx_usage_conflict_flow ON usage_conflict(flow_id)");
    // source+event_id is unique within one metering source, independent of
    // which attempt/flow tries to claim it.
    exec("CREATE TABLE IF NOT EXISTS usage_event ("
         "source TEXT NOT NULL,"
         "event_id TEXT NOT NULL,"
         "job_id TEXT NOT NULL,"
         "lease_id TEXT NOT NULL,"
         "PRIMARY KEY(source, event_id))");
    exec("CREATE TABLE IF NOT EXISTS job ("
         "job_id TEXT PRIMARY KEY,"
         "flow_id TEXT NOT NULL,"
         "job_json TEXT NOT NULL)");
    exec("CREATE INDEX IF NOT EXISTS idx_job_flow ON job(flow_id)");
    exec("CREATE TABLE IF NOT EXISTS event ("
         "seq INTEGER PRIMARY KEY AUTOINCREMENT,"
         "flow_id TEXT NOT NULL,"
         "event_json TEXT NOT NULL)");
    exec("CREATE INDEX IF NOT EXISTS idx_event_flow ON event(flow_id, seq)");
    exec("CREATE TABLE IF NOT EXISTS runner ("
         "runner_id TEXT PRIMARY KEY,"
         "runner_json TEXT NOT NULL)");
    exec("ALTER TABLE flow ADD COLUMN status TEXT NOT NULL DEFAULT ''");
    exec("ALTER TABLE job ADD COLUMN status TEXT NOT NULL DEFAULT ''");
    exec("ALTER TABLE job ADD COLUMN available_at_ms INTEGER NOT NULL DEFAULT 0");
    exec("CREATE INDEX IF NOT EXISTS idx_job_status_available ON job(status, available_at_ms)");
    exec("CREATE INDEX IF NOT EXISTS idx_job_flow ON job(flow_id)");
    exec("CREATE INDEX IF NOT EXISTS idx_flow_status ON flow(status)");

    // Backfill columns for databases created by earlier versions.
    try {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, "SELECT flow_id, flow_json FROM flow WHERE status=''",
                               -1, &stmt, nullptr) == SQLITE_OK) {
            std::vector<std::pair<std::string, std::string>> rows;
            while (sqlite3_step(stmt) == SQLITE_ROW)
                rows.emplace_back(textColumn(stmt, 0), textColumn(stmt, 1));
            sqlite3_finalize(stmt);
            for (const auto& row : rows) {
                const Flow flow = flowFromJson(parseJsonObject(row.second));
                sqlite3_stmt* update = nullptr;
                if (sqlite3_prepare_v2(db_, "UPDATE flow SET status=? WHERE flow_id=?",
                                       -1, &update, nullptr) == SQLITE_OK) {
                    sqlite3_bind_text(update, 1, flowStatusName(flow.status), -1, SQLITE_TRANSIENT);
                    sqlite3_bind_text(update, 2, row.first.c_str(), -1, SQLITE_TRANSIENT);
                    sqlite3_step(update);
                    sqlite3_finalize(update);
                }
            }
        }
        if (sqlite3_prepare_v2(db_, "SELECT job_id, job_json FROM job WHERE status=''",
                               -1, &stmt, nullptr) == SQLITE_OK) {
            std::vector<std::pair<std::string, std::string>> rows;
            while (sqlite3_step(stmt) == SQLITE_ROW)
                rows.emplace_back(textColumn(stmt, 0), textColumn(stmt, 1));
            sqlite3_finalize(stmt);
            for (const auto& row : rows) {
                const Job job = jobFromJson(parseJsonObject(row.second));
                sqlite3_stmt* update = nullptr;
                if (sqlite3_prepare_v2(db_, "UPDATE job SET status=?, available_at_ms=? WHERE job_id=?",
                                       -1, &update, nullptr) == SQLITE_OK) {
                    sqlite3_bind_text(update, 1, jobStatusName(job.status), -1, SQLITE_TRANSIENT);
                    sqlite3_bind_int64(update, 2, job.availableAtMs);
                    sqlite3_bind_text(update, 3, row.first.c_str(), -1, SQLITE_TRANSIENT);
                    sqlite3_step(update);
                    sqlite3_finalize(update);
                }
            }
        }
    } catch (const std::exception&) {
        // Best effort backfill; new writes always populate the columns.
    }
    try {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_,
                "SELECT job_id, lease_id, usage_json FROM usage_record",
                -1, &stmt, nullptr) == SQLITE_OK) {
            std::vector<std::tuple<std::string, std::string, std::string>> rows;
            while (sqlite3_step(stmt) == SQLITE_ROW)
                rows.emplace_back(textColumn(stmt, 0), textColumn(stmt, 1),
                                  textColumn(stmt, 2));
            sqlite3_finalize(stmt);
            for (const auto& row : rows) {
                UsageData usage;
                std::string error;
                if (!parseUsageJson(std::get<2>(row), usage, error))
                    continue;
                sqlite3_stmt* insert = nullptr;
                if (sqlite3_prepare_v2(db_,
                        "INSERT OR IGNORE INTO usage_event(source, event_id, job_id, lease_id) "
                        "VALUES(?, ?, ?, ?)",
                        -1, &insert, nullptr) == SQLITE_OK) {
                    sqlite3_bind_text(insert, 1, usage.source.c_str(), -1, SQLITE_TRANSIENT);
                    sqlite3_bind_text(insert, 2, usage.eventId.c_str(), -1, SQLITE_TRANSIENT);
                    sqlite3_bind_text(insert, 3, std::get<0>(row).c_str(), -1, SQLITE_TRANSIENT);
                    sqlite3_bind_text(insert, 4, std::get<1>(row).c_str(), -1, SQLITE_TRANSIENT);
                    sqlite3_step(insert);
                    sqlite3_finalize(insert);
                }
            }
        }
    } catch (const std::exception&) {
    }
}

void SqliteStateStore::createFlow(const Flow& flow)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "create flow");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "INSERT OR IGNORE INTO flow(flow_id, flow_json, status) VALUES(?, ?, ?)";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare flow insert");
    const std::string json = toJson(flow);
    sqlite3_bind_text(stmt, 1, flow.id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, json.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 3, flowStatusName(flow.status), -1, SQLITE_TRANSIENT);
    const bool inserted = sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db_) > 0;
    sqlite3_finalize(stmt);
    if (!inserted)
        throw std::runtime_error("flow already exists: " + flow.id);
}

void SqliteStateStore::createFlowBundle(const Flow& flow,
                                        const std::vector<Job>& jobs,
                                        const std::vector<Event>& events,
                                        const std::string& idempotencyKey,
                                        const std::string& requestDigest)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "create flow bundle");
    if (!exec("BEGIN IMMEDIATE"))
        throwSqlite(db_, "begin flow bundle");
    try {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(
                db_, "INSERT INTO flow(flow_id, flow_json, status) VALUES(?, ?, ?)",
                -1, &stmt, nullptr) != SQLITE_OK)
            throwSqlite(db_, "prepare flow bundle flow");
        const std::string flowJson = toJson(flow);
        sqlite3_bind_text(stmt, 1, flow.id.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, flowJson.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 3, flowStatusName(flow.status), -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            throwSqlite(db_, "insert flow bundle flow");
        }
        sqlite3_finalize(stmt);

        if (!idempotencyKey.empty()) {
            if (sqlite3_prepare_v2(
                    db_,
                    "INSERT INTO flow_idempotency(key, flow_id, digest) VALUES(?, ?, ?)",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare flow bundle key");
            sqlite3_bind_text(stmt, 1, idempotencyKey.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, flow.id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 3, requestDigest.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throwSqlite(db_, "insert flow bundle key");
            }
            sqlite3_finalize(stmt);
        }

        for (const Job& job : jobs) {
            if (sqlite3_prepare_v2(
                    db_,
                    "INSERT INTO job(job_id, flow_id, job_json, status, available_at_ms) VALUES(?, ?, ?, ?, ?)",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare flow bundle job");
            const std::string jobJson = toJson(job);
            sqlite3_bind_text(stmt, 1, job.id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, job.flowId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 3, jobJson.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 4, jobStatusName(job.status), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int64(stmt, 5, job.availableAtMs);
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throwSqlite(db_, "insert flow bundle job");
            }
            sqlite3_finalize(stmt);
        }

        for (const Event& event : events) {
            if (sqlite3_prepare_v2(
                    db_, "INSERT INTO event(flow_id, event_json) VALUES(?, ?)",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare flow bundle event");
            Event stored = event;
            stored.seq = 0;
            const std::string eventJson = toJson(stored);
            sqlite3_bind_text(stmt, 1, event.flowId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, eventJson.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throwSqlite(db_, "insert flow bundle event");
            }
            sqlite3_finalize(stmt);
            stored.seq = static_cast<std::uint64_t>(sqlite3_last_insert_rowid(db_));
            const std::string storedJson = toJson(stored);
            if (sqlite3_prepare_v2(
                    db_, "UPDATE event SET event_json=? WHERE seq=?",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare flow bundle event update");
            sqlite3_bind_text(stmt, 1, storedJson.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(stored.seq));
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throwSqlite(db_, "update flow bundle event");
            }
            sqlite3_finalize(stmt);
        }

        if (!exec("COMMIT"))
            throwSqlite(db_, "commit flow bundle");
    } catch (...) {
        exec("ROLLBACK");
        throw;
    }
}

std::vector<Flow> SqliteStateStore::listFlows() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list flows");
    std::vector<Flow> result;
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_, "SELECT flow_id FROM flow", -1, &stmt, nullptr)
        != SQLITE_OK)
        throwSqlite(db_, "prepare list flows");
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto flow = readFlow(db_, textColumn(stmt, 0));
        if (flow)
            result.push_back(*flow);
    }
    sqlite3_finalize(stmt);
    return result;
}

std::optional<Flow> SqliteStateStore::getFlow(const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "get flow");
    return readFlow(db_, flowId);
}

void SqliteStateStore::updateFlow(const Flow& flow)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "update flow");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "UPDATE flow SET flow_json=?, status=? WHERE flow_id=?";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare flow update");
    const std::string json = toJson(flow);
    sqlite3_bind_text(stmt, 1, json.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, flowStatusName(flow.status), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 3, flow.id.c_str(), -1, SQLITE_TRANSIENT);
    const bool updated = sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db_) > 0;
    sqlite3_finalize(stmt);
    if (!updated)
        throw std::runtime_error("flow not found: " + flow.id);
}

bool SqliteStateStore::findFlowRequest(const std::string& key,
                                       Flow& flow,
                                       std::string& requestDigest) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "find flow idempotency");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT flow_id, digest FROM flow_idempotency WHERE key=?";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare idempotency read");
    sqlite3_bind_text(stmt, 1, key.c_str(), -1, SQLITE_TRANSIENT);
    std::string flowId;
    requestDigest.clear();
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        flowId = textColumn(stmt, 0);
        requestDigest = textColumn(stmt, 1);
    }
    sqlite3_finalize(stmt);
    if (flowId.empty())
        return false;
    const auto stored = readFlow(db_, flowId);
    if (!stored)
        return false;
    flow = *stored;
    return true;
}

std::optional<Flow> SqliteStateStore::findFlowByIdempotencyKey(
    const std::string& key) const
{
    Flow flow;
    std::string digest;
    if (!findFlowRequest(key, flow, digest))
        return std::nullopt;
    return flow;
}

void SqliteStateStore::saveFlowIdempotencyKey(const std::string& key,
                                              const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "save flow idempotency");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "INSERT OR REPLACE INTO flow_idempotency(key, flow_id) VALUES(?, ?)";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare idempotency insert");
    sqlite3_bind_text(stmt, 1, key.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, flowId.c_str(), -1, SQLITE_TRANSIENT);
    if (sqlite3_step(stmt) != SQLITE_DONE)
        throwSqlite(db_, "insert idempotency key");
    sqlite3_finalize(stmt);
}

void SqliteStateStore::createJob(const Job& job)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "create job");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "INSERT OR IGNORE INTO job(job_id, flow_id, job_json, status, available_at_ms) VALUES(?, ?, ?, ?, ?)";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare job insert");
    const std::string json = toJson(job);
    sqlite3_bind_text(stmt, 1, job.id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, job.flowId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 3, json.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 4, jobStatusName(job.status), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, 5, job.availableAtMs);
    const bool inserted = sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db_) > 0;
    sqlite3_finalize(stmt);
    if (!inserted)
        throw std::runtime_error("job already exists: " + job.id);
}

std::optional<Job> SqliteStateStore::getJob(const std::string& jobId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "get job");
    return readJob(db_, jobId);
}

void SqliteStateStore::updateJob(const Job& job)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "update job");
    if (!writeJob(db_, job) || sqlite3_changes(db_) == 0)
        throw std::runtime_error("job not found: " + job.id);
}

std::vector<Job> SqliteStateStore::listJobs() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list jobs");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT job_json FROM job";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare job list");
    std::vector<Job> jobs;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        jobs.push_back(jobFromJson(document));
    }
    sqlite3_finalize(stmt);
    std::sort(jobs.begin(), jobs.end(), [](const Job& left, const Job& right) {
        if (left.createdAtMs != right.createdAtMs)
            return left.createdAtMs < right.createdAtMs;
        return left.id < right.id;
    });
    return jobs;
}

std::vector<Job> SqliteStateStore::listJobs(const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list flow jobs");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT job_json FROM job WHERE flow_id=?";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare flow job list");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    std::vector<Job> jobs;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        jobs.push_back(jobFromJson(document));
    }
    sqlite3_finalize(stmt);
    std::sort(jobs.begin(), jobs.end(), [](const Job& left, const Job& right) {
        if (left.createdAtMs != right.createdAtMs)
            return left.createdAtMs < right.createdAtMs;
        return left.id < right.id;
    });
    return jobs;
}

namespace {
std::vector<Job> queryJobsByStatus(sqlite3* db, const char* sql, Timestamp nowMs)
{
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db, "prepare job status filter");
    if (nowMs >= 0)
        sqlite3_bind_int64(stmt, 1, nowMs);
    std::vector<Job> jobs;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        jobs.push_back(jobFromJson(document));
    }
    sqlite3_finalize(stmt);
    return jobs;
}
} // namespace

std::vector<Job> SqliteStateStore::listRunningJobs() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list running jobs");
    return queryJobsByStatus(db_, "SELECT job_json FROM job WHERE status='running'", -1);
}

std::vector<Job> SqliteStateStore::listFailedJobs() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list failed jobs");
    return queryJobsByStatus(db_, "SELECT job_json FROM job WHERE status='failed'", -1);
}

std::vector<Job> SqliteStateStore::listQueuedJobs(Timestamp nowMs) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list queued jobs");
    return queryJobsByStatus(
        db_,
        "SELECT job_json FROM job WHERE status='queued' AND available_at_ms <= ?",
        nowMs);
}

std::vector<Flow> SqliteStateStore::listNonTerminalFlows() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list active flows");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "SELECT flow_json FROM flow WHERE status IN ('queued','running')",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare flow filter");
    std::vector<Flow> flows;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        flows.push_back(flowFromJson(document));
    }
    sqlite3_finalize(stmt);
    return flows;
}

bool SqliteStateStore::tryMarkRunning(const std::string& jobId,
                                      const std::string& runnerId,
                                      const std::string& leaseId,
                                      Timestamp nowMs,
                                      Timestamp leaseMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "mark running");
    if (!exec("BEGIN IMMEDIATE"))
        throwSqlite(db_, "begin mark running");
    try {
        auto stored = readJob(db_, jobId);
        if (!stored || stored->status != JobStatus::Queued
            || nowMs < stored->availableAtMs
            || stored->attempts >= stored->maxAttempts) {
            exec("ROLLBACK");
            return false;
        }
        Job job = *stored;
        job.status = JobStatus::Running;
        ++job.attempts;
        if (job.startedAtMs == 0)
            job.startedAtMs = nowMs;
        job.leaseOwner = runnerId;
        job.leaseId = leaseId;
        job.leaseExpiresAtMs = nowMs + leaseMs;
        job.updatedAtMs = nowMs;
        if (!writeJob(db_, job))
            throwSqlite(db_, "write running job");
        {
            AttemptDispatch dispatch;
            dispatch.jobId = job.id;
            dispatch.flowId = job.flowId;
            dispatch.nodeId = job.nodeId;
            dispatch.leaseId = leaseId;
            dispatch.runnerId = runnerId;
            dispatch.runtime = job.runtime;
            dispatch.model = job.model;
            dispatch.startedAtMs = nowMs;
            dispatch.updatedAtMs = nowMs;
            dispatch.state = "leased";
            sqlite3_stmt* attemptStmt = nullptr;
            if (sqlite3_prepare_v2(
                    db_,
                    "INSERT OR REPLACE INTO attempt(job_id, lease_id, flow_id, attempt_json) "
                    "VALUES(?, ?, ?, ?)",
                    -1, &attemptStmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare attempt insert");
            const std::string attemptJson = attemptDispatchToJson(dispatch);
            sqlite3_bind_text(attemptStmt, 1, job.id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(attemptStmt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(attemptStmt, 3, job.flowId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(attemptStmt, 4, attemptJson.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(attemptStmt) != SQLITE_DONE) {
                sqlite3_finalize(attemptStmt);
                throwSqlite(db_, "insert attempt");
            }
            sqlite3_finalize(attemptStmt);
        }
        if (!exec("COMMIT"))
            throwSqlite(db_, "commit mark running");
        return true;
    } catch (...) {
        exec("ROLLBACK");
        throw;
    }
}

bool SqliteStateStore::tryCompleteJob(const std::string& jobId,
                                      const std::string& runnerId,
                                      const std::string& leaseId,
                                      bool success,
                                      const std::string& resultUri,
                                      const std::string& resultSha256,
                                      std::int64_t resultSize,
                                      const std::map<std::string, std::string>& outputs,
                                      const std::map<std::string, std::string>& outputHashes,
                                      const std::map<std::string, std::int64_t>& outputSizes,
                                      const std::string& completionDigest,
                                      Timestamp retryAvailableAtMs,
                                      const std::string& error,
                                      Timestamp nowMs,
                                      const Event& completionEvent,
                                      bool markFlowPending)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "complete job");
    if (!exec("BEGIN IMMEDIATE"))
        throwSqlite(db_, "begin complete");
    try {
        auto stored = readJob(db_, jobId);
        if (!stored || stored->status != JobStatus::Running
            || stored->leaseOwner != runnerId
            || (!stored->leaseId.empty() && stored->leaseId != leaseId)
            || nowMs >= stored->leaseExpiresAtMs) {
            exec("ROLLBACK");
            return false;
        }
        Job job = *stored;
        if (success) {
            job.status = JobStatus::Succeeded;
        } else if (retryAvailableAtMs > 0) {
            // Failure and the next run time land in the same transaction.
            job.status = JobStatus::Queued;
        } else {
            job.status = JobStatus::Failed;
        }
        job.resultUri = success ? resultUri : std::string{};
        job.resultSha256 = success ? resultSha256 : std::string{};
        job.resultSize = success ? resultSize : -1;
        job.outputs = success ? outputs : std::map<std::string, std::string>{};
        job.outputHashes = success ? outputHashes : std::map<std::string, std::string>{};
        job.outputSizes = success ? outputSizes : std::map<std::string, std::int64_t>{};
        job.completionDigest = (!success && retryAvailableAtMs > 0)
            ? std::string{} : completionDigest;
        job.error = success ? std::string{} : error;
        job.finishedAtMs = success || retryAvailableAtMs == 0 ? nowMs : 0;
        job.availableAtMs = (!success && retryAvailableAtMs > 0)
            ? retryAvailableAtMs : job.availableAtMs;
        job.updatedAtMs = nowMs;
        job.leaseOwner.clear();
        job.completedLeaseId = leaseId;
        job.leaseId.clear();
        job.leaseExpiresAtMs = 0;
        if (!writeJob(db_, job))
            throwSqlite(db_, "write completed job");
        {
            sqlite3_stmt* receipt = nullptr;
            if (sqlite3_prepare_v2(
                    db_,
                    "INSERT OR IGNORE INTO attempt_receipt(job_id, lease_id, job_json) "
                    "VALUES(?, ?, ?)",
                    -1, &receipt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare attempt receipt");
            sqlite3_bind_text(receipt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(receipt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
            Job receiptJob = job;
            receiptJob.completionDigest = completionDigest;
            const std::string jobJson = toJson(receiptJob);
            sqlite3_bind_text(receipt, 3, jobJson.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(receipt) != SQLITE_DONE) {
                sqlite3_finalize(receipt);
                throwSqlite(db_, "insert attempt receipt");
            }
            sqlite3_finalize(receipt);
        }
        if (!completionEvent.id.empty()) {
            sqlite3_stmt* eventStmt = nullptr;
            if (sqlite3_prepare_v2(
                    db_, "INSERT INTO event(flow_id, event_json) VALUES(?, ?)",
                    -1, &eventStmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare completion event");
            Event storedEvent = completionEvent;
            storedEvent.seq = 0;
            const std::string eventJson = toJson(storedEvent);
            sqlite3_bind_text(eventStmt, 1, storedEvent.flowId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(eventStmt, 2, eventJson.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(eventStmt) != SQLITE_DONE) {
                sqlite3_finalize(eventStmt);
                throwSqlite(db_, "insert completion event");
            }
            sqlite3_finalize(eventStmt);
            const std::uint64_t seq = static_cast<std::uint64_t>(
                sqlite3_last_insert_rowid(db_));
            storedEvent.seq = seq;
            const std::string storedJson = toJson(storedEvent);
            if (sqlite3_prepare_v2(
                    db_, "UPDATE event SET event_json=? WHERE seq=?",
                    -1, &eventStmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare completion event update");
            sqlite3_bind_text(eventStmt, 1, storedJson.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int64(eventStmt, 2, static_cast<sqlite3_int64>(seq));
            if (sqlite3_step(eventStmt) != SQLITE_DONE) {
                sqlite3_finalize(eventStmt);
                throwSqlite(db_, "update completion event");
            }
            sqlite3_finalize(eventStmt);
        }
        if (markFlowPending) {
            sqlite3_stmt* pending = nullptr;
            if (sqlite3_prepare_v2(
                    db_, "INSERT OR IGNORE INTO pending_flow(flow_id) VALUES(?)",
                    -1, &pending, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare pending flow");
            sqlite3_bind_text(pending, 1, job.flowId.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(pending) != SQLITE_DONE) {
                sqlite3_finalize(pending);
                throwSqlite(db_, "insert pending flow");
            }
            sqlite3_finalize(pending);
        }
        writeAttemptState(db_, jobId, leaseId, "completed", nowMs);
        if (!exec("COMMIT"))
            throwSqlite(db_, "commit complete");
        return true;
    } catch (...) {
        exec("ROLLBACK");
        throw;
    }
}

bool SqliteStateStore::tryHeartbeatJob(const std::string& jobId,
                                       const std::string& runnerId,
                                       const std::string& leaseId,
                                       Timestamp nowMs,
                                       Timestamp leaseMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "heartbeat job");
    if (!exec("BEGIN IMMEDIATE"))
        throwSqlite(db_, "begin heartbeat");
    try {
        auto stored = readJob(db_, jobId);
        if (!stored || stored->status != JobStatus::Running
            || stored->leaseOwner != runnerId
            || (!stored->leaseId.empty() && stored->leaseId != leaseId)
            || nowMs >= stored->leaseExpiresAtMs) {
            exec("ROLLBACK");
            return false;
        }
        Job job = *stored;
        job.leaseExpiresAtMs = nowMs + leaseMs;
        ++job.leaseRenewSeq;
        job.updatedAtMs = nowMs;
        if (!writeJob(db_, job))
            throwSqlite(db_, "write heartbeat job");
        if (!exec("COMMIT"))
            throwSqlite(db_, "commit heartbeat");
        return true;
    } catch (...) {
        exec("ROLLBACK");
        throw;
    }
}

bool SqliteStateStore::tryReclaimExpired(const std::string& jobId,
                                         Timestamp nowMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "reclaim job");
    if (!exec("BEGIN IMMEDIATE"))
        throwSqlite(db_, "begin reclaim");
    try {
        auto stored = readJob(db_, jobId);
        if (!stored || stored->status != JobStatus::Running
            || nowMs < stored->leaseExpiresAtMs) {
            exec("ROLLBACK");
            return false;
        }
        Job job = *stored;
        const std::string expiredLease = job.leaseId;
        job.status = JobStatus::Queued;
        job.leaseOwner.clear();
        job.leaseId.clear();
        job.completedLeaseId.clear();
        job.leaseExpiresAtMs = 0;
        job.availableAtMs = nowMs;
        job.updatedAtMs = nowMs;
        if (!writeJob(db_, job))
            throwSqlite(db_, "write reclaimed job");
        if (!expiredLease.empty())
            writeAttemptState(db_, jobId, expiredLease, "expired", nowMs);
        if (!exec("COMMIT"))
            throwSqlite(db_, "commit reclaim");
        return true;
    } catch (...) {
        exec("ROLLBACK");
        throw;
    }
}

bool SqliteStateStore::findAttemptReceipt(const std::string& jobId,
                                          const std::string& leaseId,
                                          Job& out) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "find attempt receipt");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(
            db_,
            "SELECT job_json FROM attempt_receipt WHERE job_id=? AND lease_id=?",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare receipt read");
    sqlite3_bind_text(stmt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
    bool found = false;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        out = jobFromJson(parseJsonObject(textColumn(stmt, 0)));
        found = true;
    }
    sqlite3_finalize(stmt);
    return found;
}

void SqliteStateStore::markFlowPending(const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "mark pending flow");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(
            db_, "INSERT OR IGNORE INTO pending_flow(flow_id) VALUES(?)",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare pending flow");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    if (sqlite3_step(stmt) != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        throwSqlite(db_, "insert pending flow");
    }
    sqlite3_finalize(stmt);
}

std::vector<std::string> SqliteStateStore::listPendingFlows() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list pending flows");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(
            db_, "SELECT flow_id FROM pending_flow", -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare pending flow list");
    std::vector<std::string> flows;
    while (sqlite3_step(stmt) == SQLITE_ROW)
        flows.push_back(textColumn(stmt, 0));
    sqlite3_finalize(stmt);
    return flows;
}

void SqliteStateStore::clearFlowPending(const std::string& flowId)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "clear pending flow");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(
            db_, "DELETE FROM pending_flow WHERE flow_id=?", -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare pending flow delete");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    if (sqlite3_step(stmt) != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        throwSqlite(db_, "delete pending flow");
    }
    sqlite3_finalize(stmt);
}

void SqliteStateStore::appendEvent(const Event& event)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "append event");
    if (!exec("BEGIN IMMEDIATE"))
        throwSqlite(db_, "begin append event");
    try {
        sqlite3_stmt* stmt = nullptr;
        const char* sql = "INSERT INTO event(flow_id, event_json) VALUES(?, ?)";
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
            throwSqlite(db_, "prepare event insert");
        Event stored = event;
        stored.seq = 0;
        const std::string json = toJson(stored);
        sqlite3_bind_text(stmt, 1, event.flowId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, json.c_str(), -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            throwSqlite(db_, "insert event");
        }
        sqlite3_finalize(stmt);

        const std::uint64_t seq = static_cast<std::uint64_t>(
            sqlite3_last_insert_rowid(db_));
        stored.seq = seq;
        const std::string storedJson = toJson(stored);
        const char* update = "UPDATE event SET event_json=? WHERE seq=?";
        if (sqlite3_prepare_v2(db_, update, -1, &stmt, nullptr) != SQLITE_OK)
            throwSqlite(db_, "prepare event update");
        sqlite3_bind_text(stmt, 1, storedJson.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(seq));
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            throwSqlite(db_, "update event");
        }
        sqlite3_finalize(stmt);
        if (!exec("COMMIT"))
            throwSqlite(db_, "commit append event");
    } catch (...) {
        exec("ROLLBACK");
        throw;
    }
}

std::vector<Event> SqliteStateStore::listEvents(const std::string& flowId,
                                                std::uint64_t afterSeq) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list events");

    sqlite3_stmt* stmt = nullptr;
    const char* sql =
        "SELECT event_json FROM event WHERE flow_id=? AND seq>? ORDER BY seq";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare event list");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(afterSeq));
    std::vector<Event> events;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        if (auto event = readEvent(stmt))
            events.push_back(std::move(*event));
    }
    sqlite3_finalize(stmt);
    return events;
}

void SqliteStateStore::upsertRunner(const RunnerInfo& runner)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "upsert runner");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "INSERT OR REPLACE INTO runner(runner_id, runner_json) VALUES(?, ?)";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare runner insert");
    const std::string json = toJson(runner);
    sqlite3_bind_text(stmt, 1, runner.id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, json.c_str(), -1, SQLITE_TRANSIENT);
    if (sqlite3_step(stmt) != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        throwSqlite(db_, "insert runner");
    }
    sqlite3_finalize(stmt);
}

std::vector<RunnerInfo> SqliteStateStore::listRunners() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list runners");

    sqlite3_stmt* stmt = nullptr;
    const char* sql = "SELECT runner_json FROM runner ORDER BY runner_id";
    if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare runner list");
    std::vector<RunnerInfo> runners;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        const auto document = parseJsonObject(textColumn(stmt, 0));
        runners.push_back(runnerInfoFromJson(document));
    }
    sqlite3_finalize(stmt);
    return runners;
}


std::optional<AttemptDispatch> SqliteStateStore::findAttemptDispatch(
    const std::string& jobId, const std::string& leaseId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "find attempt dispatch");
    return readAttempt(db_, jobId, leaseId);
}

std::vector<AttemptDispatch> SqliteStateStore::listAttemptDispatches(
    const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list attempt dispatches");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "SELECT attempt_json FROM attempt WHERE flow_id=?",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare attempt list");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    std::vector<AttemptDispatch> result;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        AttemptDispatch dispatch;
        if (attemptDispatchFromJson(textColumn(stmt, 0), dispatch))
            result.push_back(std::move(dispatch));
    }
    sqlite3_finalize(stmt);
    std::sort(result.begin(), result.end(),
              [](const AttemptDispatch& left, const AttemptDispatch& right) {
                  if (left.startedAtMs != right.startedAtMs)
                      return left.startedAtMs < right.startedAtMs;
                  if (left.jobId != right.jobId)
                      return left.jobId < right.jobId;
                  return left.leaseId < right.leaseId;
              });
    return result;
}

void SqliteStateStore::markAttemptState(const std::string& jobId,
                                        const std::string& leaseId,
                                        const std::string& state,
                                        Timestamp nowMs)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "mark attempt state");
    writeAttemptState(db_, jobId, leaseId, state, nowMs);
}

UsageRecordOutcome SqliteStateStore::recordAttemptUsage(
    const std::string& jobId,
    const std::string& leaseId,
    const std::string& runnerId,
    const UsageData& input,
    Timestamp nowMs,
    UsageConflict* conflict,
    std::string* error)
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (error)
        error->clear();
    if (!db_)
        throwSqlite(db_, "record attempt usage");
    const auto attempt = readAttempt(db_, jobId, leaseId);
    if (!attempt)
        return UsageRecordOutcome::NotFound;
    if (attempt->runnerId != runnerId)
        return UsageRecordOutcome::WrongExecutor;
    UsageData incoming = input;
    if (incoming.model.empty())
        incoming.model = attempt->model;
    incoming.receivedAtMs = nowMs;
    std::string validationError;
    if (!validateUsageData(incoming, validationError)) {
        if (error)
            *error = validationError;
        return UsageRecordOutcome::Invalid;
    }

    bool hasExisting = false;
    bool usageRowExists = false;
    UsageData existing;
    {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_,
                "SELECT usage_json FROM usage_record WHERE job_id=? AND lease_id=?",
                -1, &stmt, nullptr) != SQLITE_OK)
            throwSqlite(db_, "prepare usage read");
        sqlite3_bind_text(stmt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            usageRowExists = true;
            std::string ignored;
            if (parseUsageJson(textColumn(stmt, 0), existing, ignored))
                hasExisting = true;
        }
        sqlite3_finalize(stmt);
    }
    if (usageRowExists && !hasExisting) {
        if (error)
            *error = "existing usage record is unreadable; manual review required";
        return UsageRecordOutcome::UnreadableExisting;
    }
    UsageConflict localConflict;
    UsageRecordOutcome outcome = UsageRecordOutcome::Recorded;
    bool eventConflict = false;
    if (!hasExisting) {
        sqlite3_stmt* ownerStmt = nullptr;
        if (sqlite3_prepare_v2(db_,
                "SELECT job_id, lease_id FROM usage_event WHERE source=? AND event_id=?",
                -1, &ownerStmt, nullptr) != SQLITE_OK)
            throwSqlite(db_, "prepare usage event owner");
        sqlite3_bind_text(ownerStmt, 1, incoming.source.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(ownerStmt, 2, incoming.eventId.c_str(), -1, SQLITE_TRANSIENT);
        if (sqlite3_step(ownerStmt) == SQLITE_ROW) {
            const std::string ownerJob = textColumn(ownerStmt, 0);
            const std::string ownerLease = textColumn(ownerStmt, 1);
            if (ownerJob != jobId || ownerLease != leaseId) {
                localConflict = makeEventAttributionConflict(
                    *attempt, incoming, nowMs);
                outcome = UsageRecordOutcome::Conflict;
                eventConflict = true;
            }
        }
        sqlite3_finalize(ownerStmt);
    }
    if (!eventConflict) {
        outcome = compareUsageReport(
            *attempt, existing, hasExisting, incoming, nowMs, localConflict);
    }
    if (conflict)
        *conflict = localConflict;
    if (outcome == UsageRecordOutcome::Recorded) {
        if (!exec("BEGIN IMMEDIATE"))
            throwSqlite(db_, "begin record usage");
        try {
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db_,
                    "INSERT OR REPLACE INTO usage_record(job_id, lease_id, usage_json) "
                    "VALUES(?, ?, ?)",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare usage insert");
            const std::string json = usageDataToJson(incoming);
            sqlite3_bind_text(stmt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 3, json.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throwSqlite(db_, "insert usage");
            }
            sqlite3_finalize(stmt);
            if (sqlite3_prepare_v2(db_,
                    "INSERT OR IGNORE INTO usage_event(source, event_id, job_id, lease_id) "
                    "VALUES(?, ?, ?, ?)",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare usage event insert");
            sqlite3_bind_text(stmt, 1, incoming.source.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, incoming.eventId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 3, jobId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 4, leaseId.c_str(), -1, SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throwSqlite(db_, "insert usage event");
            }
            sqlite3_finalize(stmt);
            if (!exec("COMMIT"))
                throwSqlite(db_, "commit record usage");
        } catch (...) {
            exec("ROLLBACK");
            throw;
        }
        return outcome;
    }
    if (outcome == UsageRecordOutcome::Conflict) {
        bool duplicateConflict = false;
        {
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db_,
                    "SELECT conflict_json FROM usage_conflict WHERE flow_id=?",
                    -1, &stmt, nullptr) != SQLITE_OK)
                throwSqlite(db_, "prepare conflict scan");
            sqlite3_bind_text(stmt, 1, attempt->flowId.c_str(), -1, SQLITE_TRANSIENT);
            while (sqlite3_step(stmt) == SQLITE_ROW) {
                UsageConflict stored;
                if (!usageConflictFromJson(textColumn(stmt, 0), stored))
                    continue;
                if (stored.jobId == localConflict.jobId
                    && stored.leaseId == localConflict.leaseId
                    && stored.reason == localConflict.reason
                    && stored.existingSource == localConflict.existingSource
                    && stored.existingEventId == localConflict.existingEventId
                    && stored.incomingSource == localConflict.incomingSource
                    && stored.incomingEventId == localConflict.incomingEventId
                    && stored.incomingFingerprint == localConflict.incomingFingerprint) {
                    duplicateConflict = true;
                    break;
                }
            }
            sqlite3_finalize(stmt);
        }
        if (!duplicateConflict) {
            if (!exec("BEGIN IMMEDIATE"))
                throwSqlite(db_, "begin conflict insert");
            try {
                sqlite3_stmt* stmt = nullptr;
                if (sqlite3_prepare_v2(db_,
                        "INSERT INTO usage_conflict(flow_id, conflict_json) VALUES(?, ?)",
                        -1, &stmt, nullptr) != SQLITE_OK)
                    throwSqlite(db_, "prepare conflict insert");
                const std::string json = usageConflictToJson(localConflict);
                sqlite3_bind_text(stmt, 1, attempt->flowId.c_str(), -1, SQLITE_TRANSIENT);
                sqlite3_bind_text(stmt, 2, json.c_str(), -1, SQLITE_TRANSIENT);
                if (sqlite3_step(stmt) != SQLITE_DONE) {
                    sqlite3_finalize(stmt);
                    throwSqlite(db_, "insert conflict");
                }
                sqlite3_finalize(stmt);
                if (!exec("COMMIT"))
                    throwSqlite(db_, "commit conflict insert");
            } catch (...) {
                exec("ROLLBACK");
                throw;
            }
        }
    }
    return outcome;
}

UsageReadStatus SqliteStateStore::readAttemptUsage(
    const std::string& jobId,
    const std::string& leaseId,
    UsageData& out,
    std::string* error) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (error)
        error->clear();
    if (!db_)
        throwSqlite(db_, "find attempt usage");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "SELECT usage_json FROM usage_record WHERE job_id=? AND lease_id=?",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare usage read");
    sqlite3_bind_text(stmt, 1, jobId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, leaseId.c_str(), -1, SQLITE_TRANSIENT);
    UsageReadStatus status = UsageReadStatus::Missing;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        std::string parseError;
        if (parseUsageJson(textColumn(stmt, 0), out, parseError)) {
            status = UsageReadStatus::Recorded;
        } else {
            status = UsageReadStatus::Unreadable;
            if (error)
                *error = "existing usage record is unreadable; manual review required";
        }
    }
    sqlite3_finalize(stmt);
    return status;
}

std::vector<UsageConflict> SqliteStateStore::listUsageConflicts(
    const std::string& flowId) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    if (!db_)
        throwSqlite(db_, "list usage conflicts");
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "SELECT conflict_json FROM usage_conflict WHERE flow_id=? ORDER BY seq",
            -1, &stmt, nullptr) != SQLITE_OK)
        throwSqlite(db_, "prepare conflict list");
    sqlite3_bind_text(stmt, 1, flowId.c_str(), -1, SQLITE_TRANSIENT);
    std::vector<UsageConflict> result;
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        UsageConflict conflict;
        if (usageConflictFromJson(textColumn(stmt, 0), conflict))
            result.push_back(std::move(conflict));
    }
    sqlite3_finalize(stmt);
    return result;
}

} // namespace takt::agent
