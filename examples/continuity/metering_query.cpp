#include "app_store.hpp"

#include <sqlite3.h>

#include <cstdio>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace continuity {
namespace {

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
        if (error)
            *error = "database is not open";
        return false;
    }
    if (sqlite3_prepare_v2(db, sql.c_str(), -1, &out.stmt, nullptr) != SQLITE_OK) {
        if (error)
            *error = sqlite3_errmsg(db);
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

bool colNull(sqlite3_stmt* stmt, int index)
{
    return sqlite3_column_type(stmt, index) == SQLITE_NULL;
}

} // namespace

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

} // namespace continuity
