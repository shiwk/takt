#include "takt/agent/usage.hpp"

#include <rapidjson/error/en.h>
#include <rapidjson/reader.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <set>
#include <stdexcept>

namespace takt::agent {
namespace {

using Json = rapidjson::Value;

void addString(Json& object, const char* key, const std::string& value,
               rapidjson::Document::AllocatorType& allocator)
{
    Json name(key, allocator);
    Json text(value.c_str(), static_cast<rapidjson::SizeType>(value.size()),
              allocator);
    object.AddMember(name, text, allocator);
}

void addInt64(Json& object, const char* key, std::int64_t value,
              rapidjson::Document::AllocatorType& allocator)
{
    Json name(key, allocator);
    object.AddMember(name, value, allocator);
}

std::string jsonString(const rapidjson::Value& object, const char* key)
{
    if (!object.IsObject())
        return {};
    const auto it = object.FindMember(key);
    if (it == object.MemberEnd() || !it->value.IsString())
        return {};
    return std::string(it->value.GetString(), it->value.GetStringLength());
}

bool isNonNegativeInteger(const rapidjson::Value& value, std::int64_t& result)
{
    if (value.IsInt64()) {
        const std::int64_t parsed = value.GetInt64();
        if (parsed < 0)
            return false;
        result = parsed;
        return true;
    }
    if (value.IsUint64()) {
        const std::uint64_t parsed = value.GetUint64();
        if (parsed > static_cast<std::uint64_t>(kMaxUsageValue))
            return false;
        result = static_cast<std::int64_t>(parsed);
        return true;
    }
    return false;
}

bool validMeasure(const std::string& measure)
{
    return measure == "measured" || measure == "estimated"
        || measure == "partial" || measure == "unknown";
}

bool validText(const std::string& value)
{
    return !value.empty() && value.size() <= kMaxUsageText;
}

bool hasControlChar(const std::string& value)
{
    for (unsigned char c : value) {
        if (c < 0x20 || c == 0x7f)
            return true;
    }
    return false;
}

class DuplicateKeyHandler final
    : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, DuplicateKeyHandler> {
public:
    bool StartObject()
    {
        objects_.emplace_back();
        return true;
    }
    bool EndObject(rapidjson::SizeType)
    {
        if (!objects_.empty())
            objects_.pop_back();
        return true;
    }
    bool StartArray() { return true; }
    bool EndArray(rapidjson::SizeType) { return true; }
    bool Key(const char* str, rapidjson::SizeType length, bool)
    {
        if (objects_.empty())
            return true;
        const std::string key(str, length);
        if (!objects_.back().insert(key).second && duplicate_.empty())
            duplicate_ = key;
        return true;
    }
    bool Null() { return true; }
    bool Bool(bool) { return true; }
    bool Int(int) { return true; }
    bool Uint(unsigned) { return true; }
    bool Int64(std::int64_t) { return true; }
    bool Uint64(std::uint64_t) { return true; }
    bool Double(double) { return true; }
    bool RawNumber(const char*, rapidjson::SizeType, bool) { return true; }
    bool String(const char*, rapidjson::SizeType, bool) { return true; }

    const std::string& duplicate() const { return duplicate_; }

private:
    std::vector<std::set<std::string>> objects_;
    std::string duplicate_;
};

} // namespace

std::string usageMeasureName(const std::string& measure)
{
    return validMeasure(measure) ? measure : "unknown";
}

bool validateUsageData(const UsageData& usage, std::string& error)
{
    if (!validText(usage.source)) {
        error = "source must be a non-empty string up to 256 bytes";
        return false;
    }
    if (!validText(usage.eventId)) {
        error = "event_id must be a non-empty string up to 256 bytes";
        return false;
    }
    if (!validText(usage.unit)) {
        error = "unit must be a non-empty string up to 256 bytes";
        return false;
    }
    if (!validMeasure(usage.measure)) {
        error = "measure must be measured, estimated, partial or unknown";
        return false;
    }
    if (usage.model.size() > kMaxUsageText || usage.currency.size() > kMaxUsageText) {
        error = "model or currency is too long";
        return false;
    }
    if (hasControlChar(usage.source) || hasControlChar(usage.eventId)
        || hasControlChar(usage.unit) || hasControlChar(usage.model)
        || hasControlChar(usage.currency)) {
        error = "usage identifiers must not contain control characters";
        return false;
    }
    if (usage.measure == "unknown") {
        if (usage.hasTotal) {
            error = "unknown usage must not carry a total";
            return false;
        }
    } else {
        if (!usage.hasTotal) {
            error = "total is required for " + usage.measure + " usage";
            return false;
        }
        if (usage.total < 0 || usage.total > kMaxUsageValue) {
            error = "total is out of range";
            return false;
        }
    }
    if (usage.details.size() > 64) {
        error = "too many detail fields";
        return false;
    }
    for (const auto& entry : usage.details) {
        if (!validText(entry.first)) {
            error = "detail key must be a non-empty string";
            return false;
        }
        if (hasControlChar(entry.first)) {
            error = "detail key must not contain control characters";
            return false;
        }
        if (entry.second < 0 || entry.second > kMaxUsageValue) {
            error = "detail value is out of range";
            return false;
        }
    }
    if (usage.occurredAtMs < 0) {
        error = "occurred_at_ms must not be negative";
        return false;
    }
    return true;
}

bool parseUsageObject(const rapidjson::Value& value, UsageData& usage,
                      std::string& error)
{
    usage = UsageData{};
    if (!value.IsObject()) {
        error = "usage must be an object";
        return false;
    }
    static const std::set<std::string> allowed = {
        "source", "event_id", "model", "unit", "measure", "total",
        "details", "occurred_at_ms", "currency"};
    for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it) {
        const std::string key(it->name.GetString(), it->name.GetStringLength());
        if (!allowed.count(key)) {
            error = "unknown usage field: " + key;
            return false;
        }
    }
    auto requireString = [&](const char* key, std::string& out,
                             bool required) {
        const auto it = value.FindMember(key);
        if (it == value.MemberEnd()) {
            if (required) {
                error = std::string("missing usage field: ") + key;
                return false;
            }
            return true;
        }
        if (!it->value.IsString()) {
            error = std::string(key) + " must be a string";
            return false;
        }
        out.assign(it->value.GetString(), it->value.GetStringLength());
        return true;
    };
    if (!requireString("source", usage.source, true)
        || !requireString("event_id", usage.eventId, true)
        || !requireString("model", usage.model, false)
        || !requireString("unit", usage.unit, true)
        || !requireString("measure", usage.measure, true)
        || !requireString("currency", usage.currency, false))
        return false;

    const auto total = value.FindMember("total");
    if (total != value.MemberEnd() && !total->value.IsNull()) {
        if (!isNonNegativeInteger(total->value, usage.total)) {
            error = "total must be a non-negative integer in range";
            return false;
        }
        usage.hasTotal = true;
    }
    const auto details = value.FindMember("details");
    if (details != value.MemberEnd()) {
        if (!details->value.IsObject()) {
            error = "details must be an object";
            return false;
        }
        if (details->value.MemberCount() > 64) {
            error = "too many detail fields";
            return false;
        }
        for (auto it = details->value.MemberBegin();
             it != details->value.MemberEnd(); ++it) {
            const std::string key(it->name.GetString(),
                                  it->name.GetStringLength());
            std::int64_t parsed = 0;
            if (!isNonNegativeInteger(it->value, parsed)) {
                error = "detail '" + key
                    + "' must be a non-negative integer in range";
                return false;
            }
            if (!usage.details.emplace(key, parsed).second) {
                error = "duplicate detail key: " + key;
                return false;
            }
        }
    }
    const auto occurred = value.FindMember("occurred_at_ms");
    if (occurred != value.MemberEnd() && !occurred->value.IsNull()) {
        if (!isNonNegativeInteger(occurred->value, usage.occurredAtMs)) {
            error = "occurred_at_ms must be a non-negative integer in range";
            return false;
        }
    }
    if (!validateUsageData(usage, error))
        return false;
    usage.present = true;
    return true;
}

bool parseUsageJson(const std::string& text, UsageData& usage,
                    std::string& error)
{
    rapidjson::Document document;
    document.Parse(text.c_str(), text.size());
    if (document.HasParseError() || !document.IsObject()) {
        error = "usage JSON is not an object";
        return false;
    }
    std::int64_t receivedAtMs = 0;
    const auto received = document.FindMember("received_at_ms");
    if (received != document.MemberEnd() && received->value.IsInt64())
        receivedAtMs = received->value.GetInt64();
    if (received != document.MemberEnd())
        document.RemoveMember("received_at_ms");
    usage = UsageData{};
    if (!parseUsageObject(document, usage, error))
        return false;
    usage.receivedAtMs = receivedAtMs;
    return true;
}

std::string usageDataToJson(const UsageData& usage)
{
    rapidjson::Document document;
    document.SetObject();
    auto& allocator = document.GetAllocator();
    addString(document, "source", usage.source, allocator);
    addString(document, "event_id", usage.eventId, allocator);
    addString(document, "model", usage.model, allocator);
    addString(document, "unit", usage.unit, allocator);
    addString(document, "measure", usage.measure, allocator);
    if (usage.hasTotal)
        addInt64(document, "total", usage.total, allocator);
    Json details(rapidjson::kObjectType);
    for (const auto& entry : usage.details) {
        Json name(entry.first.c_str(),
                  static_cast<rapidjson::SizeType>(entry.first.size()),
                  allocator);
        details.AddMember(name, entry.second, allocator);
    }
    document.AddMember("details", details, allocator);
    addInt64(document, "occurred_at_ms", usage.occurredAtMs, allocator);
    addString(document, "currency", usage.currency, allocator);
    if (usage.receivedAtMs > 0)
        addInt64(document, "received_at_ms", usage.receivedAtMs, allocator);
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

std::string usageFingerprint(const UsageData& usage)
{
    UsageData copy = usage;
    copy.receivedAtMs = 0;
    return usageDataToJson(copy);
}

UsageRecordOutcome compareUsageReport(const AttemptDispatch& dispatch,
                                      const UsageData& existing,
                                      bool hasExisting,
                                      const UsageData& incoming,
                                      Timestamp nowMs,
                                      UsageConflict& conflictOut)
{
    if (!hasExisting)
        return UsageRecordOutcome::Recorded;
    const std::string existingFp = usageFingerprint(existing);
    const std::string incomingFp = usageFingerprint(incoming);
    const bool sameIdentity = existing.source == incoming.source
        && existing.eventId == incoming.eventId;
    if (sameIdentity && existingFp == incomingFp)
        return UsageRecordOutcome::Duplicate;
    conflictOut = UsageConflict{};
    conflictOut.flowId = dispatch.flowId;
    conflictOut.jobId = dispatch.jobId;
    conflictOut.leaseId = dispatch.leaseId;
    conflictOut.reason = sameIdentity ? "same_event_id_conflict"
                                      : "duplicate_attempt_usage";
    conflictOut.existingSource = existing.source;
    conflictOut.existingEventId = existing.eventId;
    conflictOut.incomingSource = incoming.source;
    conflictOut.incomingEventId = incoming.eventId;
    conflictOut.existingFingerprint = existingFp;
    conflictOut.incomingFingerprint = incomingFp;
    conflictOut.incomingTotal = incoming.hasTotal ? incoming.total : -1;
    conflictOut.receivedAtMs = nowMs;
    return UsageRecordOutcome::Conflict;
}

UsageConflict makeEventAttributionConflict(const AttemptDispatch& dispatch,
                                           const UsageData& incoming,
                                           Timestamp nowMs)
{
    UsageConflict conflict;
    conflict.flowId = dispatch.flowId;
    conflict.jobId = dispatch.jobId;
    conflict.leaseId = dispatch.leaseId;
    conflict.reason = "event_already_attributed";
    conflict.existingSource = incoming.source;
    conflict.existingEventId = incoming.eventId;
    conflict.incomingSource = incoming.source;
    conflict.incomingEventId = incoming.eventId;
    conflict.existingFingerprint.clear();
    conflict.incomingFingerprint = usageFingerprint(incoming);
    conflict.incomingTotal = incoming.hasTotal ? incoming.total : -1;
    conflict.receivedAtMs = nowMs;
    return conflict;
}

std::string attemptDispatchToJson(const AttemptDispatch& d)
{
    rapidjson::Document document;
    document.SetObject();
    auto& allocator = document.GetAllocator();
    addString(document, "job_id", d.jobId, allocator);
    addString(document, "flow_id", d.flowId, allocator);
    addString(document, "node_id", d.nodeId, allocator);
    addString(document, "lease_id", d.leaseId, allocator);
    addString(document, "runner_id", d.runnerId, allocator);
    addString(document, "runtime", d.runtime, allocator);
    addString(document, "model", d.model, allocator);
    addInt64(document, "started_at_ms", d.startedAtMs, allocator);
    addInt64(document, "updated_at_ms", d.updatedAtMs, allocator);
    addString(document, "state", d.state, allocator);
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

bool attemptDispatchFromJson(const std::string& text, AttemptDispatch& d)
{
    rapidjson::Document document;
    document.Parse(text.c_str(), text.size());
    if (document.HasParseError() || !document.IsObject())
        return false;
    d = AttemptDispatch{};
    d.jobId = jsonString(document, "job_id");
    d.flowId = jsonString(document, "flow_id");
    d.nodeId = jsonString(document, "node_id");
    d.leaseId = jsonString(document, "lease_id");
    d.runnerId = jsonString(document, "runner_id");
    d.runtime = jsonString(document, "runtime");
    d.model = jsonString(document, "model");
    const auto started = document.FindMember("started_at_ms");
    if (started != document.MemberEnd() && started->value.IsInt64())
        d.startedAtMs = started->value.GetInt64();
    const auto updated = document.FindMember("updated_at_ms");
    if (updated != document.MemberEnd() && updated->value.IsInt64())
        d.updatedAtMs = updated->value.GetInt64();
    d.state = jsonString(document, "state");
    if (d.state.empty())
        d.state = "leased";
    return !d.jobId.empty() && !d.leaseId.empty() && !d.flowId.empty();
}

std::string usageConflictToJson(const UsageConflict& c)
{
    rapidjson::Document document;
    document.SetObject();
    auto& allocator = document.GetAllocator();
    addString(document, "flow_id", c.flowId, allocator);
    addString(document, "job_id", c.jobId, allocator);
    addString(document, "lease_id", c.leaseId, allocator);
    addString(document, "reason", c.reason, allocator);
    addString(document, "existing_source", c.existingSource, allocator);
    addString(document, "existing_event_id", c.existingEventId, allocator);
    addString(document, "incoming_source", c.incomingSource, allocator);
    addString(document, "incoming_event_id", c.incomingEventId, allocator);
    addString(document, "existing_fingerprint", c.existingFingerprint, allocator);
    addString(document, "incoming_fingerprint", c.incomingFingerprint, allocator);
    addInt64(document, "incoming_total", c.incomingTotal, allocator);
    addInt64(document, "received_at_ms", c.receivedAtMs, allocator);
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

bool usageConflictFromJson(const std::string& text, UsageConflict& c)
{
    rapidjson::Document document;
    document.Parse(text.c_str(), text.size());
    if (document.HasParseError() || !document.IsObject())
        return false;
    c = UsageConflict{};
    c.flowId = jsonString(document, "flow_id");
    c.jobId = jsonString(document, "job_id");
    c.leaseId = jsonString(document, "lease_id");
    c.reason = jsonString(document, "reason");
    c.existingSource = jsonString(document, "existing_source");
    c.existingEventId = jsonString(document, "existing_event_id");
    c.incomingSource = jsonString(document, "incoming_source");
    c.incomingEventId = jsonString(document, "incoming_event_id");
    c.existingFingerprint = jsonString(document, "existing_fingerprint");
    c.incomingFingerprint = jsonString(document, "incoming_fingerprint");
    const auto total = document.FindMember("incoming_total");
    if (total != document.MemberEnd() && total->value.IsInt64())
        c.incomingTotal = total->value.GetInt64();
    const auto received = document.FindMember("received_at_ms");
    if (received != document.MemberEnd() && received->value.IsInt64())
        c.receivedAtMs = received->value.GetInt64();
    return !c.jobId.empty() && !c.leaseId.empty() && !c.reason.empty();
}

bool validateJsonNoDuplicateKeys(const std::string& text, std::string& error)
{
    DuplicateKeyHandler handler;
    rapidjson::Reader reader;
    rapidjson::StringStream stream(text.c_str());
    const rapidjson::ParseResult result = reader.Parse(stream, handler);
    if (!result) {
        error = std::string("invalid JSON: ")
            + rapidjson::GetParseError_En(result.Code());
        return false;
    }
    if (!handler.duplicate().empty()) {
        error = "duplicate JSON key: " + handler.duplicate();
        return false;
    }
    return true;
}

} // namespace takt::agent
