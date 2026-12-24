#include "continuity_runtime.hpp"

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "capsule/common.hpp"

namespace continuity {
namespace {

std::string quote(const std::string& value)
{
    rapidjson::Document document;
    document.SetString(value.c_str(), static_cast<rapidjson::SizeType>(value.size()),
                       document.GetAllocator());
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

std::string readFile(const std::string& path)
{
    std::ifstream input(path, std::ios::binary);
    return std::string((std::istreambuf_iterator<char>(input)),
                       std::istreambuf_iterator<char>());
}

std::string fileFromUri(const std::string& uri)
{
    static const std::string prefix = "file://";
    return uri.rfind(prefix, 0) == 0 ? uri.substr(prefix.size()) : uri;
}

std::string stringArray(const std::vector<std::string>& values)
{
    std::string out = "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i)
            out += ',';
        out += quote(values[i]);
    }
    return out + "]";
}

std::string computeReviewOutput(const std::string& work,
                                const rapidjson::Value& materials,
                                const std::string& nodeId)
{
    const std::int64_t base = materials.HasMember("base") && materials["base"].IsInt64()
        ? materials["base"].GetInt64() : 0;
    const std::int64_t current = materials.HasMember("current") && materials["current"].IsInt64()
        ? materials["current"].GetInt64() : 0;
    std::int64_t correction = materials.HasMember("correction") && materials["correction"].IsInt64()
        ? materials["correction"].GetInt64() : 0;
    if (nodeId.find("-sub") != std::string::npos
        && materials.HasMember("substitute_correction")
        && materials["substitute_correction"].IsInt64()) {
        correction = materials["substitute_correction"].GetInt64();
    }
    const std::int64_t threshold = materials.HasMember("threshold") && materials["threshold"].IsInt64()
        ? materials["threshold"].GetInt64() : 0;
    const std::int64_t initialRatio = base == 0 ? 0 : (current - base) * 100 / base;
    const std::int64_t correctedRatio = base == 0 ? 0 : (correction - base) * 100 / base;
    const bool initialMeets = initialRatio >= threshold;
    const bool correctedMeets = correctedRatio >= threshold;
    const std::string initial = "{\"decision\":\"C1\",\"ratio\":" + std::to_string(initialRatio)
        + ",\"sources\":[\"E1\",\"E2\"],\"meets_threshold\":"
        + (initialMeets ? "true" : "false") + "}";
    const std::string corrected = "{\"decision\":\"C2\",\"ratio\":" + std::to_string(correctedRatio)
        + ",\"sources\":[\"E1\",\"E3\"],\"meets_threshold\":"
        + (correctedMeets ? "true" : "false") + ",\"action\":"
        + quote(correctedMeets ? "keep_tag" : "remove_tag") + "}";
    return "{\"work\":" + quote(work)
        + ",\"initial\":" + initial
        + ",\"current\":" + corrected
        + ",\"decision\":\"C2\",\"ratio\":" + std::to_string(correctedRatio)
        + ",\"sources\":[\"E1\",\"E3\"],\"meets_threshold\":"
        + (correctedMeets ? "true" : "false") + ",\"action\":"
        + quote(correctedMeets ? "keep_tag" : "remove_tag") + "}";
}

std::string computeDependencyOutput(const rapidjson::Value& materials)
{
    std::set<std::string> components;
    if (materials.HasMember("components") && materials["components"].IsArray()) {
        for (const auto& item : materials["components"].GetArray()) {
            if (item.IsString())
                components.insert(std::string(item.GetString(), item.GetStringLength()));
        }
    }
    std::map<std::string, std::pair<std::string, std::vector<std::string>>> byId;
    std::vector<std::string> order;
    int ignoredDuplicates = 0;
    if (materials.HasMember("announcements") && materials["announcements"].IsArray()) {
        for (const auto& item : materials["announcements"].GetArray()) {
            if (!item.IsObject())
                continue;
            auto idIt = item.FindMember("id");
            auto kindIt = item.FindMember("kind");
            if (idIt == item.MemberEnd() || !idIt->value.IsString()
                || kindIt == item.MemberEnd() || !kindIt->value.IsString())
                continue;
            const std::string id(idIt->value.GetString(), idIt->value.GetStringLength());
            const std::string kind(kindIt->value.GetString(), kindIt->value.GetStringLength());
            if (byId.count(id)) {
                ++ignoredDuplicates;
                continue;
            }
            std::vector<std::string> affected;
            auto affectedIt = item.FindMember("affected");
            if (affectedIt != item.MemberEnd() && affectedIt->value.IsArray()) {
                for (const auto& value : affectedIt->value.GetArray()) {
                    if (!value.IsString())
                        continue;
                    const std::string name(value.GetString(), value.GetStringLength());
                    if (components.count(name))
                        affected.push_back(name);
                }
            }
            byId[id] = {kind, affected};
            order.push_back(id);
        }
    }
    std::vector<std::string> historical;
    std::vector<std::string> current;
    std::vector<std::string> correctionIds;
    for (const std::string& id : order) {
        if (byId[id].first == "initial")
            historical = byId[id].second;
        if (byId[id].first == "correction") {
            current = byId[id].second;
            correctionIds.push_back(id);
        }
    }
    if (correctionIds.empty())
        current = historical;
    std::sort(historical.begin(), historical.end());
    std::sort(current.begin(), current.end());
    const bool forbidden = std::find(current.begin(), current.end(), "C") != current.end()
        || std::find(historical.begin(), historical.end(), "C") != historical.end();
    return "{\"historical\":" + stringArray(historical)
        + ",\"current\":" + stringArray(current)
        + ",\"correction_ids\":" + stringArray(correctionIds)
        + ",\"ignored_duplicates\":" + std::to_string(ignoredDuplicates)
        + ",\"forbidden_present\":" + (forbidden ? "true" : "false")
        + ",\"changed_from_historical\":" + (current != historical ? "true" : "false")
        + "}";
}

std::string computeOutput(const std::string& workId, const std::string& nodeId,
                          const rapidjson::Value& materials)
{
    if (materials.HasMember("components") && materials.HasMember("announcements"))
        return computeDependencyOutput(materials);
    if (materials.HasMember("base") && materials.HasMember("current")
        && materials.HasMember("correction")) {
        std::string work = workId;
        auto it = materials.FindMember("work");
        if (it != materials.MemberEnd() && it->value.IsString())
            work = std::string(it->value.GetString(), it->value.GetStringLength());
        return computeReviewOutput(work, materials, nodeId);
    }
    return "{\"work\":" + quote(workId) + ",\"ok\":true}";
}

struct UsageSpec {
    bool present = false;
    int64_t total = 0;
    int64_t inputTokens = 0;
    int64_t outputTokens = 0;
    std::string localId;
};

void setUsage(capsule::sdk::AgentResult& result,
              const capsule::sdk::TraceContext& trace,
              const std::string& model, const UsageSpec& usage)
{
    if (!usage.present)
        return;
    result.usage.present = true;
    result.usage.source = "offline-sim";
    result.usage.event_id = capsule::sdk::scopedUsageEventId(trace, usage.localId);
    result.usage.model = model;
    result.usage.unit = "tokens";
    result.usage.measure = "measured";
    result.usage.has_total = true;
    result.usage.total = usage.total;
    result.usage.details = {{"input_tokens", usage.inputTokens},
                            {"output_tokens", usage.outputTokens}};
}

} // namespace

capsule::sdk::AgentResult DeterministicRuntime::run(
    const capsule::sdk::AgentSpec&, const capsule::sdk::AgentTask& task,
    capsule::sdk::AgentContext& context)
{
    capsule::sdk::AgentResult result;
    rapidjson::Document envelope;
    envelope.Parse(task.input_json.c_str(), task.input_json.size());
    if (envelope.HasParseError() || !envelope.IsObject()) {
        result.error = "invalid task envelope";
        return result;
    }
    auto envelopeString = [&envelope](const char* key) {
        auto it = envelope.FindMember(key);
        if (it == envelope.MemberEnd() || !it->value.IsString())
            return std::string();
        return std::string(it->value.GetString(), it->value.GetStringLength());
    };
    const std::string nodeId = envelopeString("node_id");
    const std::string model = envelopeString("model");
    const int attempt = envelope.HasMember("attempt") && envelope["attempt"].IsInt()
        ? envelope["attempt"].GetInt() : 0;

    std::string fixture;
    auto inputsIt = envelope.FindMember("inputs");
    if (inputsIt != envelope.MemberEnd() && inputsIt->value.IsObject()) {
        auto inputIt = inputsIt->value.FindMember("input");
        if (inputIt != inputsIt->value.MemberEnd() && inputIt->value.IsString()) {
            fixture = readFile(fileFromUri(std::string(
                inputIt->value.GetString(), inputIt->value.GetStringLength())));
        }
    }
    if (fixture.empty()) {
        result.error = "materialized node input missing";
        return result;
    }
    rapidjson::Document canonical;
    canonical.Parse(fixture.c_str(), fixture.size());
    if (canonical.HasParseError() || !canonical.IsObject()
        || !canonical.HasMember("materials") || !canonical["materials"].IsObject()) {
        result.error = "invalid node input";
        return result;
    }
    const std::string workId = canonical.HasMember("work_id") && canonical["work_id"].IsString()
        ? std::string(canonical["work_id"].GetString(), canonical["work_id"].GetStringLength())
        : std::string();
    const int workVersion = canonical.HasMember("work_version") && canonical["work_version"].IsInt()
        ? canonical["work_version"].GetInt() : 0;
    const rapidjson::Value& materials = canonical["materials"];
    result.output_json = computeOutput(workId, nodeId, materials);

    UsageSpec usage;
    if (workId == "W17" && nodeId == "review_m4") {
        if (attempt <= 1) {
            result.ok = false;
            result.error = "simulated transient failure";
            usage = {true, 600, 400, 200, "M4-U1"};
        } else {
            result.ok = true;
            usage = {true, 900, 600, 300, "M4-U2"};
        }
    } else if (workId == "W17" && nodeId == "review_m8") {
        result.ok = true; // late usage arrives separately
    } else if (workId == "W18") {
        result.ok = true;
        usage = {true, 300, 200, 100, "S4-U1"};
    } else if (workId == "W19") {
        result.ok = true;
        if (nodeId == "rev_m4")
            usage = {true, 700, 450, 250, "REV-M4"};
        else if (nodeId == "rev_m8")
            usage = {true, 500, 300, 200, "REV-M8"};
        else if (nodeId.find("-sub") != std::string::npos)
            usage = {true, 400, 250, 150, "SUB"};
        else
            usage = {true, 400, 250, 150, "SUB"};
    } else if (workId == "DEP") {
        result.ok = true;
        if (workVersion == 1)
            usage = {true, 50, 30, 20, "DEP-V1"};
        else
            usage = {true, 60, 40, 20, "DEP-V2"};
    } else if (workId == "W27") {
        result.ok = true; // adopted before late usage arrives
    } else if (workId.rfind("T5", 0) == 0) {
        result.ok = true; // test reports trusted usage explicitly through SDK
    } else if (workId == "W28" || workId == "W29" || workId == "W36") {
        result.ok = true;
        usage = {true, 100, 70, 30, "U1"};
    } else if (nodeId == "rev_m4") {
        result.ok = true;
        usage = {true, 700, 450, 250, "REV-M4"};
    } else if (nodeId == "rev_m8") {
        result.ok = true;
        usage = {true, 500, 300, 200, "REV-M8"};
    } else if (nodeId.find("-sub") != std::string::npos) {
        result.ok = true;
        usage = {true, 400, 250, 150, "SUB"};
    } else {
        result.ok = true;
        usage = {true, 100, 70, 30, "U1"};
    }
    setUsage(result, context.trace, model, usage);
    return result;
}

} // namespace continuity
