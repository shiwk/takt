#include "scenario_support.hpp"

#include <string>
#include <vector>

namespace continuity {
namespace detail {
namespace {

bool hasString(const rapidjson::Value& array, const std::string& needle)
{
    if (!array.IsArray())
        return false;
    for (const auto& item : array.GetArray()) {
        if (item.IsString() && std::string(item.GetString(), item.GetStringLength()) == needle)
            return true;
    }
    return false;
}

} // namespace

std::string runDependency(ContinuityEnv& env, AppStore& app, int64_t baseNow)
{
    const int64_t now = baseNow + 200000;
    const std::string v1 =
        "{\"task\":\"dependency-impact\",\"components\":[\"A\",\"B\",\"C\"],"
        "\"announcements\":[{\"id\":\"N1\",\"kind\":\"initial\",\"affected\":[\"A\",\"B\"]}]}";
    const std::string v2 =
        "{\"task\":\"dependency-impact\",\"components\":[\"A\",\"B\",\"C\"],"
        "\"announcements\":[{\"id\":\"N1\",\"kind\":\"initial\",\"affected\":[\"A\",\"B\"]},"
        "{\"id\":\"N2\",\"kind\":\"correction\",\"affected\":[\"A\"]},"
        "{\"id\":\"N2\",\"kind\":\"correction\",\"affected\":[\"A\"]}]}";

    require(boolean(parse(app.createWork("DEP", "dependency",
                                         "Dependency correction N1 to N2",
                                         "M1", "A1", v1, now),
                          "dep.create"), "ok"), "dep.create");
    require(boolean(parse(app.addWorkNode({"DEP", "impact", "executor", "M4", "A7", "S3", true}),
                          "dep.node"), "ok"), "dep.node");
    const FlowRun first = runFreshIntent(app, env, "DEP", 1, {"impact"}, "S3",
                                         "DEP-v1-N1", now + 100, {}, {}, "dep.v1");

    auto afterV1 = workJson(app, "DEP", "dep.after_v1");
    require(afterV1["work"]["contributions"].Size() == 1, "dep.after_v1",
            "expected v1 contribution");
    const std::string judgmentV1 = rawField(afterV1["work"]["contributions"][0], "judgment");
    const auto j1 = parse(judgmentV1, "dep.judgment_v1");
    require(hasString(j1["historical"], "A") && hasString(j1["historical"], "B"),
            "dep.judgment_v1", "historical should contain A,B");
    require(hasString(j1["current"], "A") && hasString(j1["current"], "B"),
            "dep.judgment_v1", "v1 current should contain A,B");
    require(!hasString(j1["historical"], "C") && !hasString(j1["current"], "C"),
            "dep.judgment_v1", "C must be absent");
    require(!boolean(j1, "changed_from_historical"), "dep.judgment_v1",
            "v1 output should equal historical");

    // Correction event N2 creates exactly one new version and one new intent.
    const auto event = parse(app.applyWorkEvent("DEP", "N2", "correction", v2, now + 500),
                             "dep.event_n2");
    require(boolean(event, "ok"), "dep.event_n2", stringify(event));
    require(!boolean(event, "duplicate"), "dep.event_n2", "first N2 should be new");
    require(i64(event, "version") == 2, "dep.event_n2", "N2 should create version 2");
    const auto dupEvent = parse(app.applyWorkEvent("DEP", "N2", "correction", v2, now + 600),
                                "dep.event_n2_dup");
    require(boolean(dupEvent, "ok") && boolean(dupEvent, "duplicate"),
            "dep.event_n2_dup", stringify(dupEvent));
    require(i64(dupEvent, "version") == 2, "dep.event_n2_dup",
            "duplicate N2 must not create a new version");
    auto afterEvent = workJson(app, "DEP", "dep.after_event");
    require(afterEvent["work"]["versions"].Size() == 2, "dep.after_event",
            "expected exactly two versions");
    require(afterEvent["work"]["events"].Size() == 1, "dep.after_event",
            "duplicate event should not add an event row");
    require(afterEvent["work"]["intents"].Size() == 1, "dep.after_event",
            "duplicate N2 must not dispatch extra work");

    const FlowRun second = runFreshIntent(app, env, "DEP", 2, {"impact"}, "S3",
                                          "DEP-v2-N2", now + 700, {}, {}, "dep.v2");
    const auto preparedReplay = parse(app.prepareIntent(
        "DEP", 2, "S3", {"impact"}, "DEP-v2-N2", now + 750, nullptr,
        "M4", "A7"), "dep.v2_prepare_replay");
    require(boolean(preparedReplay, "ok") && boolean(preparedReplay, "duplicate"),
            "dep.v2_prepare_replay", "identical prepare replay must return original intent");
    require(str(preparedReplay, "intent_id") == second.intentId,
            "dep.v2_prepare_replay", "replay returned different intent");

    auto afterV2 = workJson(app, "DEP", "dep.after_v2");
    require(afterV2["work"]["contributions"].Size() == 2, "dep.after_v2",
            "expected historical v1 and current v2 contributions");
    require(afterV2["work"]["intents"].Size() == 2, "dep.after_v2",
            "expected exactly two intents (v1 and v2)");
    require(i64(afterV2["work"]["ledger"], "flow_count") == 2, "dep.after_v2",
            "duplicate N2 must not add a flow");
    require(i64(afterV2["work"]["ledger"], "attempt_count") == 2, "dep.after_v2",
            "duplicate N2 must not add an attempt");
    std::string judgmentV2;
    for (const auto& c : afterV2["work"]["contributions"].GetArray()) {
        if (i64(c, "version") == 2)
            judgmentV2 = rawField(c, "judgment");
    }
    require(!judgmentV2.empty(), "dep.after_v2", "missing v2 contribution");
    const auto j2 = parse(judgmentV2, "dep.judgment_v2");
    require(hasString(j2["historical"], "A") && hasString(j2["historical"], "B"),
            "dep.judgment_v2", "historical must remain A,B after correction");
    require(hasString(j2["current"], "A") && !hasString(j2["current"], "B"),
            "dep.judgment_v2", "current should be A only");
    require(!hasString(j2["historical"], "C") && !hasString(j2["current"], "C"),
            "dep.judgment_v2", "C must remain absent");
    require(boolean(j2, "changed_from_historical"), "dep.judgment_v2",
            "input change should change output");
    require(i64(j2, "ignored_duplicates") == 1, "dep.judgment_v2",
            "duplicate N2 inside input should be ignored once");
    require(judgmentV1 != judgmentV2, "dep.judgment_v2",
            "output should change when corrected input changes");

    const std::string sealed = sealWork(app, "DEP", 2, "D-DEP-v2", "M1", "A1",
                                        now + 900, "dep.seal");
    const std::string adopted = adoptWork(app, "REQ-DEP-v2", "M1", "A1", "DEP",
                                          2, "D-DEP-v2", now + 1000, "dep.adopt");
    require(boolean(parse(adopted, "dep.adopt"), "effective"), "dep.adopt",
            "DEP v2 adoption failed: " + adopted);
    auto finalWork = workJson(app, "DEP", "dep.final");
    require(i64(finalWork["work"], "adopted_version") == 2, "dep.final",
            "DEP v2 not adopted");
    require(finalWork["work"]["versions"].Size() == 2, "dep.final",
            "duplicate N2 created extra work version");
    require(i64(finalWork["work"]["ledger"], "flow_count") == 2, "dep.final",
            "replay created extra flow");
    require(i64(finalWork["work"]["ledger"], "attempt_count") == 2, "dep.final",
            "replay created extra attempt/dispatch");

    return "{"
        "\"ok\":true,"
        "\"scenario\":\"dependency\","
        "\"v1_flow_id\":" + q(first.flowId) + ","
        "\"v2_flow_id\":" + q(second.flowId) + ","
        "\"v1_judgment\":" + judgmentV1 + ","
        "\"v2_judgment\":" + judgmentV2 + ","
        "\"event_n2\":" + stringify(event) + ","
        "\"duplicate_event_n2\":" + stringify(dupEvent) + ","
        "\"prepare_replay\":" + stringify(preparedReplay) + ","
        "\"sealed\":" + sealed + ","
        "\"adoption\":" + adopted + ","
        "\"versions\":" + std::to_string(finalWork["work"]["versions"].Size()) + ","
        "\"flow_count\":" + std::to_string(i64(finalWork["work"]["ledger"], "flow_count")) + ","
        "\"attempt_count\":" + std::to_string(i64(finalWork["work"]["ledger"], "attempt_count")) +
        "}";
}

} // namespace detail
} // namespace continuity
