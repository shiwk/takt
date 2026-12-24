#include "scenario_support.hpp"

#include <string>
#include <vector>

namespace continuity {
namespace detail {

std::string runW17(ContinuityEnv& env, AppStore& app, int64_t now)
{
    const std::string fixture =
        "{\"work\":\"W17\",\"base\":100,\"current\":125,\"correction\":108,"
        "\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";
    auto created = parse(app.createWork("W17", "review", "W17 evidence review",
                                        "M1", "A1", fixture, now),
                         "w17.create_work");
    require(boolean(created, "ok"), "w17.create_work", stringify(created));
    require(boolean(parse(app.addWorkNode({"W17", "review_m4", "reviewer", "M4", "A7", "S3", true}),
                           "w17.node_m4"), "ok"),
            "w17.node_m4");
    require(boolean(parse(app.addWorkNode({"W17", "review_m8", "reviewer", "M8", "A9", "S3", true}),
                           "w17.node_m8"), "ok"),
            "w17.node_m8");

    const FlowRun flow = runFreshIntent(
        app, env, "W17", 1, {"review_m4", "review_m8"}, "S3",
        "W17-S3-review", now + 100, {}, {}, "w17.flow");

    auto before = workJson(app, "W17", "w17.before");
    auto beforeWork = before.FindMember("work");
    require(beforeWork != before.MemberEnd(), "w17.before", "missing work");
    auto ledgerIt = beforeWork->value.FindMember("ledger");
    require(ledgerIt != beforeWork->value.MemberEnd(), "w17.before", "missing ledger");
    require(i64(ledgerIt->value, "known_total") == 1500, "w17.before",
            "known total should be 1500 before late usage, got "
                + std::to_string(i64(ledgerIt->value, "known_total")));
    require(i64(ledgerIt->value, "missing_attempts") == 1, "w17.before",
            "M8 should have one missing attempt");
    require(i64(ledgerIt->value, "attempt_count") == 3, "w17.before",
            "expected 3 actual attempts");
    require(i64(ledgerIt->value, "flow_count") == 1, "w17.before",
            "expected 1 flow");
    const std::string ledgerBefore = stringify(ledgerIt->value);

    // Two independent isolated inputs and judgments.
    auto contribsIt = beforeWork->value.FindMember("contributions");
    require(contribsIt != beforeWork->value.MemberEnd()
                && contribsIt->value.IsArray() && contribsIt->value.Size() == 2,
            "w17.before", "expected two independent contributions");
    for (const auto& c : contribsIt->value.GetArray()) {
        const std::string judgment = rawField(c, "judgment");
        require(judgment.find("\"decision\":\"C2\"") != std::string::npos,
                "w17.independent", "missing C2 judgment");
        require(judgment.find("\"ratio\":8") != std::string::npos,
                "w17.independent", "missing 8% corrected ratio");
        require(judgment.find("\"action\":\"remove_tag\"") != std::string::npos,
                "w17.independent", "missing remove_tag");
    }
    auto intentsIt = beforeWork->value.FindMember("intents");
    require(intentsIt != beforeWork->value.MemberEnd(), "w17.inputs", "missing intents");
    const auto& intent = intentsIt->value[0];
    auto intentNodes = intent.FindMember("nodes");
    require(intentNodes != intent.MemberEnd() && intentNodes->value.Size() == 2,
            "w17.inputs", "missing intent nodes");
    const std::string sha0 = str(intentNodes->value[0], "input_sha256");
    const std::string sha1 = str(intentNodes->value[1], "input_sha256");
    require(!sha0.empty() && !sha1.empty() && sha0 != sha1, "w17.inputs",
            "review inputs must be isolated per node/member");

    const std::string sealed = sealWork(app, "W17", 1, "D-W17", "M1", "A1",
                                        now + 300, "w17.seal");
    const std::string adopted = adoptWork(app, "REQ-W17", "M1", "A1", "W17",
                                          1, "D-W17", now + 400, "w17.adopt");
    auto adoptedDoc = parse(adopted, "w17.adopt");
    require(boolean(adoptedDoc, "effective"), "w17.adopt",
            "expected effective adoption: " + adopted);
    auto afterAdopt = workJson(app, "W17", "w17.after_adopt");
    auto adoptWorkIt = afterAdopt.FindMember("work");
    require(adoptWorkIt != afterAdopt.MemberEnd(), "w17.after_adopt", "missing work");
    require(i64(adoptWorkIt->value, "adopted_version") == 1, "w17.after_adopt",
            "version 1 not adopted");
    require(str(adoptWorkIt->value, "adopted_decision_id") == "D-W17",
            "w17.after_adopt", "wrong decision");
    auto adoptionsIt = adoptWorkIt->value.FindMember("adoptions");
    require(adoptionsIt != adoptWorkIt->value.MemberEnd()
                && adoptionsIt->value.IsArray() && adoptionsIt->value.Size() == 1,
            "w17.after_adopt", "expected exactly one adoption");
    require(rawField(adoptionsIt->value[0], "verdict").find("\"decision\":\"C2\"") != std::string::npos,
            "w17.after_adopt", "adopted verdict mismatch");

    // Late trusted usage arrives after adoption and is attributed to the same
    // actual M8/A9/S3 attempt without double-counting.
    const std::string late = reportLateUsage(app, env, "W17", 1, "review_m8", 500,
                                             "W17-M8-late", now + 2000, "w17.late");
    auto afterLate = workJson(app, "W17", "w17.after_late");
    auto lateWorkIt = afterLate.FindMember("work");
    require(lateWorkIt != afterLate.MemberEnd(), "w17.after_late", "missing work");
    auto lateLedgerIt = lateWorkIt->value.FindMember("ledger");
    require(lateLedgerIt != lateWorkIt->value.MemberEnd(), "w17.after_late", "missing ledger");
    require(i64(lateLedgerIt->value, "known_total") == 2000, "w17.after_late",
            "known total should be 2000 after late usage");
    require(i64(lateLedgerIt->value, "missing_attempts") == 0, "w17.after_late",
            "missing attempts should be zero after late usage");
    require(boolean(lateLedgerIt->value, "complete"), "w17.after_late",
            "ledger should be complete after late usage");
    const std::string ledgerAfter = stringify(lateLedgerIt->value);

    // Replaying synchronization must not double-count attempts/usage.
    const std::string replaySync = app.syncIntent(flow.intentId, env.host(),
                                                  env.port(), now + 2500);
    require(boolean(parse(replaySync, "w17.replay_sync"), "ok"), "w17.replay_sync");
    auto afterReplay = workJson(app, "W17", "w17.after_replay");
    auto replayLedgerIt = afterReplay["work"].FindMember("ledger");
    require(replayLedgerIt != afterReplay["work"].MemberEnd(), "w17.after_replay",
            "missing ledger");
    require(i64(replayLedgerIt->value, "known_total") == 2000, "w17.after_replay",
            "replay double-counted usage");
    require(i64(replayLedgerIt->value, "attempt_count") == 3, "w17.after_replay",
            "replay double-counted attempts");
    require(i64(replayLedgerIt->value, "flow_count") == 1, "w17.after_replay",
            "replay double-counted flows");
    const std::string replayLedger = stringify(replayLedgerIt->value);
    require(boolean(afterReplay["work"], "adopted_version", false)
                || i64(afterReplay["work"], "adopted_version") == 1,
            "w17.after_replay", "adoption changed by replay");

    return "{"
        "\"ok\":true,"
        "\"scenario\":\"w17\","
        "\"flow_id\":" + q(flow.flowId) + ","
        "\"intent_id\":" + q(flow.intentId) + ","
        "\"config_id\":\"S3\","
        "\"members\":[\"M4\",\"M8\"],"
        "\"assignments\":[\"A7\",\"A9\"],"
        "\"independent_input_hashes\":[" + q(sha0) + "," + q(sha1) + "],"
        "\"sealed\":" + sealed + ","
        "\"adoption\":" + adopted + ","
        "\"work_adopted\":" + rawField(afterAdopt["work"], "adopted_version") + ","
        "\"ledger_before_late\":" + ledgerBefore + ","
        "\"late_usage\":" + late + ","
        "\"ledger_after_late\":" + ledgerAfter + ","
        "\"ledger_after_replay\":" + replayLedger + ","
        "\"replay_sync\":" + replaySync +
        "}";
}

} // namespace detail
} // namespace continuity
