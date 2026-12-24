#include "scenario_support.hpp"

#include <string>
#include <vector>

namespace continuity {
namespace detail {

std::string runRevocation(ContinuityEnv& env, AppStore& app, int64_t baseNow)
{
    const int64_t now = baseNow + 400000;
    const std::string fixture =
        "{\"work\":\"W19\",\"base\":100,\"current\":125,\"correction\":108,"
        "\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";
    require(boolean(parse(app.createWork("W19", "review", "W19 revoked assignment review",
                                         "M1", "A1", fixture, now),
                          "rev.create"), "ok"), "rev.create");
    require(boolean(parse(app.addWorkNode({"W19", "rev_m4", "reviewer", "M4", "A7", "S3", true}),
                          "rev.node_m4"), "ok"), "rev.node_m4");
    require(boolean(parse(app.addWorkNode({"W19", "rev_m8", "reviewer", "M8", "A9", "S3", true}),
                          "rev.node_m8"), "ok"), "rev.node_m8");
    const FlowRun flow = runFreshIntent(
        app, env, "W19", 1, {"rev_m4", "rev_m8"}, "S3", "W19-S3-review",
        now + 10, {}, {}, "rev.flow");

    auto before = workJson(app, "W19", "rev.before");
    require(before["work"]["contributions"].Size() == 2, "rev.before",
            "expected two reviewer artifacts");
    require(i64(before["work"]["ledger"], "known_total") == 1200
                && i64(before["work"]["ledger"], "missing_attempts") == 0,
            "rev.before", "expected retained usage 1200");
    const std::string ledgerBefore = stringify(before["work"]["ledger"]);

    sealWork(app, "W19", 1, "D-W19", "M1", "A1", now + 20, "rev.seal");
    const auto revoked = parse(app.setAssignmentState("A9", "revoked", now + 30, "removed"),
                               "rev.revoke_a9");
    require(boolean(revoked, "ok"), "rev.revoke_a9", stringify(revoked));

    const std::string blockedAdopt = adoptWork(app, "REQ-W19", "M1", "A1", "W19",
                                               1, "D-W19", now + 40, "rev.adopt");
    const auto blocked = parse(blockedAdopt, "rev.adopt");
    require(!boolean(blocked, "effective"), "rev.adopt", "adoption must be rejected");
    require(str(blocked, "status") == "blocked", "rev.adopt", "expected blocked status");
    require(str(blocked, "reason") == "contributor_assignment_invalid",
            "rev.adopt", "wrong reason: " + blockedAdopt);
    require(str(blocked, "contributor_status") == "assignment_revoked",
            "rev.adopt", "wrong contributor status: " + blockedAdopt);
    require(str(blocked, "blocked_node_id") == "rev_m8"
                && str(blocked, "blocked_member_id") == "M8"
                && str(blocked, "blocked_assignment_id") == "A9",
            "rev.adopt", "wrong blocked contributor: " + blockedAdopt);
    require(str(blocked, "blocker_owner_member_id") == "M1"
                && str(blocked, "blocker_owner_assignment_id") == "A1",
            "rev.adopt", "wrong blocker owner: " + blockedAdopt);
    require(!str(blocked, "next_action").empty(), "rev.adopt", "next action missing");
    require(boolean(blocked, "artifacts_retained") && boolean(blocked, "usage_retained")
                && !boolean(blocked, "substitute_allowed"),
            "rev.adopt", "retention/substitute flags wrong");

    auto after = workJson(app, "W19", "rev.after");
    require(i64(after["work"], "adopted_version") == 0, "rev.after",
            "revoked adoption must not become effective");
    require(after["work"]["adoptions"].Empty(), "rev.after",
            "no effective adoption row may exist");
    require(after["work"]["contributions"].Size() == 2, "rev.after",
            "artifacts must be retained after rejection");
    require(i64(after["work"]["ledger"], "known_total") == 1200,
            "rev.after", "usage must be retained after rejection");
    require(!after["work"]["blocker"].IsNull(), "rev.after", "blocker missing");
    require(str(after["work"]["blocker"], "responsible_member_id") == "M1"
                && str(after["work"]["blocker"], "responsible_assignment_id") == "A1",
            "rev.after", "blocker owner mismatch");
    require(!str(after["work"]["blocker"], "next_action").empty(), "rev.after",
            "blocker next action missing");
    bool blockedVersion = false;
    for (const auto& version : after["work"]["versions"].GetArray()) {
        if (i64(version, "version") == 1 && str(version, "state") == "blocked")
            blockedVersion = true;
    }
    require(blockedVersion, "rev.after", "work version should be blocked");

    const std::string replay = app.adopt("REQ-W19", "M1", "A1", "W19", 1,
                                         "D-W19", now + 50);
    require(replay == blockedAdopt, "rev.replay",
            "identical rejected request should replay original blocked result");
    const std::string retry = adoptWork(app, "REQ-W19-retry", "M1", "A1", "W19",
                                        1, "D-W19", now + 60, "rev.retry");
    const auto retryDoc = parse(retry, "rev.retry");
    require(!boolean(retryDoc, "effective")
                && str(retryDoc, "reason") == "contributor_assignment_invalid",
            "rev.retry", "retry must still be rejected: " + retry);
    auto finalWork = workJson(app, "W19", "rev.final");
    require(finalWork["work"]["adoptions"].Empty(), "rev.final",
            "retry created an effective adoption");
    require(finalWork["work"]["contributions"].Size() == 2,
            "rev.final", "retry lost artifacts");
    require(i64(finalWork["work"]["ledger"], "known_total") == 1200,
            "rev.final", "retry lost usage");

    return "{"
        "\"ok\":true,"
        "\"scenario\":\"revocation\","
        "\"flow_id\":" + q(flow.flowId) + ","
        "\"ledger_before\":" + ledgerBefore + ","
        "\"revocation\":" + stringify(revoked) + ","
        "\"adoption\":" + blockedAdopt + ","
        "\"replay\":" + replay + ","
        "\"retry\":" + retry + ","
        "\"blocker\":" + stringify(finalWork["work"]["blocker"]) + ","
        "\"effective_adoptions\":" + std::to_string(finalWork["work"]["adoptions"].Size())
            + ","
        "\"contributions_retained\":" + std::to_string(finalWork["work"]["contributions"].Size())
            + ","
        "\"usage_retained\":" + std::to_string(i64(finalWork["work"]["ledger"], "known_total")) +
        "}";
}

} // namespace detail
} // namespace continuity
