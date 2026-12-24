#include "scenario_support.hpp"

#include <atomic>
#include <string>
#include <thread>
#include <vector>

namespace continuity {
namespace detail {
namespace {

std::string reviewFixture(const std::string& work, int threshold = 20)
{
    return "{\"work\":" + q(work)
        + ",\"base\":100,\"current\":125,\"correction\":108,\"threshold\":"
        + std::to_string(threshold) + ",\"evidence\":[\"E1\",\"E2\",\"E3\"]}";
}

std::string createSimpleWork(AppStore& app, const std::string& workId,
                             const std::string& ownerMember,
                             const std::string& ownerAssignment,
                             const std::string& nodeId,
                             const std::string& role,
                             const std::string& memberId,
                             const std::string& assignmentId,
                             const std::string& configId, int64_t now)
{
    require(boolean(parse(app.createWork(workId, "matrix", "Matrix " + workId,
                                         ownerMember, ownerAssignment,
                                         reviewFixture(workId), now),
                          "matrix.create." + workId), "ok"),
            "matrix.create." + workId);
    require(boolean(parse(app.addWorkNode({workId, nodeId, role, memberId,
                                           assignmentId, configId, true}),
                          "matrix.node." + workId), "ok"),
            "matrix.node." + workId);
    return workId;
}

void requireContributorRejected(const std::string& result,
                                const std::string& expectedStatus,
                                const std::string& workId,
                                const std::string& expectedNode,
                                const std::string& step)
{
    const auto doc = parse(result, step);
    require(!boolean(doc, "effective"), step, "adoption must be rejected: " + result);
    require(str(doc, "reason") == "contributor_assignment_invalid", step,
            "wrong rejection reason: " + result);
    require(str(doc, "contributor_status") == expectedStatus, step,
            "wrong contributor status: " + result);
    require(str(doc, "blocked_node_id") == expectedNode, step,
            "wrong blocked node: " + result);
    require(boolean(doc, "artifacts_retained") && boolean(doc, "usage_retained"),
            step, "artifact/usage retention flags missing");
    require(!boolean(doc, "substitute_allowed"), step,
            "substitute must not be allowed");
    require(!str(doc, "next_action").empty(), step, "next action missing");
    (void)workId;
}

void requireNoAdoption(AppStore& app, const std::string& workId,
                       const std::string& step, bool requireBlocker = true)
{
    auto work = workJson(app, workId, step);
    require(i64(work["work"], "adopted_version") == 0, step,
            "work must not have an effective adoption");
    require(work["work"]["adoptions"].Empty(), step,
            "effective adoption row must not exist");
    if (requireBlocker)
        require(!work["work"]["blocker"].IsNull(), step,
                "blocker must be recorded");
}

} // namespace

std::string runMatrix(ContinuityEnv& env, AppStore& app, int64_t baseNow)
{
    const int64_t now = baseNow + 300000;

    // Pause after dispatch and sealing, before adoption.
    createSimpleWork(app, "W20", "M1", "A1", "review_pause", "reviewer",
                     "M10", "A10", "S3", now + 10);
    runFreshIntent(app, env, "W20", 1, {"review_pause"}, "S3", "W20-pause",
                   now + 20, {}, {}, "matrix.pause.run");
    sealWork(app, "W20", 1, "D-W20", "M1", "A1", now + 30, "matrix.pause.seal");
    const auto paused = parse(app.setAssignmentState("A10", "paused", now + 40, "temporary"), "matrix.pause.state");
    require(boolean(paused, "ok"), "matrix.pause.state", stringify(paused));
    const std::string pauseAdopt = adoptWork(app, "REQ-W20", "M1", "A1", "W20",
                                             1, "D-W20", now + 50, "matrix.pause.adopt");
    requireContributorRejected(pauseAdopt, "assignment_paused", "W20",
                               "review_pause", "matrix.pause.adopt");
    requireNoAdoption(app, "W20", "matrix.pause.no_adoption");
    auto w20 = workJson(app, "W20", "matrix.pause.work");
    require(w20["work"]["contributions"].Size() == 1, "matrix.pause.work",
            "paused artifact should remain retained");
    require(i64(w20["work"]["ledger"], "known_total") == 100, "matrix.pause.work",
            "paused attempt usage should remain retained");

    // Expiry after dispatch, before adoption.
    createSimpleWork(app, "W21", "M1", "A1", "review_expire", "reviewer",
                     "M11", "A11", "S3", now + 100);
    runFreshIntent(app, env, "W21", 1, {"review_expire"}, "S3", "W21-expire",
                   now + 110, {}, {}, "matrix.expire.run");
    sealWork(app, "W21", 1, "D-W21", "M1", "A1", now + 120, "matrix.expire.seal");
    const auto ended = parse(app.setAssignmentEnd("A11", now + 200), "matrix.expire.end");
    require(boolean(ended, "ok"), "matrix.expire.end", stringify(ended));
    const std::string expireAdopt = adoptWork(app, "REQ-W21", "M1", "A1", "W21",
                                              1, "D-W21", now + 300, "matrix.expire.adopt");
    requireContributorRejected(expireAdopt, "assignment_expired", "W21",
                               "review_expire", "matrix.expire.adopt");
    requireNoAdoption(app, "W21", "matrix.expire.no_adoption");

    // Departure removes assignment authority; no new dispatch, existing
    // artifact/usage retained.
    createSimpleWork(app, "W22", "M1", "A1", "review_depart", "reviewer",
                     "M12", "A12", "S3", now + 400);
    runFreshIntent(app, env, "W22", 1, {"review_depart"}, "S3", "W22-depart",
                   now + 410, {}, {}, "matrix.depart.run");
    sealWork(app, "W22", 1, "D-W22", "M1", "A1", now + 420, "matrix.depart.seal");
    const auto departed = parse(app.departMember("M12", now + 500), "matrix.depart.member");
    require(boolean(departed, "ok"), "matrix.depart.member", stringify(departed));
    const std::string departAdopt = adoptWork(app, "REQ-W22", "M1", "A1", "W22",
                                              1, "D-W22", now + 600, "matrix.depart.adopt");
    requireContributorRejected(departAdopt, "member_departed", "W22",
                               "review_depart", "matrix.depart.adopt");
    requireNoAdoption(app, "W22", "matrix.depart.no_adoption");

    createSimpleWork(app, "W22B", "M1", "A1", "review_depart2", "reviewer",
                     "M12", "A12", "S3", now + 610);
    const auto deniedDispatch = parse(app.prepareIntent(
        "W22B", 1, "S3", {"review_depart2"}, "W22B-after-depart", now + 620,
        nullptr, "M12", "A12"), "matrix.depart.dispatch");
    require(!boolean(deniedDispatch, "ok"), "matrix.depart.dispatch",
            "departed member must not receive new dispatch");
    require(str(deniedDispatch, "reason") == "node_assignment_invalid",
            "matrix.depart.dispatch", stringify(deniedDispatch));
    require(str(deniedDispatch, "assignment_reason") == "member_departed",
            "matrix.depart.dispatch", stringify(deniedDispatch));
    auto w22b = workJson(app, "W22B", "matrix.depart.w22b");
    require(w22b["work"]["intents"].Empty(), "matrix.depart.dispatch",
            "denied dispatch must not create intent");

    // A member who already participated in the work cannot take another role
    // on the same work under a transferred/new assignment.
    createSimpleWork(app, "W23", "M1", "A1", "review1", "reviewer",
                     "M4", "A7", "S3", now + 700);
    runFreshIntent(app, env, "W23", 1, {"review1"}, "S3", "W23-review1",
                   now + 710, {}, {}, "matrix.transfer.run");
    sealWork(app, "W23", 1, "D-W23-1", "M1", "A1", now + 720, "matrix.transfer.seal");
    require(boolean(parse(app.addWorkNode({"W23", "review2", "reviewer", "M4", "A7T", "S3", false}),
                          "matrix.transfer.node2"), "ok"), "matrix.transfer.node2");
    const auto transferDenied = parse(app.prepareIntent(
        "W23", 1, "S3", {"review2"}, "W23-review2", now + 730, nullptr,
        "M4", "A7T"), "matrix.transfer.prepare");
    require(!boolean(transferDenied, "ok"), "matrix.transfer.prepare",
            "conflict of interest must be rejected");
    require(str(transferDenied, "reason") == "conflict_of_interest",
            "matrix.transfer.prepare", stringify(transferDenied));
    const std::string conflictAdopt = adoptWork(app, "REQ-W23-actor", "M4", "A7T",
                                                "W23", 1, "D-W23-1", now + 740,
                                                "matrix.transfer.adopt");
    const auto conflictDoc = parse(conflictAdopt, "matrix.transfer.adopt");
    require(!boolean(conflictDoc, "effective")
                && str(conflictDoc, "reason") == "conflict_of_interest",
            "matrix.transfer.adopt", conflictAdopt);
    requireNoAdoption(app, "W23", "matrix.transfer.no_adoption", false);
    const std::string ownerAdopt = adoptWork(app, "REQ-W23-owner", "M1", "A1",
                                             "W23", 1, "D-W23-1", now + 750,
                                             "matrix.transfer.owner_adopt");
    require(boolean(parse(ownerAdopt, "matrix.transfer.owner_adopt"), "effective"),
            "matrix.transfer.owner_adopt", ownerAdopt);

    // Two concurrent adopters target the same work version. BEGIN IMMEDIATE
    // and the unique adoption record allow at most one effective result.
    createSimpleWork(app, "W24", "M20", "A20", "exec_contention", "executor",
                     "M4", "A7", "S3", now + 800);
    runFreshIntent(app, env, "W24", 1, {"exec_contention"}, "S3", "W24-contention",
                   now + 810, {}, {}, "matrix.contention.run");
    sealWork(app, "W24", 1, "D-W24", "M20", "A20", now + 820, "matrix.contention.seal");
    std::atomic<bool> go{false};
    std::string resultA, resultB;
    auto worker = [&](const std::string& requestId, const std::string& member,
                      const std::string& assignment, std::string& out) {
        AppStore local(env.root() + "/app.sqlite");
        while (!go.load())
            std::this_thread::yield();
        out = local.adopt(requestId, member, assignment, "W24", 1, "D-W24",
                          now + 900);
    };
    std::thread t1(worker, "REQ-W24-A", "M20", "A20", std::ref(resultA));
    std::thread t2(worker, "REQ-W24-B", "M21", "A21", std::ref(resultB));
    go.store(true);
    t1.join();
    t2.join();
    const auto docA = parse(resultA, "matrix.contention.A");
    const auto docB = parse(resultB, "matrix.contention.B");
    const bool effA = boolean(docA, "effective");
    const bool effB = boolean(docB, "effective");
    require(effA != effB, "matrix.contention",
            "exactly one adopter must succeed: A=" + resultA + " B=" + resultB);
    const auto& loser = effA ? docB : docA;
    require(str(loser, "reason") == "already_adopted", "matrix.contention",
            "loser must be rejected as already_adopted: " + stringify(loser));
    auto w24 = workJson(app, "W24", "matrix.contention.work");
    require(w24["work"]["adoptions"].Size() == 1, "matrix.contention.work",
            "expected exactly one adoption row");
    require(w24["work"]["adoption_requests"].Size() == 2, "matrix.contention.work",
            "both requests should be recorded");
    const std::string winnerRequest = effA ? "REQ-W24-A" : "REQ-W24-B";
    const std::string winnerMember = effA ? "M20" : "M21";
    const std::string winnerAssignment = effA ? "A20" : "A21";
    const std::string winnerResult = effA ? resultA : resultB;

    const std::string replay = app.adopt(winnerRequest, winnerMember,
                                         winnerAssignment, "W24", 1, "D-W24",
                                         now + 950);
    require(replay == winnerResult, "matrix.contention.replay",
            "identical replay must return the original result");
    const std::string conflictedRequest = app.adopt(
        winnerRequest, winnerMember, winnerAssignment, "W24", 1, "D-W24-other",
        now + 960);
    const auto conflictRequestDoc = parse(conflictedRequest, "matrix.contention.request_conflict");
    require(!boolean(conflictRequestDoc, "ok")
                && str(conflictRequestDoc, "reason") == "request_id_conflict",
            "matrix.contention.request_conflict", conflictedRequest);
    auto w24AfterReplay = workJson(app, "W24", "matrix.contention.after_replay");
    require(w24AfterReplay["work"]["adoptions"].Size() == 1,
            "matrix.contention.after_replay", "replay added adoption");
    require(w24AfterReplay["work"]["adoption_requests"].Size() == 2,
            "matrix.contention.after_replay", "conflicting request id was stored");

    // Stale work version: an old version's late artifact/decision cannot be
    // adopted after a correction event advances the work version.
    createSimpleWork(app, "W25", "M1", "A1", "stale_node", "executor",
                     "M4", "A7", "S3", now + 1000);
    const FlowRun staleRun = runFreshIntent(app, env, "W25", 1, {"stale_node"},
                                            "S3", "W25-v1", now + 1010, {},
                                            {}, "matrix.stale.run");
    sealWork(app, "W25", 1, "D-W25-v1", "M1", "A1", now + 1020, "matrix.stale.seal");
    const auto staleEvent = parse(app.applyWorkEvent(
        "W25", "E-CORR", "correction", reviewFixture("W25", 30), now + 1030),
        "matrix.stale.event");
    require(boolean(staleEvent, "ok") && i64(staleEvent, "version") == 2,
            "matrix.stale.event", stringify(staleEvent));
    const std::string staleAdopt = adoptWork(app, "REQ-W25-v1", "M1", "A1",
                                             "W25", 1, "D-W25-v1", now + 1040,
                                             "matrix.stale.adopt");
    const auto staleDoc = parse(staleAdopt, "matrix.stale.adopt");
    require(!boolean(staleDoc, "effective")
                && str(staleDoc, "reason") == "stale_work_version",
            "matrix.stale.adopt", staleAdopt);
    auto w25 = workJson(app, "W25", "matrix.stale.work");
    require(i64(w25["work"], "current_version") == 2
                && i64(w25["work"], "adopted_version") == 0,
            "matrix.stale.work", "stale result must not become effective");
    require(w25["work"]["adoptions"].Empty(), "matrix.stale.work",
            "stale adoption row should not exist");
    require(w25["work"]["contributions"].Size() == 1, "matrix.stale.work",
            "historical v1 result should remain recorded");
    (void)staleRun;

    // Unknown flow id window: intent exists locally, controller lookup says
    // not found, recovery submits once with the same idempotency key.
    createSimpleWork(app, "W28", "M1", "A1", "recover_node", "executor",
                     "M4", "A7", "S3", now + 1100);
    const auto preparedUnknown = parse(app.prepareIntent(
        "W28", 1, "S3", {"recover_node"}, "W28-recover-key", now + 1110,
        nullptr, "M4", "A7"), "matrix.unknown.prepare");
    require(boolean(preparedUnknown, "ok"), "matrix.unknown.prepare",
            stringify(preparedUnknown));
    const std::string unknownIntent = str(preparedUnknown, "intent_id");
    const auto recovered = parse(app.recoverIntent(
        unknownIntent, env.host(), env.port(), now + 1120), "matrix.unknown.recover");
    require(boolean(recovered, "ok") && boolean(recovered, "query_first")
                && boolean(recovered, "submitted_after_lookup"),
            "matrix.unknown.recover", stringify(recovered));
    require(!str(recovered, "flow_id").empty(), "matrix.unknown.recover",
            "flow id missing after recovery");
    require(boolean(parse(app.waitFlow(unknownIntent, env.host(), env.port(), 60),
                          "matrix.unknown.wait"), "ok"), "matrix.unknown.wait");
    require(boolean(parse(app.syncIntent(unknownIntent, env.host(), env.port(), now + 1130),
                          "matrix.unknown.sync"), "ok"), "matrix.unknown.sync");
    sealWork(app, "W28", 1, "D-W28", "M1", "A1", now + 1140, "matrix.unknown.seal");
    const std::string unknownAdopt = adoptWork(app, "REQ-W28", "M1", "A1",
                                               "W28", 1, "D-W28", now + 1150,
                                               "matrix.unknown.adopt");
    require(boolean(parse(unknownAdopt, "matrix.unknown.adopt"), "effective"),
            "matrix.unknown.adopt", unknownAdopt);

    // Artifact exists, sealed decision exists, but adoption has not happened.
    createSimpleWork(app, "W29", "M1", "A1", "artifact_node", "executor",
                     "M4", "A7", "S3", now + 1200);
    runFreshIntent(app, env, "W29", 1, {"artifact_node"}, "S3", "W29-artifact",
                   now + 1210, {}, {}, "matrix.artifact.run");
    sealWork(app, "W29", 1, "D-W29", "M1", "A1", now + 1220, "matrix.artifact.seal");
    auto w29 = workJson(app, "W29", "matrix.artifact.work");
    require(w29["work"]["contributions"].Size() == 1
                && i64(w29["work"], "adopted_version") == 0,
            "matrix.artifact.work", "artifact should exist without adoption");
    auto incomplete = parse(app.listIncomplete(), "matrix.incomplete");
    bool foundW29 = false;
    for (const auto& item : incomplete["works"].GetArray()) {
        if (str(item, "work_id") == "W29") {
            foundW29 = true;
            require(str(item, "reason") == "pending_adoption", "matrix.incomplete",
                    "W29 should be pending adoption");
            require(!str(item, "next_action").empty() && !str(item, "waiting_on").empty(),
                    "matrix.incomplete", "pending adoption should name owner/next step");
        }
    }
    require(foundW29, "matrix.incomplete", "W29 missing from incomplete works");

    // Adoption can complete while usage is missing; the gap stays visible and
    // a later trusted usage report fills it without changing the adoption.
    createSimpleWork(app, "W27", "M1", "A1", "missing_usage_node", "executor",
                     "M4", "A7", "S3", now + 1300);
    runFreshIntent(app, env, "W27", 1, {"missing_usage_node"}, "S3",
                   "W27-missing-usage", now + 1310, {}, {}, "matrix.missing.run");
    auto w27Before = workJson(app, "W27", "matrix.missing.before");
    require(i64(w27Before["work"]["ledger"], "missing_attempts") == 1,
            "matrix.missing.before", "expected one missing usage attempt");
    const std::string missingLedger = stringify(w27Before["work"]["ledger"]);
    sealWork(app, "W27", 1, "D-W27", "M1", "A1", now + 1320, "matrix.missing.seal");
    const std::string missingAdopt = adoptWork(app, "REQ-W27", "M1", "A1",
                                               "W27", 1, "D-W27", now + 1330,
                                               "matrix.missing.adopt");
    require(boolean(parse(missingAdopt, "matrix.missing.adopt"), "effective"),
            "matrix.missing.adopt", missingAdopt);
    auto w27Adopted = workJson(app, "W27", "matrix.missing.adopted");
    require(i64(w27Adopted["work"]["ledger"], "missing_attempts") == 1,
            "matrix.missing.adopted", "adoption must not invent usage");
    bool pendingUsageListed = false;
    {
        auto incompleteNow = parse(app.listIncomplete(), "matrix.missing.incomplete");
        for (const auto& item : incompleteNow["works"].GetArray()) {
            if (str(item, "work_id") == "W27") {
                pendingUsageListed = true;
                require(str(item, "reason") == "adopted_usage_missing",
                        "matrix.missing.incomplete", "wrong adopted usage reason");
                require(!str(item, "next_action").empty(),
                        "matrix.missing.incomplete", "missing next action");
            }
        }
    }
    require(pendingUsageListed, "matrix.missing.incomplete",
            "adopted-but-usage-missing work must be listed as incomplete");
    const std::string lateMissing = reportLateUsage(
        app, env, "W27", 1, "missing_usage_node", 400, "W27-late",
        now + 1400, "matrix.missing.late");
    auto w27After = workJson(app, "W27", "matrix.missing.after");
    require(i64(w27After["work"]["ledger"], "known_total") == 400
                && i64(w27After["work"]["ledger"], "missing_attempts") == 0
                && boolean(w27After["work"]["ledger"], "complete"),
            "matrix.missing.after", "late usage did not fill ledger gap");
    require(i64(w27After["work"], "adopted_version") == 1,
            "matrix.missing.after", "late usage must not change adoption");
    const std::string filledLedger = stringify(w27After["work"]["ledger"]);

    // Unrelated work remains usable after all rejected/contended operations.
    createSimpleWork(app, "W36", "M1", "A1", "unrelated_node", "executor",
                     "M4", "A7", "S3", now + 1500);
    runFreshIntent(app, env, "W36", 1, {"unrelated_node"}, "S3", "W36-unrelated",
                   now + 1510, {}, {}, "matrix.unrelated.run");
    sealWork(app, "W36", 1, "D-W36", "M1", "A1", now + 1520, "matrix.unrelated.seal");
    const std::string unrelatedAdopt = adoptWork(app, "REQ-W36", "M1", "A1",
                                                 "W36", 1, "D-W36", now + 1530,
                                                 "matrix.unrelated.adopt");
    require(boolean(parse(unrelatedAdopt, "matrix.unrelated.adopt"), "effective"),
            "matrix.unrelated.adopt", unrelatedAdopt);
    auto w36 = workJson(app, "W36", "matrix.unrelated.work");
    require(i64(w36["work"]["ledger"], "known_total") == 100,
            "matrix.unrelated.work", "unrelated work usage mismatch");

    return "{"
        "\"ok\":true,"
        "\"scenario\":\"matrix\","
        "\"pause\":" + pauseAdopt + ","
        "\"expiry\":" + expireAdopt + ","
        "\"departure\":" + departAdopt + ","
        "\"departure_dispatch_denied\":" + stringify(deniedDispatch) + ","
        "\"conflict_prepare\":" + stringify(transferDenied) + ","
        "\"conflict_adopt\":" + conflictAdopt + ","
        "\"conflict_owner_adopt\":" + ownerAdopt + ","
        "\"contention\":{\"A\":" + resultA + ",\"B\":" + resultB
            + ",\"adoptions\":" + std::to_string(w24AfterReplay["work"]["adoptions"].Size())
            + ",\"requests\":" + std::to_string(w24AfterReplay["work"]["adoption_requests"].Size()) + "},"
        "\"contention_replay_same\":" + std::string(replay == winnerResult ? "true" : "false") + ","
        "\"contention_request_conflict\":" + conflictedRequest + ","
        "\"stale\":" + staleAdopt + ","
        "\"stale_work\":" + stringify(w25["work"]) + ","
        "\"unknown_flow_recovery\":" + stringify(recovered) + ","
        "\"unknown_flow_adoption\":" + unknownAdopt + ","
        "\"artifact_not_adopted\":{\"contributions\":1,\"pending_adoption\":true,"
            "\"adopted_version\":0},"
        "\"adopted_usage_missing\":{\"before\":" + missingLedger
            + ",\"listed_while_missing\":true"
            + ",\"adoption\":" + missingAdopt
            + ",\"late_usage\":" + lateMissing
            + ",\"after\":" + filledLedger + "},"
        "\"unrelated_adoption\":" + unrelatedAdopt + ","
        "\"unrelated_ledger\":" + stringify(w36["work"]["ledger"]) +
        "}";
}

} // namespace detail
} // namespace continuity
