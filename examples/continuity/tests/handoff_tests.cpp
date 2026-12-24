#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include <cstdlib>
#include <sqlite3.h>
#include <unistd.h>

#include "app_store.hpp"
#include "continuity_harness.hpp"
#include "scenario_support.hpp"

using namespace continuity;
using namespace continuity::detail;

namespace {

struct HandoffRoot {
    std::string parent;
    std::string root;
    HandoffRoot()
    {
        char pattern[] = "/tmp/takt-continuity-handoff-XXXXXX";
        char* made = ::mkdtemp(pattern);
        if (!made)
            throw std::runtime_error("mkdtemp failed");
        parent = made;
        root = parent + "/run";
        std::filesystem::create_directory(root);
    }
    ~HandoffRoot()
    {
        std::error_code error;
        std::filesystem::remove_all(parent, error);
    }
};

const int64_t kBase = 1'700'000'000'000LL;
const std::string kFixture =
    "{\"work\":\"H\",\"base\":100,\"current\":125,\"correction\":108,"
    "\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";

void addReviewAssignment(AppStore& app, const std::string& id,
                         const std::string& member,
                         const std::string& permissions = "execute,review,propose",
                         int64_t end = 0)
{
    AssignmentInput input;
    input.id = id;
    input.memberId = member;
    input.positionId = "POS-REVIEWER";
    input.orgUnit = "review";
    input.startMs = kBase - 1000;
    input.endMs = end;
    input.permissions = permissions;
    std::string error;
    require(app.addAssignment(input, &error), "test.assign " + id, error);
}

void seedHandoff(AppStore& app)
{
    std::string error;
    for (const char* id : {"M30", "M31", "M33", "M40", "M41"}) {
        require(app.addMember(id, std::string("Test ") + id, &error), "test.member", error);
    }
    addReviewAssignment(app, "A30", "M30");
    addReviewAssignment(app, "A31", "M31", "execute");
    addReviewAssignment(app, "A33", "M33");
    addReviewAssignment(app, "A40", "M40");
    addReviewAssignment(app, "A41", "M41");
    addReviewAssignment(app, "A41X", "M41"); // new assignment, same original person
    addReviewAssignment(app, "A1X", "M1");   // new assignment for owner
    addReviewAssignment(app, "A9X", "M8");   // new assignment for original participant
}

void setupBlockedReview(AppStore& app, ContinuityEnv& env,
                        const std::string& workId, const std::string& m41Assignment,
                        int64_t now)
{
    require(boolean(parse(app.createWork(workId, "review", "Test " + workId,
                                         "M1", "A1", kFixture, now), "create"), "ok"),
            "test.create");
    require(boolean(parse(app.addWorkNode({workId, "rev_m4", "reviewer",
                                           "M40", "A40", "S3", true}), "node1"), "ok"),
            "test.node1");
    require(boolean(parse(app.addWorkNode({workId, "rev_m8", "reviewer",
                                           "M41", m41Assignment, "S3", true}), "node2"), "ok"),
            "test.node2");
    runFreshIntent(app, env, workId, 1, {"rev_m4", "rev_m8"}, "S3",
                   workId + "-initial", now + 1, {}, {}, "test.flow");
    sealWork(app, workId, 1, "D-" + workId, "M1", "A1", now + 2, "test.seal");
    require(boolean(parse(app.setAssignmentState(m41Assignment, "revoked",
                                                  now + 3, "removed"), "revoke"), "ok"),
            "test.revoke");
    const std::string rejected = adoptWork(app, "REQ-" + workId, "M1", "A1",
                                           workId, 1, "D-" + workId,
                                           now + 4, "test.adopt");
    require(!boolean(parse(rejected, "test.adopt_doc"), "effective"), "test.adopt",
            "initial adoption should be refused");
}

struct InvitationRef {
    std::string id;
    std::string handoffId;
};

std::string pendingInvitationId(AppStore& app, const std::string& handoffId)
{
    const auto doc = parse(app.queryHandoff(handoffId), "test.pending");
    for (const auto& inv : doc["invitations"].GetArray()) {
        if (str(inv, "status") == "pending")
            return str(inv, "invitation_id");
    }
    return {};
}

std::string openAndInvite(AppStore& app, const std::string& workId,
                          const std::string& handoffId,
                          const std::vector<std::string>& scope,
                          const std::string& member, int64_t expires, int64_t now)
{
    const auto opened = parse(app.openHandoff("REQ-OPEN-" + handoffId, "M1", "A1",
                                              handoffId, workId, 1, "review_2",
                                              "rev_m8", scope, now), "test.open");
    require(boolean(opened, "ok"), "test.open", stringify(opened));
    const auto invited = parse(app.inviteHandoff("REQ-INV-" + handoffId, "M1", "A1",
                                                 handoffId, member, expires,
                                                 now + 1), "test.invite");
    require(boolean(invited, "ok"), "test.invite", stringify(invited));
    return str(invited, "invitation_id");
}

} // namespace

TEST(HandoffR6, ConcurrentAcceptHasSingleEffectiveHolderAndIdempotentReplay)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-handoff");
    setupBlockedReview(app, env, "H-RACE", "A41", kBase + 10000);
    const int64_t now = kBase + 10000;
    const std::string invitationId = openAndInvite(
        app, "H-RACE", "H-RACE", {"M30"}, "M30", kBase + 12000, now);
    ASSERT_FALSE(invitationId.empty());

    std::atomic<bool> go{false};
    std::string resultA, resultB;
    auto worker = [&](const std::string& requestId, std::string& out) {
        AppStore local(temp.root + "/app.sqlite");
        while (!go.load())
            std::this_thread::yield();
        out = local.respondHandoff(requestId, "M30", "A30", invitationId,
                                   "accept", "accept race", now + 500);
    };
    std::thread t1(worker, "REQ-RACE-A", std::ref(resultA));
    std::thread t2(worker, "REQ-RACE-B", std::ref(resultB));
    go.store(true);
    t1.join();
    t2.join();
    const auto docA = parse(resultA, "raceA");
    const auto docB = parse(resultB, "raceB");
    const bool okA = boolean(docA, "ok") && boolean(docA, "accepted");
    const bool okB = boolean(docB, "ok") && boolean(docB, "accepted");
    ASSERT_NE(okA, okB) << "A=" << resultA << " B=" << resultB;
    const auto& loser = okA ? docB : docA;
    EXPECT_EQ(str(loser, "reason"), "invitation_not_pending");
    const std::string winnerReq = okA ? "REQ-RACE-A" : "REQ-RACE-B";
    const std::string winnerResult = okA ? resultA : resultB;

    auto handoff = parse(app.queryHandoff("H-RACE"), "handoff");
    ASSERT_TRUE(boolean(handoff, "ok"));
    EXPECT_EQ(str(handoff["handoff"], "status"), "waiting_execution");
    EXPECT_EQ(str(handoff["handoff"], "current_member_id"), "M30");
    EXPECT_EQ(str(handoff["handoff"], "current_assignment_id"), "A30");
    EXPECT_EQ(i64(handoff["handoff"], "handoff_version"), 2);
    EXPECT_EQ(str(handoff["handoff"], "owner_member_id"), "M1");
    ASSERT_EQ(handoff["obligations"].Size(), 1);
    EXPECT_EQ(str(handoff["obligations"][0], "status"), "pending_dispatch");
    EXPECT_EQ(str(handoff["obligations"][0], "member_id"), "M30");
    EXPECT_EQ(str(handoff["obligations"][0], "assignment_id"), "A30");

    auto work = workJson(app, "H-RACE", "work");
    int requiredNodes = 0;
    for (const auto& node : work["work"]["nodes"].GetArray()) {
        if (boolean(node, "required_for_adoption"))
            ++requiredNodes;
        if (str(node, "node_id") == "rev_m8")
            EXPECT_FALSE(boolean(node, "required_for_adoption"));
        if (str(node, "node_id") == str(handoff["handoff"], "current_node_id"))
            EXPECT_TRUE(boolean(node, "required_for_adoption"));
    }
    EXPECT_EQ(requiredNodes, 2);
    EXPECT_EQ(i64(work["work"]["ledger"], "flow_count"), 1);
    EXPECT_EQ(i64(work["work"]["ledger"], "attempt_count"), 2);
    EXPECT_EQ(i64(work["work"]["ledger"], "known_total"), 1200);

    const std::string replay = app.respondHandoff(winnerReq, "M30", "A30",
                                                  invitationId, "accept",
                                                  "accept race", now + 600);
    EXPECT_EQ(replay, winnerResult);
    const auto conflict = parse(app.respondHandoff(
        winnerReq, "M30", "A30", invitationId, "accept", "changed", now + 610),
        "conflict");
    EXPECT_FALSE(boolean(conflict, "ok"));
    EXPECT_EQ(str(conflict, "reason"), "request_id_conflict");
    const auto second = parse(app.respondHandoff(
        "REQ-RACE-C", "M30", "A30", invitationId, "accept", "new", now + 620),
        "second");
    EXPECT_FALSE(boolean(second, "ok"));
    EXPECT_EQ(str(second, "reason"), "invitation_not_pending");

    AppStore reopened(temp.root + "/app.sqlite");
    ASSERT_TRUE(reopened.ok());
    auto persisted = parse(reopened.queryHandoff("H-RACE"), "persisted");
    EXPECT_EQ(str(persisted["handoff"], "current_member_id"), "M30");
    EXPECT_EQ(persisted["obligations"].Size(), 1);
    EXPECT_GE(persisted["events"].Size(), 3);
}

TEST(HandoffR6, InvitationRulesExpiryVersionAndIndependence)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-rules");
    const int64_t now = kBase + 20000;
    setupBlockedReview(app, env, "H-RULES", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-RULES", "M1", "A1", "H-RULES", "H-RULES", 1,
        "review_2", "rev_m8", {"M31", "M40", "M41", "M1", "M30", "M8"}, now),
        "rules.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto eval = parse(app.evaluateHandoffCandidates("H-RULES", now + 1), "eval");
    ASSERT_TRUE(boolean(eval, "ok"));
    for (const auto& c : eval["candidates"].GetArray()) {
        const std::string member = str(c, "member_id");
        if (member == "M31") EXPECT_EQ(str(c, "reason"), "permission_denied");
        if (member == "M40") EXPECT_EQ(str(c, "reason"), "already_participated");
        if (member == "M41") EXPECT_EQ(str(c, "reason"), "original_reviewer");
        if (member == "M1") EXPECT_EQ(str(c, "reason"), "work_owner");
        if (member == "M30") {
            EXPECT_TRUE(boolean(c, "eligible"));
            EXPECT_EQ(str(c, "assignment_id"), "A30");
        }
        if (member == "M8") {
            EXPECT_TRUE(boolean(c, "eligible"));
            EXPECT_FALSE(str(c, "assignment_id").empty());
        }
    }
    EXPECT_EQ(str(eval, "selected_member_id"), "M30");

    const auto badInvite = parse(app.inviteHandoff(
        "REQ-INV-BAD-H-RULES", "M1", "A1", "H-RULES", "M31",
        now + 1000, now + 2), "bad_invite");
    EXPECT_FALSE(boolean(badInvite, "ok"));
    EXPECT_EQ(str(badInvite, "reason"), "candidate_ineligible");
    EXPECT_EQ(str(badInvite, "detail_reason"), "permission_denied");

    const auto invite = parse(app.inviteHandoff(
        "REQ-INV-H-RULES", "M1", "A1", "H-RULES", "M30",
        now + 1000, now + 3), "invite");
    ASSERT_TRUE(boolean(invite, "ok"));
    const std::string invitationId = str(invite, "invitation_id");
    const auto wrongPerson = parse(app.respondHandoff(
        "REQ-WRONG-H-RULES", "M33", "A33", invitationId, "accept",
        "wrong actor", now + 10), "wrong_person");
    EXPECT_FALSE(boolean(wrongPerson, "ok"));
    EXPECT_EQ(str(wrongPerson, "reason"), "invitation_target_mismatch");
    const auto wrongAssignment = parse(app.respondHandoff(
        "REQ-WRONG2-H-RULES", "M30", "A31", invitationId, "accept",
        "wrong assignment", now + 11), "wrong_assignment");
    EXPECT_FALSE(boolean(wrongAssignment, "ok"));
    EXPECT_EQ(str(wrongAssignment, "reason"), "invitation_target_mismatch");

    const auto expired = parse(app.respondHandoff(
        "REQ-EXPIRED-H-RULES", "M30", "A30", invitationId, "accept",
        "at boundary", now + 1000), "expired");
    EXPECT_FALSE(boolean(expired, "ok"));
    EXPECT_EQ(str(expired, "reason"), "invitation_expired");
    auto afterExpire = parse(app.queryHandoff("H-RULES"), "after_expire");
    EXPECT_EQ(str(afterExpire["handoff"], "status"), "blocked");
    EXPECT_EQ(str(afterExpire["handoff"], "current_member_id"), "");
    EXPECT_TRUE(afterExpire["obligations"].Empty());
    for (const auto& inv : afterExpire["invitations"].GetArray())
        EXPECT_NE(str(inv, "status"), "pending");

    const auto invite2 = parse(app.inviteHandoff(
        "REQ-INV2-H-RULES", "M1", "A1", "H-RULES", "M8",
        now + 3000, now + 1100), "invite2");
    ASSERT_TRUE(boolean(invite2, "ok"));
    const std::string invitation2 = str(invite2, "invitation_id");
    ASSERT_TRUE(boolean(parse(app.applyWorkEvent(
        "H-RULES", "E-UP", "correction",
        "{\"work\":\"H-RULES\",\"base\":100,\"current\":125,\"correction\":108,\"threshold\":30}",
        now + 1150), "event"), "ok"));
    const auto stale = parse(app.respondHandoff(
        "REQ-STALE-H-RULES", "M8", "A9", invitation2, "accept",
        "stale work", now + 1200), "stale");
    EXPECT_FALSE(boolean(stale, "ok"));
    EXPECT_EQ(str(stale, "reason"), "stale_work_version");
    auto afterStale = parse(app.queryHandoff("H-RULES"), "after_stale");
    EXPECT_EQ(str(afterStale["handoff"], "current_member_id"), "");
    EXPECT_TRUE(afterStale["obligations"].Empty());
}

TEST(HandoffR6, CandidateInvalidRollbackLeavesNoHolderOrHalfTodo)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    addReviewAssignment(app, "A41Y", "M41");
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-rollback");
    const int64_t now = kBase + 30000;
    setupBlockedReview(app, env, "H-ROLL", "A41Y", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-ROLL", "M1", "A1", "H-ROLL", "H-ROLL", 1,
        "review_2", "rev_m8", {"M33"}, now), "roll.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invite = parse(app.inviteHandoff(
        "REQ-INV-H-ROLL", "M1", "A1", "H-ROLL", "M33",
        now + 1000, now + 1), "roll.invite");
    ASSERT_TRUE(boolean(invite, "ok"));
    const std::string invitationId = str(invite, "invitation_id");
    ASSERT_TRUE(boolean(parse(app.setAssignmentState("A33", "revoked", now + 2, "removed"),
                              "revoke"), "ok"));
    const auto refused = parse(app.respondHandoff(
        "REQ-ACC-H-ROLL", "M33", "A33", invitationId, "accept",
        "revoked candidate", now + 3), "roll.accept");
    EXPECT_FALSE(boolean(refused, "ok"));
    EXPECT_EQ(str(refused, "reason"), "candidate_assignment_invalid");
    EXPECT_EQ(str(refused, "detail_reason"), "assignment_revoked");
    auto handoff = parse(app.queryHandoff("H-ROLL"), "roll.handoff");
    EXPECT_EQ(str(handoff["handoff"], "current_member_id"), "");
    EXPECT_EQ(str(handoff["handoff"], "current_node_id"), "");
    EXPECT_EQ(i64(handoff["handoff"], "handoff_version"), 1);
    EXPECT_EQ(str(handoff["handoff"], "status"), "blocked");
    EXPECT_TRUE(handoff["obligations"].Empty());
    for (const auto& inv : handoff["invitations"].GetArray())
        EXPECT_NE(str(inv, "status"), "pending");
    auto work = workJson(app, "H-ROLL", "roll.work");
    EXPECT_EQ(i64(work["work"], "adopted_version"), 0);
    EXPECT_EQ(work["work"]["nodes"].Size(), 2);
    for (const auto& node : work["work"]["nodes"].GetArray())
        EXPECT_TRUE(boolean(node, "required_for_adoption"));
    EXPECT_EQ(i64(work["work"]["ledger"], "known_total"), 1200);
    EXPECT_EQ(i64(work["work"]["ledger"], "flow_count"), 1);
}

TEST(HandoffR6, FullScenarioIncludesCrossProcessRecoveryAndControls)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-scenario");
    const std::string output = runScenario("handoff", env, app, TAKT_CONTINUITY_BIN);
    const auto doc = parse(output, "scenario");
    ASSERT_TRUE(boolean(doc, "ok"));
    ASSERT_TRUE(doc["w19"]["accept_replay_equal"].IsBool());
    EXPECT_TRUE(doc["w19"]["accept_replay_equal"].GetBool());
    ASSERT_TRUE(doc["w19"]["replay_adoption_equal"].IsBool());
    EXPECT_TRUE(doc["w19"]["replay_adoption_equal"].GetBool());
    EXPECT_EQ(i64(doc["w19"]["final_work"], "adopted_version"), 1);
    EXPECT_EQ(i64(doc["w19"]["final_work"]["ledger"], "flow_count"), 2);
    EXPECT_EQ(i64(doc["w19"]["final_work"]["ledger"], "attempt_count"), 3);
    EXPECT_EQ(i64(doc["w19"]["final_work"]["ledger"], "known_total"), 1600);
    EXPECT_EQ(str(doc["w19"]["final_work"]["handoff"], "status"), "fulfilled");
    EXPECT_EQ(str(doc["controls"]["disagreement"]["work"]["handoff"], "status"), "disputed");
    EXPECT_EQ(i64(doc["controls"]["disagreement"]["work"], "adopted_version"), 0);
    EXPECT_EQ(str(doc["controls"]["substitute_revoked"]["work"]["handoff"], "status"), "blocked");
    EXPECT_EQ(i64(doc["controls"]["substitute_revoked"]["work"], "adopted_version"), 0);
    EXPECT_TRUE(doc["controls"]["no_revocation"]["work"]["handoff"].IsNull());
    const auto incomplete = parse(app.listIncomplete(), "list");
    for (const auto& item : incomplete["works"].GetArray())
        EXPECT_NE(str(item, "work_id"), "W19");
}

TEST(HandoffR6, HolderRevokedBeforeRecoveryCannotDispatch)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-predispatch");
    const int64_t now = kBase + 40000;
    setupBlockedReview(app, env, "H-PREDISP", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-PREDISP", "M1", "A1", "H-PREDISP", "H-PREDISP", 1,
        "review_2", "rev_m8", {"M33"}, now), "pre.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-H-PREDISP", "M1", "A1", "H-PREDISP", "M33",
        now + 1000, now + 1), "pre.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    const auto accepted = parse(app.respondHandoff(
        "REQ-ACC-H-PREDISP", "M33", "A33", str(invited, "invitation_id"),
        "accept", "ready", now + 2), "pre.accept");
    ASSERT_TRUE(boolean(accepted, "ok") && boolean(accepted, "accepted"));
    const std::string nodeId = str(accepted, "node_id");
    auto acceptedWork = workJson(app, "H-PREDISP", "pre.accepted_work");
    ASSERT_EQ(acceptedWork["work"]["obligations"].Size(), 1);
    EXPECT_EQ(i64(acceptedWork["work"]["ledger"], "flow_count"), 1);
    EXPECT_EQ(i64(acceptedWork["work"]["ledger"], "attempt_count"), 2);

    ASSERT_TRUE(boolean(parse(app.setAssignmentState("A33", "revoked", now + 3, "removed"),
                              "pre.revoke"), "ok"));
    const auto recovered = parse(app.recoverHandoff("H-PREDISP", env.host(),
                                                     env.port(), now + 4), "pre.recover");
    EXPECT_FALSE(boolean(recovered, "ok"));
    EXPECT_EQ(str(recovered, "reason"), "handoff_holder_invalid");
    const auto prepared = parse(app.prepareIntent(
        "H-PREDISP", 1, "S3", {nodeId}, "H-PREDISP-after-revoke", now + 5,
        nullptr, "M33", "A33"), "pre.prepare");
    EXPECT_FALSE(boolean(prepared, "ok"));
    EXPECT_EQ(str(prepared, "reason"), "node_assignment_invalid");
    auto handoff = parse(app.queryHandoff("H-PREDISP"), "pre.handoff");
    EXPECT_EQ(str(handoff["handoff"], "status"), "blocked");
    EXPECT_EQ(str(handoff["handoff"], "reason"), "handoff_holder_invalid");
    EXPECT_EQ(str(handoff["handoff"], "current_member_id"), "M33");
    EXPECT_EQ(str(handoff["handoff"], "current_node_id"), nodeId);
    EXPECT_EQ(handoff["obligations"].Size(), 1);
    EXPECT_TRUE(str(handoff["obligations"][0], "flow_id").empty());
    auto work = workJson(app, "H-PREDISP", "pre.work");
    EXPECT_EQ(i64(work["work"], "adopted_version"), 0);
    EXPECT_EQ(i64(work["work"]["ledger"], "flow_count"), 1);
    EXPECT_EQ(i64(work["work"]["ledger"], "attempt_count"), 2);
    EXPECT_EQ(i64(work["work"]["ledger"], "known_total"), 1200);
}

TEST(HandoffR6, P3RevokedInitiatorBlocksAcceptance)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-p3");
    const int64_t now = kBase + 50000;
    setupBlockedReview(app, env, "H-P3", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-P3", "M1", "A1", "H-P3", "H-P3", 1,
        "review_2", "rev_m8", {"M33"}, now), "p3.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-H-P3", "M1", "A1", "H-P3", "M33",
        now + 1000, now + 1), "p3.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    ASSERT_TRUE(boolean(parse(app.setAssignmentState("A1", "revoked", now + 6, "removed"),
                              "p3.revoke"), "ok"));
    const auto accepted = parse(app.respondHandoff(
        "REQ-ACC-H-P3", "M33", "A33", str(invited, "invitation_id"),
        "accept", "should be refused", now + 10), "p3.accept");
    EXPECT_FALSE(boolean(accepted, "ok"));
    EXPECT_EQ(str(accepted, "reason"), "owner_authorization_invalid");
    auto handoff = parse(app.queryHandoff("H-P3"), "p3.handoff");
    EXPECT_EQ(str(handoff["handoff"], "current_member_id"), "");
    EXPECT_EQ(str(handoff["handoff"], "current_node_id"), "");
    EXPECT_EQ(i64(handoff["handoff"], "handoff_version"), 1);
    EXPECT_EQ(str(handoff["handoff"], "reason"), "owner_authorization_invalid");
    EXPECT_TRUE(handoff["obligations"].Empty());
    for (const auto& inv : handoff["invitations"].GetArray())
        EXPECT_NE(str(inv, "status"), "pending");
    auto work = workJson(app, "H-P3", "p3.work");
    EXPECT_EQ(i64(work["work"], "adopted_version"), 0);
    EXPECT_EQ(i64(work["work"]["ledger"], "flow_count"), 1);
    EXPECT_EQ(i64(work["work"]["ledger"], "attempt_count"), 2);
}

TEST(HandoffR6, P4ReevaluationCannotEraseAcceptedHolder)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-p4");
    const int64_t now = kBase + 60000;
    setupBlockedReview(app, env, "H-P4", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-P4", "M1", "A1", "H-P4", "H-P4", 1,
        "review_2", "rev_m8", {"M30"}, now), "p4.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-H-P4", "M1", "A1", "H-P4", "M30",
        now + 1000, now + 1), "p4.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    const auto accepted = parse(app.respondHandoff(
        "REQ-ACC-H-P4", "M30", "A30", str(invited, "invitation_id"),
        "accept", "accepted", now + 2), "p4.accept");
    ASSERT_TRUE(boolean(accepted, "ok") && boolean(accepted, "accepted"));
    const std::string holder = str(accepted, "current_holder_member_id");
    (void)holder;
    auto before = parse(app.queryHandoff("H-P4"), "p4.before");
    const std::string beforeNext = str(before["handoff"], "next_action");
    const auto reeval = parse(app.evaluateHandoffCandidates("H-P4", now + 63),
                              "p4.reeval");
    ASSERT_TRUE(boolean(reeval, "ok"));
    EXPECT_EQ(str(reeval, "status"), "waiting_execution");
    EXPECT_EQ(str(reeval["current_holder"], "member_id"), "M30");
    EXPECT_EQ(str(reeval["current_holder"], "node_id"), str(before["handoff"], "current_node_id"));
    EXPECT_EQ(str(reeval, "next_action"), beforeNext);
    EXPECT_TRUE(boolean(reeval, "unchanged"));
    EXPECT_EQ(str(reeval, "selected_member_id"), "");
    auto after = parse(app.queryHandoff("H-P4"), "p4.after");
    EXPECT_EQ(str(after["handoff"], "status"), "waiting_execution");
    EXPECT_EQ(str(after["handoff"], "current_member_id"), "M30");
    EXPECT_EQ(str(after["handoff"], "next_action"), beforeNext);
    EXPECT_EQ(i64(after["handoff"], "handoff_version"), 2);
    EXPECT_EQ(after["obligations"].Size(), 1);
}

TEST(HandoffR6, P5DeclinedOrExpiredCandidatesAreSkippedAndNotReinvited)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    addReviewAssignment(app, "A41E2", "M41");
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-p5");
    const int64_t now = kBase + 70000;

    setupBlockedReview(app, env, "H-P5A", "A41", now);
    const auto openA = parse(app.openHandoff(
        "REQ-OPEN-H-P5A", "M1", "A1", "H-P5A", "H-P5A", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now), "p5a.open");
    ASSERT_TRUE(boolean(openA, "ok"));
    const auto invA = parse(app.inviteHandoff(
        "REQ-INV-H-P5A", "M1", "A1", "H-P5A", "M30",
        now + 100, now + 1), "p5a.invite");
    ASSERT_TRUE(boolean(invA, "ok"));
    const auto declined = parse(app.respondHandoff(
        "REQ-DEC-H-P5A", "M30", "A30", str(invA, "invitation_id"),
        "decline", "no", now + 2), "p5a.decline");
    ASSERT_TRUE(boolean(declined, "ok"));
    const auto evalA = parse(app.evaluateHandoffCandidates("H-P5A", now + 3),
                             "p5a.eval");
    ASSERT_TRUE(boolean(evalA, "ok"));
    EXPECT_EQ(str(evalA, "selected_member_id"), "M33");
    EXPECT_EQ(str(evalA, "selected_assignment_id"), "A33");
    const auto reinviteA = parse(app.inviteHandoff(
        "REQ-INV2-H-P5A", "M1", "A1", "H-P5A", "M30",
        now + 500, now + 4), "p5a.reinvite");
    EXPECT_FALSE(boolean(reinviteA, "ok"));
    EXPECT_EQ(str(reinviteA, "reason"), "candidate_already_invited");
    const auto okInviteA = parse(app.inviteHandoff(
        "REQ-INV3-H-P5A", "M1", "A1", "H-P5A", "M33",
        now + 500, now + 5), "p5a.invite_next");
    EXPECT_TRUE(boolean(okInviteA, "ok"));

    setupBlockedReview(app, env, "H-P5B", "A41E2", now + 1000);
    const auto openB = parse(app.openHandoff(
        "REQ-OPEN-H-P5B", "M1", "A1", "H-P5B", "H-P5B", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now + 1000), "p5b.open");
    ASSERT_TRUE(boolean(openB, "ok"));
    const auto invB = parse(app.inviteHandoff(
        "REQ-INV-H-P5B", "M1", "A1", "H-P5B", "M30",
        now + 1100, now + 1001), "p5b.invite");
    ASSERT_TRUE(boolean(invB, "ok"));
    const auto expired = parse(app.respondHandoff(
        "REQ-EXP-H-P5B", "M30", "A30", str(invB, "invitation_id"),
        "accept", "late", now + 1100), "p5b.expire");
    EXPECT_FALSE(boolean(expired, "ok"));
    EXPECT_EQ(str(expired, "reason"), "invitation_expired");
    const auto evalB = parse(app.evaluateHandoffCandidates("H-P5B", now + 1101),
                             "p5b.eval");
    ASSERT_TRUE(boolean(evalB, "ok"));
    EXPECT_EQ(str(evalB, "selected_member_id"), "M33");
    const auto reinviteB = parse(app.inviteHandoff(
        "REQ-INV2-H-P5B", "M1", "A1", "H-P5B", "30", // wrong member id also refused
        now + 1500, now + 1102), "p5b.reinvite_wrong");
    EXPECT_FALSE(boolean(reinviteB, "ok"));
    const auto reinviteM30 = parse(app.inviteHandoff(
        "REQ-INV3-H-P5B", "M1", "A1", "H-P5B", "M30",
        now + 1500, now + 1103), "p5b.reinvite");
    EXPECT_FALSE(boolean(reinviteM30, "ok"));
    EXPECT_EQ(str(reinviteM30, "reason"), "candidate_already_invited");
}

namespace {

void execRawSql(const std::string& path, const std::string& sql)
{
    sqlite3* db = nullptr;
    require(sqlite3_open(path.c_str(), &db) == SQLITE_OK, "raw.open", "open failed");
    sqlite3_busy_timeout(db, 5000);
    char* message = nullptr;
    const int rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &message);
    const std::string detail = message ? message : "";
    if (message)
        sqlite3_free(message);
    sqlite3_close(db);
    require(rc == SQLITE_OK, "raw.exec", detail + " sql=" + sql);
}

void runP6FailureCase(const std::string& workId, const std::string& triggerTable,
                      const std::string& triggerName)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-p6");
    const int64_t now = kBase + 80000;
    setupBlockedReview(app, env, workId, "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-" + workId, "M1", "A1", workId, workId, 1,
        "review_2", "rev_m8", {"M30"}, now), "p6.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-" + workId, "M1", "A1", workId, "M30",
        now + 1000, now + 1), "p6.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    const std::string invitationId = str(invited, "invitation_id");
    const std::string trigger = "CREATE TRIGGER " + triggerName + " BEFORE INSERT ON "
        + triggerTable + " BEGIN SELECT RAISE(ABORT, 'test failure'); END;";
    execRawSql(temp.root + "/app.sqlite", trigger);
    const std::string failedText = app.respondHandoff(
        "REQ-ACC-" + workId, "M30", "A30", invitationId, "accept",
        "write should fail", now + 10);
    const auto failed = parse(failedText, "p6.fail");
    EXPECT_FALSE(boolean(failed, "ok")) << failedText;
    auto handoff = parse(app.queryHandoff(workId), "p6.after_fail");
    EXPECT_EQ(str(handoff["handoff"], "current_member_id"), "");
    EXPECT_EQ(str(handoff["handoff"], "current_node_id"), "");
    EXPECT_EQ(i64(handoff["handoff"], "handoff_version"), 1);
    EXPECT_EQ(str(handoff["handoff"], "status"), "inviting");
    EXPECT_TRUE(handoff["obligations"].Empty());
    bool stillPending = false;
    for (const auto& inv : handoff["invitations"].GetArray()) {
        if (str(inv, "status") == "pending")
            stillPending = true;
    }
    EXPECT_TRUE(stillPending);
    for (const auto& event : handoff["events"].GetArray())
        EXPECT_NE(str(event, "kind"), "handoff_accepted");
    auto work = workJson(app, workId, "p6.work_after_fail");
    EXPECT_EQ(work["work"]["nodes"].Size(), 2);
    EXPECT_EQ(i64(work["work"]["ledger"], "flow_count"), 1);
    EXPECT_EQ(i64(work["work"]["ledger"], "attempt_count"), 2);

    execRawSql(temp.root + "/app.sqlite", "DROP TRIGGER " + triggerName + ";");
    const auto retried = parse(app.respondHandoff(
        "REQ-ACC-" + workId, "M30", "A30", invitationId, "accept",
        "write should fail", now + 11), "p6.retry");
    ASSERT_TRUE(boolean(retried, "ok")) << stringify(retried);
    ASSERT_TRUE(boolean(retried, "accepted"));
    auto after = parse(app.queryHandoff(workId), "p6.after_retry");
    EXPECT_EQ(str(after["handoff"], "current_member_id"), "M30");
    EXPECT_EQ(i64(after["handoff"], "handoff_version"), 2);
    EXPECT_EQ(after["obligations"].Size(), 1);
    bool acceptedEvent = false;
    for (const auto& event : after["events"].GetArray())
        if (str(event, "kind") == "handoff_accepted")
            acceptedEvent = true;
    EXPECT_TRUE(acceptedEvent);
}

} // namespace

TEST(HandoffR6, P6EventWriteFailureRollsBackAndCanRetry)
{
    runP6FailureCase("H-P6A", "handoff_event", "fail_accept_event");
}

TEST(HandoffR6, P6RequestWriteFailureRollsBackAndCanRetry)
{
    runP6FailureCase("H-P6B", "handoff_request", "fail_accept_request");
}

namespace {

std::string inviteNextFromEvaluation(AppStore& app, const std::string& handoffId,
                                     const std::string& requestId,
                                     int64_t expires, int64_t now)
{
    const auto eval = parse(app.evaluateHandoffCandidates(handoffId, now), "order.eval");
    require(boolean(eval, "ok"), "order.eval", stringify(eval));
    const std::string member = str(eval, "selected_member_id");
    const std::string assignment = str(eval, "selected_assignment_id");
    if (member.empty() || assignment.empty())
        return {};
    const auto handoff = parse(app.queryHandoff(handoffId), "order.handoff");
    const auto invited = parse(app.inviteHandoff(
        requestId, str(handoff["handoff"], "owner_member_id"),
        str(handoff["handoff"], "owner_assignment_id"),
        handoffId, member, expires, now + 1), "order.invite");
    require(boolean(invited, "ok"), "order.invite", stringify(invited));
    return str(invited, "invitation_id");
}

std::string invitationTargetMember(AppStore& app, const std::string& handoffId,
                                   const std::string& invitationId)
{
    const auto doc = parse(app.queryHandoff(handoffId), "order.ident");
    for (const auto& inv : doc["invitations"].GetArray()) {
        if (str(inv, "invitation_id") == invitationId)
            return str(inv, "member_id");
    }
    return {};
}

} // namespace

TEST(HandoffR6, NextInvitationConsumesEvaluatedCandidateOrder)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    addReviewAssignment(app, "A41O1", "M41");
    addReviewAssignment(app, "A41O2", "M41");
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-order");
    const int64_t now = kBase + 90000;
    setupBlockedReview(app, env, "H-ORDER-A", "A41O1", now);
    setupBlockedReview(app, env, "H-ORDER-B", "A41O2", now + 1000);
    auto open = [&](const std::string& workId, const std::vector<std::string>& scope,
                    int64_t time) {
        const auto doc = parse(app.openHandoff("REQ-OPEN-" + workId, "M1", "A1",
                                               workId, workId, 1, "review_2",
                                               "rev_m8", scope, time), "order.open");
        require(boolean(doc, "ok"), "order.open", stringify(doc));
    };
    open("H-ORDER-A", {"M30", "M33"}, now + 1);
    open("H-ORDER-B", {"M33", "M30"}, now + 1001);
    const std::string firstA = inviteNextFromEvaluation(
        app, "H-ORDER-A", "REQ-INV-A1", now + 500, now + 2);
    const std::string firstB = inviteNextFromEvaluation(
        app, "H-ORDER-B", "REQ-INV-B1", now + 1500, now + 1002);
    ASSERT_EQ(invitationTargetMember(app, "H-ORDER-A", firstA), "M30");
    ASSERT_EQ(invitationTargetMember(app, "H-ORDER-B", firstB), "M33");
    for (const auto& entry : std::vector<std::pair<std::string, int64_t>>{
             {"H-ORDER-A", now + 200}, {"H-ORDER-B", now + 1200}}) {
        const auto doc = parse(app.queryHandoff(entry.first), "order.decline_prep");
        std::string member, assignment;
        for (const auto& inv : doc["invitations"].GetArray()) {
            if (str(inv, "invitation_id") == (entry.first == "H-ORDER-A" ? firstA : firstB)) {
                member = str(inv, "member_id");
                assignment = str(inv, "assignment_id");
            }
        }
        const auto declined = parse(app.respondHandoff(
            "REQ-DECLINE-" + entry.first, member, assignment,
            entry.first == "H-ORDER-A" ? firstA : firstB,
            "decline", "decline for order test", entry.second), "order.decline");
        require(boolean(declined, "ok"), "order.decline", stringify(declined));
    }
    const std::string secondA = inviteNextFromEvaluation(
        app, "H-ORDER-A", "REQ-INV-A2", now + 1000, now + 201);
    const std::string secondB = inviteNextFromEvaluation(
        app, "H-ORDER-B", "REQ-INV-B2", now + 2000, now + 1201);
    EXPECT_EQ(invitationTargetMember(app, "H-ORDER-A", secondA), "M33");
    EXPECT_EQ(invitationTargetMember(app, "H-ORDER-B", secondB), "M30");
    auto acceptInvitation = [&](const std::string& workId, const std::string& invitationId,
                                const std::string& requestId, int64_t time) {
        const auto doc = parse(app.queryHandoff(workId), "order.accept_prep");
        std::string member, assignment;
        for (const auto& inv : doc["invitations"].GetArray()) {
            if (str(inv, "invitation_id") == invitationId) {
                member = str(inv, "member_id");
                assignment = str(inv, "assignment_id");
            }
        }
        const auto accepted = parse(app.respondHandoff(
            requestId, member, assignment, invitationId, "accept",
            "accept for order test", time), "order.accept");
        require(boolean(accepted, "ok") && boolean(accepted, "accepted"),
                "order.accept", stringify(accepted));
        return str(accepted, "current_member_id");
    };
    EXPECT_EQ(acceptInvitation("H-ORDER-A", secondA, "REQ-ACCEPT-A2", now + 300), "M33");
    EXPECT_EQ(acceptInvitation("H-ORDER-B", secondB, "REQ-ACCEPT-B2", now + 1300), "M30");
    const auto holderA = parse(app.queryHandoff("H-ORDER-A"), "order.holderA");
    const auto holderB = parse(app.queryHandoff("H-ORDER-B"), "order.holderB");
    EXPECT_EQ(str(holderA["handoff"], "current_member_id"), "M33");
    EXPECT_EQ(str(holderB["handoff"], "current_member_id"), "M30");
}

TEST(HandoffR6, ReworkOpenAndInviteRequestFailuresRollBackCleanly)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-rework-open");
    const int64_t now = kBase + 100000;
    setupBlockedReview(app, env, "H-OPENFAIL", "A41", now);

    execRawSql(temp.root + "/app.sqlite",
               "CREATE TRIGGER fail_open_req BEFORE INSERT ON handoff_request "
               "WHEN NEW.kind='open_handoff' BEGIN SELECT RAISE(ABORT, 'err'); END;");
    const std::string openText = app.openHandoff(
        "REQ-OPEN-H-OPENFAIL", "M1", "A1", "H-OPENFAIL", "H-OPENFAIL", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now + 1);
    EXPECT_FALSE(boolean(parse(openText, "open_fail"), "ok")) << openText;
    auto afterFail = workJson(app, "H-OPENFAIL", "open_fail.work");
    EXPECT_TRUE(afterFail["work"]["handoff"].IsNull());
    EXPECT_TRUE(afterFail["work"]["handoffs"].Empty());
    EXPECT_TRUE(afterFail["work"]["obligations"].Empty());
    execRawSql(temp.root + "/app.sqlite", "DROP TRIGGER fail_open_req;");
    const std::string openRetry = app.openHandoff(
        "REQ-OPEN-H-OPENFAIL", "M1", "A1", "H-OPENFAIL", "H-OPENFAIL", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now + 1);
    ASSERT_TRUE(boolean(parse(openRetry, "open_retry"), "ok")) << openRetry;
    EXPECT_EQ(app.openHandoff("REQ-OPEN-H-OPENFAIL", "M1", "A1", "H-OPENFAIL",
                              "H-OPENFAIL", 1, "review_2", "rev_m8",
                              {"M30", "M33"}, now + 1), openRetry);
    auto afterRetry = workJson(app, "H-OPENFAIL", "open_retry.work");
    ASSERT_EQ(afterRetry["work"]["handoffs"].Size(), 1);
    EXPECT_EQ(str(afterRetry["work"]["handoff"], "status"), "open");

    execRawSql(temp.root + "/app.sqlite",
               "CREATE TRIGGER fail_invite_req BEFORE INSERT ON handoff_request "
               "WHEN NEW.kind='invite' BEGIN SELECT RAISE(ABORT, 'err'); END;");
    const std::string inviteText = app.inviteHandoff(
        "REQ-INV-H-OPENFAIL", "M1", "A1", "H-OPENFAIL", "M30",
        now + 1000, now + 2);
    EXPECT_FALSE(boolean(parse(inviteText, "invite_fail"), "ok")) << inviteText;
    auto inviteFail = parse(app.queryHandoff("H-OPENFAIL"), "invite_fail.handoff");
    EXPECT_EQ(str(inviteFail["handoff"], "status"), "open");
    EXPECT_TRUE(inviteFail["invitations"].Empty());
    for (const auto& ev : inviteFail["events"].GetArray())
        EXPECT_NE(str(ev, "kind"), "invitation_sent");
    execRawSql(temp.root + "/app.sqlite", "DROP TRIGGER fail_invite_req;");
    const std::string inviteRetry = app.inviteHandoff(
        "REQ-INV-H-OPENFAIL", "M1", "A1", "H-OPENFAIL", "M30",
        now + 1000, now + 2);
    ASSERT_TRUE(boolean(parse(inviteRetry, "invite_retry"), "ok")) << inviteRetry;
    EXPECT_EQ(app.inviteHandoff("REQ-INV-H-OPENFAIL", "M1", "A1", "H-OPENFAIL",
                                "M30", now + 1000, now + 2), inviteRetry);
    auto inviteOk = parse(app.queryHandoff("H-OPENFAIL"), "invite_ok.handoff");
    EXPECT_EQ(inviteOk["invitations"].Size(), 1);
    EXPECT_EQ(str(inviteOk["invitations"][0], "status"), "pending");
    EXPECT_EQ(str(inviteOk["handoff"], "status"), "inviting");
}

TEST(HandoffR6, ReworkDeclineInvitationUpdateFailureRollsBack)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-rework-decline-update");
    const int64_t now = kBase + 110000;
    setupBlockedReview(app, env, "H-DECLUPDATE", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-DECLUPDATE", "M1", "A1", "H-DECLUPDATE", "H-DECLUPDATE", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now + 1), "declup.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-H-DECLUPDATE", "M1", "A1", "H-DECLUPDATE", "M30",
        now + 1000, now + 2), "declup.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    const std::string invId = str(invited, "invitation_id");
    execRawSql(temp.root + "/app.sqlite",
               "CREATE TRIGGER fail_decline_update BEFORE UPDATE ON handoff_invitation "
               "WHEN NEW.status='declined' BEGIN SELECT RAISE(ABORT, 'err'); END;");
    const std::string failedText = app.respondHandoff(
        "REQ-DECLINE-H-DECLUPDATE", "M30", "A30", invId, "decline",
        "unavailable", now + 5);
    EXPECT_FALSE(boolean(parse(failedText, "declup.fail"), "ok")) << failedText;
    auto afterFail = parse(app.queryHandoff("H-DECLUPDATE"), "declup.after_fail");
    EXPECT_EQ(str(afterFail["handoff"], "status"), "inviting");
    EXPECT_EQ(str(afterFail["invitations"][0], "status"), "pending");
    for (const auto& ev : afterFail["events"].GetArray())
        EXPECT_NE(str(ev, "kind"), "invitation_declined");
    execRawSql(temp.root + "/app.sqlite", "DROP TRIGGER fail_decline_update;");
    const std::string retriedText = app.respondHandoff(
        "REQ-DECLINE-H-DECLUPDATE", "M30", "A30", invId, "decline",
        "unavailable", now + 5);
    const auto retried = parse(retriedText, "declup.retry");
    ASSERT_TRUE(boolean(retried, "ok")) << retriedText;
    EXPECT_EQ(str(retried, "status"), "declined");
    auto after = parse(app.queryHandoff("H-DECLUPDATE"), "declup.after");
    EXPECT_EQ(str(after["invitations"][0], "status"), "declined");
    EXPECT_EQ(str(after["handoff"], "status"), "blocked");
    EXPECT_EQ(app.respondHandoff("REQ-DECLINE-H-DECLUPDATE", "M30", "A30",
                                 invId, "decline", "unavailable", now + 6),
              retriedText);
    const auto nextInvite = parse(app.inviteHandoff(
        "REQ-INV2-H-DECLUPDATE", "M1", "A1", "H-DECLUPDATE", "M33",
        now + 2000, now + 7), "declup.next");
    EXPECT_TRUE(boolean(nextInvite, "ok")) << stringify(nextInvite);
}

TEST(HandoffR6, ReworkDeclineReceiptFailureRollsBackAndReplays)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-rework-decline-req");
    const int64_t now = kBase + 120000;
    setupBlockedReview(app, env, "H-DECLREQ", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-DECLREQ", "M1", "A1", "H-DECLREQ", "H-DECLREQ", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now + 1), "declreq.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-H-DECLREQ", "M1", "A1", "H-DECLREQ", "M30",
        now + 1000, now + 2), "declreq.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    const std::string invId = str(invited, "invitation_id");
    execRawSql(temp.root + "/app.sqlite",
               "CREATE TRIGGER fail_decline_request BEFORE INSERT ON handoff_request "
               "BEGIN SELECT RAISE(ABORT, 'err'); END;");
    const std::string failedText = app.respondHandoff(
        "REQ-DECLINE-H-DECLREQ", "M30", "A30",
        invId, "decline", "unavailable", now + 5);
    EXPECT_FALSE(boolean(parse(failedText, "declreq.fail"), "ok")) << failedText;
    auto afterFail = parse(app.queryHandoff("H-DECLREQ"), "declreq.after_fail");
    EXPECT_EQ(str(afterFail["handoff"], "status"), "inviting");
    EXPECT_EQ(str(afterFail["invitations"][0], "status"), "pending");
    for (const auto& ev : afterFail["events"].GetArray())
        EXPECT_NE(str(ev, "kind"), "invitation_declined");
    execRawSql(temp.root + "/app.sqlite", "DROP TRIGGER fail_decline_request;");
    const std::string retriedText = app.respondHandoff(
        "REQ-DECLINE-H-DECLREQ", "M30", "A30", invId, "decline",
        "unavailable", now + 5);
    const auto retried = parse(retriedText, "declreq.retry");
    ASSERT_TRUE(boolean(retried, "ok")) << retriedText;
    EXPECT_EQ(str(retried, "status"), "declined");
    auto after = parse(app.queryHandoff("H-DECLREQ"), "declreq.after");
    EXPECT_EQ(str(after["invitations"][0], "status"), "declined");
    EXPECT_EQ(str(after["handoff"], "status"), "blocked");
    EXPECT_EQ(app.respondHandoff("REQ-DECLINE-H-DECLREQ", "M30", "A30",
                                 invId, "decline", "unavailable", now + 6),
              retriedText);
    bool declinedEvent = false;
    for (const auto& ev : after["events"].GetArray())
        if (str(ev, "kind") == "invitation_declined")
            declinedEvent = true;
    EXPECT_TRUE(declinedEvent);
    const auto nextInvite = parse(app.inviteHandoff(
        "REQ-INV2-H-DECLREQ", "M1", "A1", "H-DECLREQ", "M33",
        now + 2000, now + 7), "declreq.next");
    EXPECT_TRUE(boolean(nextInvite, "ok")) << stringify(nextInvite);
}

TEST(HandoffR6, ReworkExpiryWriteFailuresRollBack)
{
    HandoffRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    seedHandoff(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-rework-expiry");
    const int64_t now = kBase + 130000;
    setupBlockedReview(app, env, "H-EXPFAIL", "A41", now);
    const auto opened = parse(app.openHandoff(
        "REQ-OPEN-H-EXPFAIL", "M1", "A1", "H-EXPFAIL", "H-EXPFAIL", 1,
        "review_2", "rev_m8", {"M30", "M33"}, now + 1), "expfail.open");
    ASSERT_TRUE(boolean(opened, "ok"));
    const auto invited = parse(app.inviteHandoff(
        "REQ-INV-H-EXPFAIL", "M1", "A1", "H-EXPFAIL", "M30",
        now + 100, now + 2), "expfail.invite");
    ASSERT_TRUE(boolean(invited, "ok"));
    const std::string invId = str(invited, "invitation_id");

    execRawSql(temp.root + "/app.sqlite",
               "CREATE TRIGGER fail_expire_update BEFORE UPDATE ON handoff_invitation "
               "WHEN NEW.status='expired' BEGIN SELECT RAISE(ABORT, 'err'); END;");
    const std::string failedText = app.respondHandoff(
        "REQ-EXPIRED-H-EXPFAIL", "M30", "A30", invId, "accept",
        "too late", now + 100);
    EXPECT_FALSE(boolean(parse(failedText, "expfail.fail"), "ok")) << failedText;
    auto afterFail = parse(app.queryHandoff("H-EXPFAIL"), "expfail.after_fail");
    EXPECT_EQ(str(afterFail["handoff"], "status"), "inviting");
    EXPECT_EQ(str(afterFail["invitations"][0], "status"), "pending");
    for (const auto& ev : afterFail["events"].GetArray())
        EXPECT_NE(str(ev, "kind"), "invitation_expired");
    const auto failedExpire = parse(app.expireHandoffInvitations("H-EXPFAIL", now + 101),
                                    "expfail.expire_fail");
    EXPECT_FALSE(boolean(failedExpire, "ok")) << stringify(failedExpire);
    auto afterExpireFail = parse(app.queryHandoff("H-EXPFAIL"), "expfail.after_expire_fail");
    EXPECT_EQ(str(afterExpireFail["invitations"][0], "status"), "pending");

    execRawSql(temp.root + "/app.sqlite", "DROP TRIGGER fail_expire_update;");
    const std::string retriedText = app.respondHandoff(
        "REQ-EXPIRED-H-EXPFAIL", "M30", "A30", invId, "accept",
        "too late", now + 100);
    const auto retried = parse(retriedText, "expfail.retry");
    EXPECT_FALSE(boolean(retried, "ok"));
    EXPECT_EQ(str(retried, "reason"), "invitation_expired");
    auto after = parse(app.queryHandoff("H-EXPFAIL"), "expfail.after");
    EXPECT_EQ(str(after["invitations"][0], "status"), "expired");
    EXPECT_EQ(str(after["handoff"], "status"), "blocked");
    EXPECT_EQ(str(after["handoff"], "reason"), "invitation_expired");
    bool expiredEvent = false;
    for (const auto& ev : after["events"].GetArray())
        if (str(ev, "kind") == "invitation_expired")
            expiredEvent = true;
    EXPECT_TRUE(expiredEvent);
    const auto nextInvite = parse(app.inviteHandoff(
        "REQ-INV2-H-EXPFAIL", "M1", "A1", "H-EXPFAIL", "M33",
        now + 1000, now + 200), "expfail.next");
    EXPECT_TRUE(boolean(nextInvite, "ok")) << stringify(nextInvite);
}
