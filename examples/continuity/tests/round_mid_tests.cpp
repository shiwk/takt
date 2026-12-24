#include <gtest/gtest.h>

#include <filesystem>
#include <string>

#include <cstdlib>
#include <unistd.h>

#include "app_store.hpp"
#include "continuity_harness.hpp"
#include "scenario_support.hpp"

using namespace continuity;
using namespace continuity::detail;

namespace {

struct MidTempRoot {
    std::string parent;
    std::string root;
    MidTempRoot()
    {
        char pattern[] = "/tmp/takt-continuity-mid-XXXXXX";
        char* made = ::mkdtemp(pattern);
        if (!made)
            throw std::runtime_error("mkdtemp failed");
        parent = made;
        root = parent + "/run";
        std::filesystem::create_directory(root);
    }
    ~MidTempRoot()
    {
        std::error_code error;
        std::filesystem::remove_all(parent, error);
    }
};

takt::sdk::ClientConfig testClientConfig(const ContinuityEnv& env)
{
    takt::sdk::ClientConfig cfg;
    cfg.host = env.host();
    cfg.port = env.port();
    cfg.pollMs = 10;
    cfg.flowTimeoutSeconds = 10;
    return cfg;
}

bool lookupKey(const ContinuityEnv& env, const std::string& key,
               std::string* flowId = nullptr)
{
    takt::sdk::Client client(testClientConfig(env));
    const auto result = client.lookup(key);
    if (flowId)
        *flowId = result.flowId;
    return result.ok && !result.flowId.empty();
}

const std::string kReviewFixture =
    "{\"work\":\"W\",\"base\":100,\"current\":125,\"correction\":108,"
    "\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";

int64_t t1Base() { return 1'700'000'000'000LL; }

void setupT1(AppStore& app, int64_t base)
{
    std::string error;
    require(app.addMember("M1", "Owner One", &error), "t1.member", error);
    require(app.addMember("M4", "Reviewer Four", &error), "t1.member", error);
    require(app.addPosition("POS-OWNER", "Owner", &error), "t1.pos", error);
    require(app.addPosition("POS-REVIEWER", "Reviewer", &error), "t1.pos", error);
    AssignmentInput owner;
    owner.id = "A1";
    owner.memberId = "M1";
    owner.positionId = "POS-OWNER";
    owner.orgUnit = "review";
    owner.startMs = base - 1000;
    owner.permissions = "own,adopt,propose,execute,review";
    require(app.addAssignment(owner, &error), "t1.assign", error);
    AssignmentInput reviewer;
    reviewer.id = "A7";
    reviewer.memberId = "M4";
    reviewer.positionId = "POS-REVIEWER";
    reviewer.orgUnit = "review";
    reviewer.startMs = base - 1000;
    reviewer.endMs = base + 600;
    reviewer.permissions = "execute,review,propose";
    require(app.addAssignment(reviewer, &error), "t1.assign", error);
    ConfigInput s3;
    s3.id = "S3";
    s3.label = "S3";
    s3.version = 3;
    s3.runtime = "capsule";
    s3.agentId = "s3-worker";
    s3.model = "sim-model";
    s3.sandbox = "read-only";
    s3.network = "none";
    s3.maxTurns = 1;
    s3.wallSeconds = 30;
    require(app.addConfig(s3, &error), "t1.config", error);
    require(boolean(parse(app.createWork("W", "review", "T1 work", "M1", "A1",
                                         kReviewFixture, base), "t1.create"), "ok"),
            "t1.create");
    require(boolean(parse(app.addWorkNode({"W", "J1", "reviewer", "M4", "A7", "S3", true}),
                          "t1.node"), "ok"), "t1.node");
}

std::string prepareT1(AppStore& app, int64_t now, const std::string& key)
{
    auto prepared = parse(app.prepareIntent("W", 1, "S3", {"J1"}, key, now,
                                            nullptr, "M4", "A7"), "t1.prepare");
    require(boolean(prepared, "ok"), "t1.prepare", stringify(prepared));
    return str(prepared, "intent_id");
}

} // namespace

TEST(ContinuityRoundMid, T1_SendPrecheckBlocksRevocationDepartureExpiryAndVersionChange)
{
    const int64_t base = t1Base();
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        setupT1(app, base);
        ContinuityEnv env(temp.root);
        env.startController();
        const std::string intent = prepareT1(app, base + 1, "t1-revoke");
        ASSERT_TRUE(boolean(parse(app.setAssignmentState("A7", "revoked", base + 40, "revoked"),
                                  "revoke"), "ok"));
        const auto submit = parse(app.submitIntent(intent, env.host(), env.port(),
                                                   base + 50, true), "submit");
        EXPECT_FALSE(boolean(submit, "ok"));
        EXPECT_EQ(str(submit, "reason"), "assignment_revoked");
        EXPECT_EQ(str(submit, "stage"), "send_precheck");
        EXPECT_EQ(str(submit, "responsible_member_id"), "M1");
        EXPECT_FALSE(str(submit, "next_action").empty());
        EXPECT_FALSE(lookupKey(env, "t1-revoke"));
        auto work = workJson(app, "W", "query");
        ASSERT_EQ(work["work"]["intents"].Size(), 1);
        EXPECT_EQ(str(work["work"]["intents"][0]["block"], "reason"), "assignment_revoked");
        EXPECT_EQ(str(work["work"]["intents"][0]["block"], "responsible_member_id"), "M1");
        EXPECT_TRUE(str(work["work"]["intents"][0], "flow_id").empty());
    }
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        setupT1(app, base);
        ContinuityEnv env(temp.root);
        env.startController();
        const std::string intent = prepareT1(app, base + 1, "t1-depart");
        ASSERT_TRUE(boolean(parse(app.departMember("M4", base + 40), "depart"), "ok"));
        const auto submit = parse(app.submitIntent(intent, env.host(), env.port(),
                                                   base + 50, true), "submit");
        EXPECT_FALSE(boolean(submit, "ok"));
        EXPECT_EQ(str(submit, "reason"), "member_departed");
        EXPECT_FALSE(lookupKey(env, "t1-depart"));
    }
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        setupT1(app, base);
        ContinuityEnv env(temp.root);
        env.startController();
        const std::string intent = prepareT1(app, base + 1, "t1-expire");
        const auto submit = parse(app.submitIntent(intent, env.host(), env.port(),
                                                   base + 600, true), "submit");
        EXPECT_FALSE(boolean(submit, "ok"));
        EXPECT_EQ(str(submit, "reason"), "assignment_expired");
        EXPECT_FALSE(lookupKey(env, "t1-expire"));
    }
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        setupT1(app, base);
        ContinuityEnv env(temp.root);
        env.startController();
        const std::string intent = prepareT1(app, base + 1, "t1-stale");
        ASSERT_TRUE(boolean(parse(app.applyWorkEvent(
            "W", "E1", "correction",
            "{\"work\":\"W\",\"base\":100,\"current\":125,\"correction\":108,\"threshold\":30}",
            base + 40), "event"), "ok"));
        const auto submit = parse(app.submitIntent(intent, env.host(), env.port(),
                                                   base + 50, true), "submit");
        EXPECT_FALSE(boolean(submit, "ok"));
        EXPECT_EQ(str(submit, "reason"), "stale_work_version");
        EXPECT_FALSE(lookupKey(env, "t1-stale"));
    }
}

TEST(ContinuityRoundMid, T1_RecoverPrecheckAndReadOnlyRecoveryAfterRevocation)
{
    const int64_t base = t1Base();
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        setupT1(app, base);
        ContinuityEnv env(temp.root);
        env.startController();
        const std::string intent = prepareT1(app, base + 1, "t1-recover-revoked");
        ASSERT_TRUE(boolean(parse(app.setAssignmentState("A7", "revoked", base + 40, "revoked"),
                                  "revoke"), "ok"));
        const auto recover = parse(app.recoverIntent(intent, env.host(), env.port(),
                                                     base + 50), "recover");
        EXPECT_FALSE(boolean(recover, "ok"));
        EXPECT_EQ(str(recover, "reason"), "assignment_revoked");
        EXPECT_EQ(str(recover, "stage"), "send_precheck");
        EXPECT_FALSE(lookupKey(env, "t1-recover-revoked"));
    }
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        setupT1(app, base);
        ContinuityEnv env(temp.root);
        env.startController();
        const std::string intent = prepareT1(app, base + 1, "t1-readonly-recover");
        const auto submitted = parse(app.submitIntent(intent, env.host(), env.port(),
                                                      base + 20, false), "submit");
        ASSERT_TRUE(boolean(submitted, "ok"));
        ASSERT_TRUE(boolean(submitted, "controller_accepted"));
        EXPECT_TRUE(str(submitted, "flow_id").empty());
        std::string originalFlow;
        ASSERT_TRUE(lookupKey(env, "t1-readonly-recover", &originalFlow));
        ASSERT_TRUE(boolean(parse(app.setAssignmentState("A7", "revoked", base + 40, "revoked"),
                                  "revoke"), "ok"));
        const auto recover = parse(app.recoverIntent(intent, env.host(), env.port(),
                                                     base + 50), "recover");
        ASSERT_TRUE(boolean(recover, "ok"));
        EXPECT_TRUE(boolean(recover, "recovered_by_lookup"));
        EXPECT_EQ(str(recover, "flow_id"), originalFlow);
        const auto again = parse(app.recoverIntent(intent, env.host(), env.port(),
                                                   base + 60), "recover_again");
        ASSERT_TRUE(boolean(again, "ok"));
        EXPECT_TRUE(boolean(again, "recovered_by_query"));
        std::string afterFlow;
        ASSERT_TRUE(lookupKey(env, "t1-readonly-recover", &afterFlow));
        EXPECT_EQ(afterFlow, originalFlow);
    }
}

TEST(ContinuityRoundMid, T2_TwoConnectionsSeeRevocationsAndCannotReuseOldAuthority)
{
    const int64_t base = t1Base();
    MidTempRoot temp;
    AppStore a(temp.root + "/app.sqlite");
    AppStore b(temp.root + "/app.sqlite");
    ASSERT_TRUE(a.ok() && b.ok());
    seedBase(a, base);
    EXPECT_TRUE(boolean(parse(a.checkAuthorization("M4", "A7", "review", base + 200), "auth"), "ok"));
    ASSERT_TRUE(boolean(parse(b.setAssignmentState("A7", "revoked", base + 220, "removed"), "revoke"), "ok"));
    EXPECT_EQ(str(parse(a.checkAuthorization("M4", "A7", "review", base + 230), "a_check"), "reason"),
              "assignment_revoked");
    EXPECT_EQ(str(parse(b.checkAuthorization("M4", "A7", "review", base + 230), "b_check"), "reason"),
              "assignment_revoked");
    ASSERT_TRUE(boolean(parse(a.checkAuthorization("M10", "A10", "review", base + 300), "active"), "ok"));
    ASSERT_TRUE(boolean(parse(b.setAssignmentState("A10", "paused", base + 320, "pause"), "pause"), "ok"));
    EXPECT_EQ(str(parse(a.checkAuthorization("M10", "A10", "review", base + 330), "paused"), "reason"),
              "assignment_paused");
    ASSERT_TRUE(boolean(parse(b.setAssignmentState("A10", "active", base + 340, "resume"), "resume"), "ok"));
    EXPECT_TRUE(boolean(parse(a.checkAuthorization("M10", "A10", "review", base + 350), "resumed"), "ok"));
    ASSERT_TRUE(boolean(parse(b.departMember("M12", base + 400), "depart"), "ok"));
    EXPECT_EQ(str(parse(a.checkAuthorization("M12", "A12", "review", base + 410), "departed"), "reason"),
              "member_departed");
    {
        AppStore reopened(temp.root + "/app.sqlite");
        ASSERT_TRUE(reopened.ok());
        EXPECT_EQ(str(parse(reopened.checkAuthorization("M4", "A7", "review", base + 500), "reopen"), "reason"),
                  "assignment_revoked");
        EXPECT_EQ(str(parse(reopened.checkAuthorization("M12", "A12", "review", base + 500), "reopen2"), "reason"),
                  "member_departed");
    }
}

TEST(ContinuityRoundMid, T3_MemberIdentityAndTerminalAssignmentsCannotBeRevived)
{
    const int64_t base = t1Base();
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        seedBase(app, base);
        ASSERT_TRUE(boolean(parse(app.departMember("M4", base + 200), "depart"), "ok"));
        std::string error;
        EXPECT_FALSE(app.addMember("M4", "Replacement Name", &error));
        EXPECT_EQ(error, "member_identity_conflict");
        EXPECT_TRUE(app.addMember("M4", "Reviewer Four", &error));
        auto departed = parse(app.checkAuthorization("M4", "A7", "review", base + 220), "check");
        EXPECT_FALSE(boolean(departed, "ok"));
        EXPECT_EQ(str(departed, "reason"), "member_departed");
        AssignmentInput a8;
        a8.id = "A8-new";
        a8.memberId = "M4";
        a8.positionId = "POS-REVIEWER";
        a8.orgUnit = "review";
        a8.startMs = base + 190;
        a8.permissions = "execute,review,propose";
        EXPECT_TRUE(app.addAssignment(a8, &error));
        auto newCheck = parse(app.checkAuthorization("M4", "A8-new", "review", base + 220), "check2");
        EXPECT_FALSE(boolean(newCheck, "ok"));
        EXPECT_EQ(str(newCheck, "reason"), "member_departed");
    }
    {
        MidTempRoot temp;
        AppStore app(temp.root + "/app.sqlite");
        seedBase(app, base);
        ASSERT_TRUE(boolean(parse(app.setAssignmentState("A7", "revoked", base + 210, "revoked"), "revoke"), "ok"));
        auto revive = parse(app.setAssignmentState("A7", "active", base + 200, "old-active"), "revive");
        EXPECT_FALSE(boolean(revive, "ok"));
        EXPECT_EQ(str(revive, "reason"), "assignment_terminal_state");
        EXPECT_EQ(str(parse(app.checkAuthorization("M4", "A7", "review", base + 230), "check"), "reason"),
                  "assignment_revoked");
        auto extend = parse(app.setAssignmentEnd("A7", base + 999999), "extend");
        EXPECT_FALSE(boolean(extend, "ok"));
        EXPECT_EQ(str(extend, "reason"), "assignment_terminal_state");
        EXPECT_EQ(str(parse(app.checkAuthorization("M4", "A7", "review", base + 231), "check2"), "reason"),
                  "assignment_revoked");
        // Pause can resume only forward in time; stale active replay is rejected.
        ASSERT_TRUE(boolean(parse(app.setAssignmentState("A10", "paused", base + 210, "pause"), "pause"), "ok"));
        auto staleResume = parse(app.setAssignmentState("A10", "active", base + 200, "old"), "stale");
        EXPECT_FALSE(boolean(staleResume, "ok"));
        EXPECT_EQ(str(staleResume, "reason"), "stale_assignment_update");
        EXPECT_EQ(str(parse(app.checkAuthorization("M10", "A10", "review", base + 220), "paused_check"), "reason"),
                  "assignment_paused");
        ASSERT_TRUE(boolean(parse(app.setAssignmentState("A10", "active", base + 300, "resume"), "resume"), "ok"));
        EXPECT_TRUE(boolean(parse(app.checkAuthorization("M10", "A10", "review", base + 310), "resumed"), "ok"));
        // Departed assignments are terminal too.
        ASSERT_TRUE(boolean(parse(app.departMember("M12", base + 400), "depart"), "ok"));
        auto reviveDeparted = parse(app.setAssignmentState("A12", "active", base + 500, "old"), "revive_departed");
        EXPECT_FALSE(boolean(reviveDeparted, "ok"));
        EXPECT_EQ(str(reviveDeparted, "reason"), "assignment_terminal_state");
    }
}
