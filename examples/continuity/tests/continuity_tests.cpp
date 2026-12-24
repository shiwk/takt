#include <gtest/gtest.h>

#include <filesystem>
#include <string>
#include <vector>

#include <cstdlib>
#include <unistd.h>

#include "app_store.hpp"
#include "continuity_harness.hpp"
#include "scenario_support.hpp"

using namespace continuity;
using namespace continuity::detail;

namespace {

struct TempRoot {
    std::string parent;
    std::string root;
    TempRoot()
    {
        char pattern[] = "/tmp/takt-continuity-test-XXXXXX";
        char* made = ::mkdtemp(pattern);
        if (!made)
            throw std::runtime_error("mkdtemp failed");
        parent = made;
        root = parent + "/run";
        std::filesystem::create_directory(root);
    }
    ~TempRoot()
    {
        std::error_code error;
        std::filesystem::remove_all(parent, error);
    }
};

std::string runScenarioForTest(const std::string& name,
                               const std::string& selfPath)
{
    TempRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    if (!app.ok())
        throw std::runtime_error("app database open failed");
    seedBase(app, 1'700'000'000'000LL);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-w17");
    return runScenario(name, env, app, selfPath);
}

} // namespace

TEST(ContinuityStore, IdentityAssignmentAndConfigCopy)
{
    TempRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, 1'700'000'000'000LL);

    const std::string fixture =
        "{\"work\":\"T1\",\"base\":100,\"current\":125,\"correction\":108,"
        "\"threshold\":20}";
    const int64_t base = 1'700'000'000'000LL;
    ASSERT_TRUE(boolean(parse(app.createWork("T1", "test", "T1", "M1", "A1",
                                             fixture, base + 100), "create"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T1", "node", "executor", "M4",
                                               "A7", "S4", true}), "node"), "ok"));

    // Same config/model does not let M9/M9's assignment act as M4/A7.
    auto denied = parse(app.prepareIntent("T1", 1, "S4", {"node"}, "T1-M9",
                                          base + 200, nullptr, "M9", "A9C"),
                        "deny");
    EXPECT_FALSE(boolean(denied, "ok"));
    EXPECT_EQ(str(denied, "reason"), "identity_or_assignment_mismatch");

    auto copy = parse(app.copyConfig("S4", "S4-copy", base + 300), "copy");
    ASSERT_TRUE(boolean(copy, "ok"));
    ASSERT_TRUE(boolean(parse(app.createWork("T2", "test", "T2", "M1", "A1",
                                             fixture, base + 400), "create2"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T2", "copy_node", "executor",
                                               "M4", "A7", "S4-copy", true}),
                              "node2"), "ok"));
    auto deniedCopy = parse(app.prepareIntent("T2", 1, "S4-copy", {"copy_node"},
                                              "T2-M9-copy", base + 500, nullptr,
                                              "M9", "A9C"), "deny_copy");
    EXPECT_FALSE(boolean(deniedCopy, "ok"));
    EXPECT_EQ(str(deniedCopy, "reason"), "identity_or_assignment_mismatch");

    // M4/A7 can prepare and identical replay returns the original intent.
    auto allowed = parse(app.prepareIntent("T1", 1, "S4", {"node"}, "T1-M4",
                                           base + 600, nullptr, "M4", "A7"),
                         "allow");
    ASSERT_TRUE(boolean(allowed, "ok"));
    const std::string intentId = str(allowed, "intent_id");
    auto replay = parse(app.prepareIntent("T1", 1, "S4", {"node"}, "T1-M4",
                                          base + 700, nullptr, "M4", "A7"),
                        "replay");
    ASSERT_TRUE(boolean(replay, "ok"));
    EXPECT_TRUE(boolean(replay, "duplicate"));
    EXPECT_EQ(str(replay, "intent_id"), intentId);

    auto auth = parse(app.checkAuthorization("M4", "A7", "execute", base + 800), "auth");
    EXPECT_TRUE(boolean(auth, "ok"));
    auto paused = parse(app.setAssignmentState("A10", "paused", base + 900), "pause");
    ASSERT_TRUE(boolean(paused, "ok"));
    EXPECT_EQ(str(parse(app.checkAuthorization("M10", "A10", "review", base + 1000), "check_pause"), "reason"),
              "assignment_paused");
    ASSERT_TRUE(boolean(parse(app.setAssignmentEnd("A11", base + 1200), "end"), "ok"));
    EXPECT_EQ(str(parse(app.checkAuthorization("M11", "A11", "review", base + 1300), "check_expire"), "reason"),
              "assignment_expired");
    ASSERT_TRUE(boolean(parse(app.departMember("M12", base + 1400), "depart"), "ok"));
    EXPECT_EQ(str(parse(app.checkAuthorization("M12", "A12", "review", base + 1500), "check_depart"), "reason"),
              "member_departed");
}

TEST(ContinuityScenarios, W17Reconciliation)
{
    const std::string output = runScenarioForTest("w17", TAKT_CONTINUITY_BIN);
    auto doc = parse(output, "w17");
    ASSERT_TRUE(boolean(doc, "ok"));
    EXPECT_EQ(i64(doc["ledger_after_late"], "known_total"), 2000);
    EXPECT_EQ(i64(doc["ledger_after_late"], "missing_attempts"), 0);
    EXPECT_EQ(i64(doc["ledger_after_replay"], "known_total"), 2000);
    EXPECT_EQ(i64(doc["ledger_after_replay"], "attempt_count"), 3);
    EXPECT_EQ(i64(doc["ledger_after_replay"], "flow_count"), 1);
}

TEST(ContinuityScenarios, ResumeNewProcessAndConfigCopyDenial)
{
    const std::string output = runScenarioForTest("resume", TAKT_CONTINUITY_BIN);
    auto doc = parse(output, "resume");
    ASSERT_TRUE(boolean(doc, "ok"));
    EXPECT_EQ(str(doc["attempt"], "runner_id"), "runner-s4");
    EXPECT_EQ(str(doc["attempt"], "config_id"), "S4");
    EXPECT_EQ(str(doc["attempt"], "member_id"), "M4");
    EXPECT_EQ(str(doc["attempt"], "assignment_id"), "A7");
    EXPECT_EQ(i64(doc["attempt"], "usage_total"), 300);
    EXPECT_TRUE(boolean(doc["child_process"]["recover"], "recovered_by_lookup"));
    EXPECT_FALSE(boolean(doc["denied_impersonation"], "ok"));
    EXPECT_EQ(str(doc["denied_config_copy"], "reason"), "identity_or_assignment_mismatch");
}

TEST(ContinuityScenarios, DependencyCorrection)
{
    const std::string output = runScenarioForTest("dependency", TAKT_CONTINUITY_BIN);
    auto doc = parse(output, "dependency");
    ASSERT_TRUE(boolean(doc, "ok"));
    EXPECT_EQ(i64(doc, "versions"), 2);
    EXPECT_EQ(i64(doc, "flow_count"), 2);
    EXPECT_EQ(i64(doc, "attempt_count"), 2);
    EXPECT_TRUE(boolean(doc["duplicate_event_n2"], "duplicate"));
    std::string current = stringify(doc["v2_judgment"]["current"]);
    EXPECT_NE(current.find("A"), std::string::npos);
    EXPECT_EQ(current.find("B"), std::string::npos);
    EXPECT_EQ(current.find("C"), std::string::npos);
}

TEST(ContinuityScenarios, RevocationRejectsAdoptionAndRetainsEvidence)
{
    const std::string output = runScenarioForTest("revocation", TAKT_CONTINUITY_BIN);
    auto doc = parse(output, "revocation");
    ASSERT_TRUE(boolean(doc, "ok"));
    EXPECT_EQ(str(doc["adoption"], "contributor_status"), "assignment_revoked");
    EXPECT_FALSE(boolean(doc["adoption"], "effective"));
    EXPECT_EQ(i64(doc, "effective_adoptions"), 0);
    EXPECT_EQ(i64(doc, "contributions_retained"), 2);
    EXPECT_EQ(i64(doc, "usage_retained"), 1200);
    EXPECT_FALSE(str(doc["blocker"], "next_action").empty());
}

TEST(ContinuityScenarios, MatrixRejectionsAndContention)
{
    const std::string output = runScenarioForTest("matrix", TAKT_CONTINUITY_BIN);
    auto doc = parse(output, "matrix");
    ASSERT_TRUE(boolean(doc, "ok"));
    EXPECT_EQ(str(doc["pause"], "contributor_status"), "assignment_paused");
    EXPECT_EQ(str(doc["expiry"], "contributor_status"), "assignment_expired");
    EXPECT_EQ(str(doc["departure"], "contributor_status"), "member_departed");
    EXPECT_EQ(str(doc["conflict_prepare"], "reason"), "conflict_of_interest");
    EXPECT_EQ(str(doc["stale"], "reason"), "stale_work_version");
    ASSERT_TRUE(doc["contention_replay_same"].IsBool());
    EXPECT_TRUE(doc["contention_replay_same"].GetBool());
    EXPECT_EQ(str(doc["contention_request_conflict"], "reason"), "request_id_conflict");
    EXPECT_EQ(i64(doc["contention"], "adoptions"), 1);
    EXPECT_EQ(i64(doc["artifact_not_adopted"], "contributions"), 1);
    EXPECT_EQ(i64(doc["artifact_not_adopted"], "adopted_version"), 0);
    EXPECT_EQ(i64(doc["unrelated_ledger"], "known_total"), 100);
    EXPECT_EQ(i64(doc["adopted_usage_missing"]["after"], "known_total"), 400);
}
