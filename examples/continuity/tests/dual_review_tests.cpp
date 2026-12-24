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

struct DualRoot {
    std::string parent;
    std::string root;
    DualRoot()
    {
        char pattern[] = "/tmp/takt-continuity-dual-XXXXXX";
        char* made = ::mkdtemp(pattern);
        if (!made)
            throw std::runtime_error("mkdtemp failed");
        parent = made;
        root = parent + "/run";
        std::filesystem::create_directory(root);
    }
    ~DualRoot()
    {
        std::error_code error;
        std::filesystem::remove_all(parent, error);
    }
};

const int64_t kBase = 1'700'000'000'000LL;

std::string fixture(const std::string& work, int correction = 108)
{
    return "{\"work\":" + q(work)
        + ",\"base\":100,\"current\":125,\"correction\":" + std::to_string(correction)
        + ",\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";
}

void seedDual(AppStore& app)
{
    seedBase(app, kBase);
    AssignmentInput a100;
    a100.id = "A100";
    a100.memberId = "M4";
    a100.positionId = "POS-REVIEWER";
    a100.orgUnit = "review";
    a100.startMs = kBase - 1000;
    a100.permissions = "execute,review,propose";
    std::string error;
    require(app.addAssignment(a100, &error), "dual.a100", error);
}

struct ContributionRef {
    std::string id, nodeId, memberId, assignmentId, judgment;
};

ContributionRef contribution(const rapidjson::Value& work,
                             const std::string& nodeId)
{
    for (const auto& c : work["contributions"].GetArray()) {
        if (str(c, "node_id") == nodeId) {
            ContributionRef ref;
            ref.id = str(c, "contribution_id");
            ref.nodeId = nodeId;
            ref.memberId = str(c, "member_id");
            ref.assignmentId = str(c, "assignment_id");
            ref.judgment = rawField(c, "judgment");
            return ref;
        }
    }
    throw std::runtime_error("missing contribution " + nodeId);
}

struct DualFixture {
    std::string firstMember = "M4", firstAssignment = "A7";
    std::string secondMember = "M8", secondAssignment = "A9";
    int correction = 108;
};

std::string runDualFlow(AppStore& app, ContinuityEnv& env,
                        const std::string& workId, const DualFixture& spec,
                        int64_t now, ContributionRef& first,
                        ContributionRef& second)
{
    require(boolean(parse(app.createWork(workId, "review", "Dual " + workId,
                                         "M1", "A1", fixture(workId, spec.correction),
                                         now), "create"), "ok"), "dual.create");
    require(boolean(parse(app.addWorkNode({workId, "rev_m4", "reviewer",
                                           spec.firstMember, spec.firstAssignment,
                                           "S3", true}), "node1"), "ok"), "dual.node1");
    require(boolean(parse(app.addWorkNode({workId, "rev_m8", "reviewer",
                                           spec.secondMember, spec.secondAssignment,
                                           "S3", true}), "node2"), "ok"), "dual.node2");
    runFreshIntent(app, env, workId, 1, {"rev_m4", "rev_m8"}, "S3",
                   workId + "-flow", now + 1, {}, {}, "dual.flow");
    auto work = workJson(app, workId, "dual.work");
    first = contribution(work["work"], "rev_m4");
    second = contribution(work["work"], "rev_m8");
    return stringify(work["work"]);
}

} // namespace

TEST(DualReviewR6, NormalConsistentPairStillAdopts)
{
    DualRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedDual(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-dual");
    ContributionRef a, b;
    runDualFlow(app, env, "P-NORMAL", DualFixture{}, kBase + 1000, a, b);
    const auto sealed = parse(app.sealDecision(
        "P-NORMAL", 1, "D-P-NORMAL", "M1", "A1", a.judgment,
        {a.id, b.id}, kBase + 1010), "seal");
    ASSERT_TRUE(boolean(sealed, "ok"));
    const auto adopted = parse(adoptWork(
        app, "REQ-P-NORMAL", "M1", "A1", "P-NORMAL", 1, "D-P-NORMAL",
        kBase + 1020, "adopt"), "adopt");
    ASSERT_TRUE(boolean(adopted, "effective"));
    const auto verdict = parse(rawField(adopted, "verdict"), "verdict");
    EXPECT_EQ(i64(verdict, "ratio"), 8);
    EXPECT_EQ(str(verdict, "action"), "remove_tag");
}

TEST(DualReviewR6, P1SameMemberWithAnotherAssignmentCannotAdopt)
{
    DualRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedDual(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-dual-p1");
    ContributionRef a, b;
    DualFixture spec;
    spec.firstMember = "M4";
    spec.firstAssignment = "A7";
    spec.secondMember = "M4";
    spec.secondAssignment = "A100";
    runDualFlow(app, env, "P1", spec, kBase + 2000, a, b);
    EXPECT_EQ(a.memberId, "M4");
    EXPECT_EQ(b.memberId, "M4");
    EXPECT_NE(a.assignmentId, b.assignmentId);
    const auto sealed = parse(app.sealDecision(
        "P1", 1, "D-P1", "M1", "A1", a.judgment, {a.id, b.id},
        kBase + 2010), "seal");
    EXPECT_FALSE(boolean(sealed, "ok"));
    EXPECT_EQ(str(sealed, "reason"), "dual_review_same_member");
    auto work = workJson(app, "P1", "work");
    EXPECT_EQ(i64(work["work"], "adopted_version"), 0);
    EXPECT_TRUE(work["work"]["adoptions"].Empty());
    const std::string rejectedAdopt = adoptWork(
        app, "REQ-P1-OLD", "M1", "A1", "P1", 1, "D-P1",
        kBase + 2020, "adopt");
    EXPECT_FALSE(boolean(parse(rejectedAdopt, "adopt_doc"), "effective"));
}

TEST(DualReviewR6, P2ForgedVerdictsRejectedSemantically)
{
    DualRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedDual(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-dual-p2");

    ContributionRef a, b;
    runDualFlow(app, env, "P2SHORT", DualFixture{}, kBase + 3000, a, b);
    const std::string shortForged =
        "{\"work\":\"P2SHORT\",\"decision\":\"C2\",\"ratio\":91,\"action\":\"keep_tag\"}";
    auto sealedShort = parse(app.sealDecision(
        "P2SHORT", 1, "D-P2SHORT", "M1", "A1", shortForged,
        {a.id, b.id}, kBase + 3010), "seal_short");
    EXPECT_FALSE(boolean(sealedShort, "ok"));
    EXPECT_EQ(str(sealedShort, "reason"), "verdict_evidence_mismatch");

    runDualFlow(app, env, "P2FULL", DualFixture{}, kBase + 3100, a, b);
    const std::string fullForged =
        "{\"work\":\"P2FULL\","
        "\"initial\":{\"decision\":\"C1\",\"ratio\":25,\"sources\":[\"E1\",\"E2\"],\"meets_threshold\":true},"
        "\"current\":{\"decision\":\"C2\",\"ratio\":91,\"sources\":[\"E1\",\"E3\"],\"meets_threshold\":true,\"action\":\"keep_tag\"},"
        "\"decision\":\"C2\",\"ratio\":91,\"sources\":[\"E1\",\"E3\"],"
        "\"meets_threshold\":true,\"action\":\"keep_tag\"}";
    auto sealedFull = parse(app.sealDecision(
        "P2FULL", 1, "D-P2FULL", "M1", "A1", fullForged,
        {a.id, b.id}, kBase + 3110), "seal_full");
    EXPECT_FALSE(boolean(sealedFull, "ok"));
    EXPECT_EQ(str(sealedFull, "reason"), "verdict_evidence_mismatch");

    runDualFlow(app, env, "P2PART", DualFixture{}, kBase + 3200, a, b);
    const std::string partialForged =
        "{\"work\":\"P2PART\","
        "\"initial\":{\"decision\":\"C1\",\"ratio\":25,\"sources\":[\"E1\",\"E2\"],\"meets_threshold\":true},"
        "\"current\":{\"decision\":\"C2\",\"ratio\":91,\"sources\":[\"E1\",\"E3\"],\"meets_threshold\":true,\"action\":\"keep_tag\"},"
        "\"decision\":\"C2\",\"ratio\":8,\"sources\":[\"E1\",\"E3\"],"
        "\"meets_threshold\":false,\"action\":\"remove_tag\"}";
    auto sealedPartial = parse(app.sealDecision(
        "P2PART", 1, "D-P2PART", "M1", "A1", partialForged,
        {a.id, b.id}, kBase + 3210), "seal_partial");
    EXPECT_FALSE(boolean(sealedPartial, "ok"));
    EXPECT_EQ(str(sealedPartial, "reason"), "verdict_evidence_mismatch");
    for (const char* id : {"P2SHORT", "P2FULL", "P2PART"}) {
        auto work = workJson(app, id, "work");
        EXPECT_EQ(i64(work["work"], "adopted_version"), 0);
        EXPECT_TRUE(work["work"]["adoptions"].Empty());
    }
}

TEST(DualReviewR6, LegalFieldOrderAndChangedCorrectionStillAdopt)
{
    DualRoot temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedDual(app);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-dual-legal");

    ContributionRef a, b;
    runDualFlow(app, env, "ORDER", DualFixture{}, kBase + 4000, a, b);
    const std::string reordered =
        "{\"decision\":\"C2\",\"work\":\"ORDER\",\"ratio\":8,\"action\":\"remove_tag\","
        "\"meets_threshold\":false,\"sources\":[\"E1\",\"E3\"],"
        "\"current\":{\"action\":\"remove_tag\",\"meets_threshold\":false,"
        "\"sources\":[\"E1\",\"E3\"],\"ratio\":8,\"decision\":\"C2\"},"
        "\"initial\":{\"meets_threshold\":true,\"sources\":[\"E1\",\"E2\"],"
        "\"ratio\":25,\"decision\":\"C1\"}}";
    const auto sealOrder = parse(app.sealDecision(
        "ORDER", 1, "D-ORDER", "M1", "A1", reordered,
        {a.id, b.id}, kBase + 4010), "seal_order");
    ASSERT_TRUE(boolean(sealOrder, "ok"));
    const auto adoptOrder = parse(adoptWork(
        app, "REQ-ORDER", "M1", "A1", "ORDER", 1, "D-ORDER",
        kBase + 4020, "adopt_order"), "adopt_order");
    ASSERT_TRUE(boolean(adoptOrder, "effective"));
    const auto orderVerdict = parse(rawField(adoptOrder, "verdict"), "order_verdict");
    EXPECT_EQ(i64(orderVerdict, "ratio"), 8);
    EXPECT_EQ(str(orderVerdict, "action"), "remove_tag");

    DualFixture correction;
    correction.correction = 135;
    runDualFlow(app, env, "CORR135", correction, kBase + 4100, a, b);
    const auto j1 = parse(a.judgment, "corr_j1");
    const auto j2 = parse(b.judgment, "corr_j2");
    ASSERT_EQ(i64(j1, "ratio"), 35);
    ASSERT_EQ(i64(j2, "ratio"), 35);
    ASSERT_EQ(str(j1, "action"), "keep_tag");
    ASSERT_EQ(str(j2, "action"), "keep_tag");
    const auto sealCorr = parse(app.sealDecision(
        "CORR135", 1, "D-CORR135", "M1", "A1", a.judgment,
        {a.id, b.id}, kBase + 4110), "seal_corr");
    ASSERT_TRUE(boolean(sealCorr, "ok"));
    const auto adoptCorr = parse(adoptWork(
        app, "REQ-CORR135", "M1", "A1", "CORR135", 1, "D-CORR135",
        kBase + 4120, "adopt_corr"), "adopt_corr");
    ASSERT_TRUE(boolean(adoptCorr, "effective"));
    const auto corrVerdict = parse(rawField(adoptCorr, "verdict"), "corr_verdict");
    EXPECT_EQ(i64(corrVerdict, "ratio"), 35);
    EXPECT_EQ(str(corrVerdict, "action"), "keep_tag");
}
