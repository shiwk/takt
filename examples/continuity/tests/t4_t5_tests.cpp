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

struct T45Root {
    std::string parent;
    std::string root;
    T45Root()
    {
        char pattern[] = "/tmp/takt-continuity-t45-XXXXXX";
        char* made = ::mkdtemp(pattern);
        if (!made)
            throw std::runtime_error("mkdtemp failed");
        parent = made;
        root = parent + "/run";
        std::filesystem::create_directory(root);
    }
    ~T45Root()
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

const int64_t kBase = 1'700'000'000'000LL;
const std::string kFixture =
    "{\"work\":\"T\",\"base\":100,\"current\":125,\"correction\":108,"
    "\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";

std::string prepareAndSubmit(AppStore& app, ContinuityEnv& env,
                             const std::string& workId,
                             const std::string& nodeId, const std::string& key,
                             int64_t now, std::string* intentOut = nullptr)
{
    auto prepared = parse(app.prepareIntent(workId, 1, "S3", {nodeId}, key, now,
                                            nullptr, "M4", "A7"), "prepare");
    require(boolean(prepared, "ok"), "prepare", stringify(prepared));
    const std::string intentId = str(prepared, "intent_id");
    const auto submitted = parse(app.submitIntent(intentId, env.host(), env.port(),
                                                  now, true), "submit");
    require(boolean(submitted, "ok"), "submit", stringify(submitted));
    if (intentOut)
        *intentOut = intentId;
    return intentId;
}

void waitAndSync(AppStore& app, ContinuityEnv& env, const std::string& intentId,
                 int64_t now, const char* step)
{
    const auto waited = parse(app.waitFlow(intentId, env.host(), env.port(), 30), step);
    require(boolean(waited, "ok"), step, stringify(waited));
    const auto synced = parse(app.syncIntent(intentId, env.host(), env.port(), now), step);
    require(boolean(synced, "ok"), step, stringify(synced));
}

struct AttemptRef {
    std::string jobId, leaseId, runnerId, model;
};

AttemptRef findAttempt(const rapidjson::Value& work, const std::string& nodeId)
{
    AttemptRef ref;
    for (const auto& attempt : work["ledger"]["attempts"].GetArray()) {
        if (str(attempt, "node_id") == nodeId) {
            ref.jobId = str(attempt, "job_id");
            ref.leaseId = str(attempt, "lease_id");
            ref.runnerId = str(attempt, "runner_id");
            ref.model = str(attempt, "model");
            return ref;
        }
    }
    throw std::runtime_error("attempt not found for " + nodeId);
}

takt::sdk::UsageInput usageInput(const std::string& eventId,
                                 const std::string& model, int64_t total,
                                 const std::string& currency)
{
    takt::sdk::UsageInput usage;
    usage.source = "round-mid-test";
    usage.eventId = eventId;
    usage.model = model;
    usage.unit = "cents";
    usage.measure = "measured";
    usage.hasTotal = true;
    usage.total = total;
    usage.currency = currency;
    usage.occurredAtMs = kBase;
    return usage;
}

} // namespace

TEST(ContinuityRoundMid, T4_SealedContributionSurvivesAdoptionNewKeyAndLateInFlight)
{
    T45Root temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-t45");
    const std::string fixture =
        "{\"work\":\"T4\",\"base\":100,\"current\":125,\"correction\":108,"
        "\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";
    ASSERT_TRUE(boolean(parse(app.createWork("T4", "test", "T4 sealed", "M1", "A1",
                                             fixture, kBase + 100), "create"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T4", "J1", "executor", "M4", "A7", "S3", true}),
                              "node"), "ok"));
    std::string intent1, intent2;
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T4", "J1", "T4-k1", kBase + 200, &intent1));
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T4", "J1", "T4-k2", kBase + 210, &intent2));
    {
        // Both flows exist before sealing; the second is an in-flight execution.
        auto waited = parse(app.waitFlow(intent1, env.host(), env.port(), 30), "wait1");
        ASSERT_TRUE(boolean(waited, "ok"));
        auto synced = parse(app.syncIntent(intent1, env.host(), env.port(), kBase + 300), "sync1");
        ASSERT_TRUE(boolean(synced, "ok"));
    }
    auto before = workJson(app, "T4", "before");
    ASSERT_EQ(before["work"]["contributions"].Size(), 1);
    const std::string originalUri = str(before["work"]["contributions"][0], "artifact_uri");
    const std::string originalSha = str(before["work"]["contributions"][0], "artifact_sha256");
    const std::string originalJudgment = rawField(before["work"]["contributions"][0], "judgment");
    std::string contributionId = str(before["work"]["contributions"][0], "contribution_id");
    ASSERT_TRUE(boolean(parse(app.sealDecision("T4", 1, "D-T4", "M1", "A1",
                                               originalJudgment, {contributionId},
                                               kBase + 400), "seal"), "ok"));
    const std::string adopted = adoptWork(app, "REQ-T4", "M1", "A1", "T4", 1,
                                          "D-T4", kBase + 410, "adopt");
    ASSERT_TRUE(boolean(parse(adopted, "adopt"), "effective"));

    // After adoption, a new key for the same work version cannot create work.
    auto denied = parse(app.prepareIntent("T4", 1, "S3", {"J1"}, "T4-k3",
                                          kBase + 420, nullptr, "M4", "A7"), "new_key");
    EXPECT_FALSE(boolean(denied, "ok"));
    EXPECT_EQ(str(denied, "reason"), "work_already_adopted");

    // The in-flight second execution completes and syncs after adoption.
    {
        auto waited2 = parse(app.waitFlow(intent2, env.host(), env.port(), 30), "wait2");
        ASSERT_TRUE(boolean(waited2, "ok"));
        auto synced2 = parse(app.syncIntent(intent2, env.host(), env.port(), kBase + 500), "sync2");
        ASSERT_TRUE(boolean(synced2, "ok"));
        EXPECT_GE(i64(synced2, "contributions_preserved"), 1);
        EXPECT_GE(i64(synced2, "attempts"), 1);
    }
    auto after = workJson(app, "T4", "after_late");
    ASSERT_EQ(after["work"]["contributions"].Size(), 1);
    const auto& kept = after["work"]["contributions"][0];
    EXPECT_EQ(str(kept, "artifact_uri"), originalUri);
    EXPECT_EQ(str(kept, "artifact_sha256"), originalSha);
    EXPECT_EQ(rawField(kept, "judgment"), originalJudgment);
    EXPECT_TRUE(boolean(kept, "sealed"));
    ASSERT_EQ(after["work"]["adoptions"].Size(), 1);
    EXPECT_EQ(rawField(after["work"]["adoptions"][0], "verdict"), originalJudgment);
    EXPECT_EQ(i64(after["work"]["ledger"], "attempt_count"), 2);
    EXPECT_EQ(i64(after["work"]["ledger"], "flow_count"), 2);
    EXPECT_EQ(i64(after["work"]["ledger"], "duplicate_executions"), 1);

    // Re-syncing the original flow after sealing changes nothing.
    auto replay = parse(app.syncIntent(intent1, env.host(), env.port(), kBase + 600), "replay_sync");
    ASSERT_TRUE(boolean(replay, "ok"));
    EXPECT_GE(i64(replay, "contributions_preserved"), 1);
    auto replayWork = workJson(app, "T4", "after_replay");
    EXPECT_EQ(str(replayWork["work"]["contributions"][0], "artifact_uri"), originalUri);
    EXPECT_EQ(rawField(replayWork["work"]["contributions"][0], "judgment"), originalJudgment);
    ASSERT_EQ(replayWork["work"]["adoptions"].Size(), 1);
    EXPECT_EQ(rawField(replayWork["work"]["adoptions"][0], "verdict"), originalJudgment);
    EXPECT_EQ(i64(replayWork["work"]["ledger"], "attempt_count"), 2);
}

TEST(ContinuityRoundMid, T4_SealedNodeRejectsNewPreparationBeforeAdoption)
{
    T45Root temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-t45s");
    ASSERT_TRUE(boolean(parse(app.createWork("T4S", "test", "T4S", "M1", "A1",
                                             kFixture, kBase + 100), "create"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T4S", "J1", "executor", "M4", "A7", "S3", true}),
                              "node"), "ok"));
    std::string intent;
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T4S", "J1", "T4S-k1", kBase + 200, &intent));
    ASSERT_NO_THROW(waitAndSync(app, env, intent, kBase + 300, "t4s.sync"));
    auto work = workJson(app, "T4S", "before_seal");
    const std::string verdict = rawField(work["work"]["contributions"][0], "judgment");
    std::string contrib = str(work["work"]["contributions"][0], "contribution_id");
    ASSERT_TRUE(boolean(parse(app.sealDecision("T4S", 1, "D-T4S", "M1", "A1",
                                               verdict, {contrib}, kBase + 400), "seal"), "ok"));
    auto denied = parse(app.prepareIntent("T4S", 1, "S3", {"J1"}, "T4S-k2",
                                          kBase + 410, nullptr, "M4", "A7"), "sealed");
    EXPECT_FALSE(boolean(denied, "ok"));
    EXPECT_EQ(str(denied, "reason"), "node_already_sealed");
}

namespace {

struct TotalView {
    std::string model, unit, measure, currency;
    int64_t total = 0;
    int attempts = 0;
};

TotalView findTotal(const rapidjson::Value& totals, const std::string& currency)
{
    for (const auto& entry : totals.GetArray()) {
        if (str(entry, "currency") == currency) {
            TotalView view;
            view.model = str(entry, "model");
            view.unit = str(entry, "unit");
            view.measure = str(entry, "measure");
            view.currency = currency;
            view.total = i64(entry, "total");
            view.attempts = static_cast<int>(i64(entry, "attempts"));
            return view;
        }
    }
    throw std::runtime_error("currency total not found: " + currency);
}

} // namespace

TEST(ContinuityRoundMid, T5_MemberAndWorkLedgersPreserveComparabilityAndObservedModel)
{
    T45Root temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-t5");
    ASSERT_TRUE(boolean(parse(app.createWork("T5", "test", "T5 currencies", "M1", "A1",
                                             kFixture, kBase + 100), "create"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T5", "J1", "executor", "M4", "A7", "S3", true}),
                              "node1"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T5", "J2", "executor", "M4", "A7", "S3", true}),
                              "node2"), "ok"));
    std::string intent1, intent2;
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T5", "J1", "T5-J1", kBase + 200, &intent1));
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T5", "J2", "T5-J2", kBase + 210, &intent2));
    ASSERT_NO_THROW(waitAndSync(app, env, intent1, kBase + 300, "t5.sync1"));
    ASSERT_NO_THROW(waitAndSync(app, env, intent2, kBase + 310, "t5.sync2"));

    auto missing = workJson(app, "T5", "missing");
    EXPECT_EQ(i64(missing["work"]["ledger"], "known_attempts"), 0);
    EXPECT_FALSE(boolean(missing["work"]["ledger"], "has_known_total"));
    EXPECT_TRUE(missing["work"]["ledger"]["known_total"].IsNull());
    const AttemptRef ref1 = findAttempt(missing["work"], "J1");
    const AttemptRef ref2 = findAttempt(missing["work"], "J2");

    takt::sdk::Client client(testClientConfig(env));
    const auto r1 = client.reportUsage(ref1.jobId, ref1.leaseId, ref1.runnerId,
                                       usageInput("T5-J1-u", "obs-model", 100, "USD"));
    ASSERT_TRUE(r1.ok) << r1.status << " " << r1.body << " " << r1.error;
    const auto r2 = client.reportUsage(ref2.jobId, ref2.leaseId, ref2.runnerId,
                                       usageInput("T5-J2-u", "obs-model", 999, "CNY"));
    ASSERT_TRUE(r2.ok) << r2.status << " " << r2.body << " " << r2.error;
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent1, env.host(), env.port(), kBase + 400), "sync1"), "ok"));
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent2, env.host(), env.port(), kBase + 410), "sync2"), "ok"));

    auto work = workJson(app, "T5", "after_usage");
    const auto& ledger = work["work"]["ledger"];
    EXPECT_FALSE(boolean(ledger, "comparable"));
    EXPECT_FALSE(boolean(ledger, "has_known_total"));
    EXPECT_TRUE(ledger["known_total"].IsNull());
    ASSERT_EQ(ledger["totals"].Size(), 2);
    const TotalView usd = findTotal(ledger["totals"], "USD");
    const TotalView cny = findTotal(ledger["totals"], "CNY");
    EXPECT_EQ(usd.total, 100);
    EXPECT_EQ(cny.total, 999);
    EXPECT_EQ(usd.unit, "cents");
    EXPECT_EQ(usd.model, "obs-model");
    EXPECT_EQ(usd.measure, "measured");
    EXPECT_EQ(i64(ledger, "known_total"), 0); // null fallback is 0, never 1099

    const auto& members = ledger["members"];
    ASSERT_EQ(members.Size(), 1);
    const auto& member = members[0];
    EXPECT_EQ(str(member, "member_id"), "M4");
    EXPECT_EQ(str(member, "assignment_id"), "A7");
    EXPECT_EQ(str(member, "config_id"), "S3");
    EXPECT_FALSE(boolean(member, "comparable"));
    EXPECT_FALSE(boolean(member, "has_known_total"));
    EXPECT_TRUE(member["known_total"].IsNull());
    ASSERT_EQ(member["totals"].Size(), 2);
    EXPECT_EQ(findTotal(member["totals"], "USD").total, 100);
    EXPECT_EQ(findTotal(member["totals"], "CNY").total, 999);
    ASSERT_EQ(member["attempt_details"].Size(), 2);
    for (const auto& detail : member["attempt_details"].GetArray()) {
        EXPECT_EQ(str(detail, "model"), "obs-model");
        EXPECT_EQ(str(detail, "config_id"), "S3");
    }

    // Replaying sync does not duplicate attempts or totals.
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent1, env.host(), env.port(), kBase + 420), "replay1"), "ok"));
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent2, env.host(), env.port(), kBase + 430), "replay2"), "ok"));
    auto replay = workJson(app, "T5", "replay");
    EXPECT_EQ(i64(replay["work"]["ledger"], "attempt_count"), 2);
    EXPECT_EQ(replay["work"]["ledger"]["totals"].Size(), 2);
    EXPECT_EQ(findTotal(replay["work"]["ledger"]["totals"], "USD").total, 100);
    EXPECT_EQ(findTotal(replay["work"]["ledger"]["totals"], "CNY").total, 999);
}

TEST(ContinuityRoundMid, T5_ConflictKeepsOriginalValueAndMarksReview)
{
    T45Root temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-t5x");
    ASSERT_TRUE(boolean(parse(app.createWork("T5X", "test", "T5 conflict", "M1", "A1",
                                             kFixture, kBase + 100), "create"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T5X", "J1", "executor", "M4", "A7", "S3", true}),
                              "node"), "ok"));
    std::string intent;
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T5X", "J1", "T5X-k1", kBase + 200, &intent));
    ASSERT_NO_THROW(waitAndSync(app, env, intent, kBase + 300, "t5x.sync"));
    auto before = workJson(app, "T5X", "before");
    EXPECT_FALSE(boolean(before["work"]["ledger"], "has_known_total"));
    EXPECT_TRUE(before["work"]["ledger"]["known_total"].IsNull());
    const AttemptRef ref = findAttempt(before["work"], "J1");

    takt::sdk::Client client(testClientConfig(env));
    const auto first = client.reportUsage(ref.jobId, ref.leaseId, ref.runnerId,
                                          usageInput("T5X-u", "obs-model", 100, "USD"));
    ASSERT_TRUE(first.ok) << first.status << " " << first.body << " " << first.error;
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent, env.host(), env.port(), kBase + 400), "sync1"), "ok"));
    auto clean = workJson(app, "T5X", "clean");
    EXPECT_TRUE(boolean(clean["work"]["ledger"], "complete"));
    EXPECT_EQ(i64(clean["work"]["ledger"], "known_total"), 100);

    const auto conflict = client.reportUsage(ref.jobId, ref.leaseId, ref.runnerId,
                                             usageInput("T5X-u", "obs-model", 101, "USD"));
    EXPECT_FALSE(conflict.ok);
    EXPECT_EQ(conflict.status, 409);
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent, env.host(), env.port(), kBase + 500), "sync2"), "ok"));
    auto conflicted = workJson(app, "T5X", "conflict");
    const auto& ledger = conflicted["work"]["ledger"];
    EXPECT_FALSE(boolean(ledger, "complete"));
    EXPECT_TRUE(boolean(ledger, "needs_review"));
    EXPECT_EQ(str(ledger, "status"), "conflict");
    EXPECT_EQ(i64(ledger, "conflict_count"), 1);
    EXPECT_EQ(i64(ledger, "known_total"), 100);
    ASSERT_EQ(ledger["totals"].Size(), 1);
    EXPECT_EQ(findTotal(ledger["totals"], "USD").total, 100);
    const auto& attempt = ledger["attempts"][0];
    EXPECT_EQ(i64(attempt, "usage_conflict_count"), 1);
    EXPECT_EQ(i64(attempt, "usage_total"), 100);
    EXPECT_TRUE(boolean(attempt, "needs_review"));
    EXPECT_FALSE(boolean(attempt, "usage_complete"));
    ASSERT_EQ(ledger["members"].Size(), 1);
    EXPECT_FALSE(boolean(ledger["members"][0], "complete"));
    EXPECT_TRUE(boolean(ledger["members"][0], "needs_review"));
    EXPECT_EQ(str(ledger["members"][0], "status"), "conflict");
    EXPECT_EQ(i64(ledger["members"][0], "known_total"), 100);
}

TEST(ContinuityRoundMid, T5_MeasuredZeroDiffersFromNoKnownValue)
{
    T45Root temp;
    AppStore app(temp.root + "/app.sqlite");
    ASSERT_TRUE(app.ok());
    seedBase(app, kBase);
    ContinuityEnv env(temp.root);
    env.startController();
    env.startRunner("runner-t5z");
    ASSERT_TRUE(boolean(parse(app.createWork("T5Z", "test", "T5 zero", "M1", "A1",
                                             kFixture, kBase + 100), "create"), "ok"));
    ASSERT_TRUE(boolean(parse(app.addWorkNode({"T5Z", "J1", "executor", "M4", "A7", "S3", true}),
                              "node"), "ok"));
    std::string intent;
    ASSERT_NO_THROW(prepareAndSubmit(app, env, "T5Z", "J1", "T5Z-k1", kBase + 200, &intent));
    ASSERT_NO_THROW(waitAndSync(app, env, intent, kBase + 300, "t5z.sync"));
    auto before = workJson(app, "T5Z", "before");
    EXPECT_FALSE(boolean(before["work"]["ledger"], "has_known_total"));
    EXPECT_TRUE(before["work"]["ledger"]["known_total"].IsNull());
    EXPECT_FALSE(boolean(before["work"]["ledger"], "complete"));
    const AttemptRef ref = findAttempt(before["work"], "J1");
    takt::sdk::Client client(testClientConfig(env));
    const auto zero = client.reportUsage(ref.jobId, ref.leaseId, ref.runnerId,
                                         usageInput("T5Z-u", "obs-model", 0, "USD"));
    ASSERT_TRUE(zero.ok) << zero.status << " " << zero.body << " " << zero.error;
    ASSERT_TRUE(boolean(parse(app.syncIntent(intent, env.host(), env.port(), kBase + 400), "sync_zero"), "ok"));
    auto after = workJson(app, "T5Z", "after");
    const auto& ledger = after["work"]["ledger"];
    EXPECT_TRUE(boolean(ledger, "has_known_total"));
    EXPECT_EQ(i64(ledger, "known_total"), 0);
    EXPECT_TRUE(boolean(ledger, "complete"));
    EXPECT_EQ(i64(ledger, "attempt_count"), 1);
    ASSERT_EQ(ledger["attempts"].Size(), 1);
    EXPECT_EQ(i64(ledger["attempts"][0], "usage_total"), 0);
    EXPECT_TRUE(boolean(ledger["attempts"][0], "usage_known"));
}
