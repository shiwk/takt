#include "scenario_support.hpp"

#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <string>
#include <vector>

namespace continuity {
namespace detail {

std::string runRevocation(ContinuityEnv& env, AppStore& app, int64_t baseNow);

namespace {

const int64_t kHandoffBase = 1'700'000'000'000LL;

std::string reviewFixture(const std::string& work, int correction = 108,
                          int threshold = 20, bool includeSubstitute = false)
{
    return "{\"work\":" + q(work)
        + ",\"base\":100,\"current\":125,\"correction\":" + std::to_string(correction)
        + ",\"threshold\":" + std::to_string(threshold)
        + ",\"evidence\":[\"E1\",\"E2\",\"E3\"]"
        + (includeSubstitute ? ",\"substitute_correction\":121" : "") + "}";
}

void seedR6(AppStore& app, int64_t base)
{
    std::string error;
    const std::vector<std::string> members = {
        "M30", "M31", "M32", "M33", "M34", "M36", "M40", "M41"};
    for (const auto& member : members) {
        require(app.addMember(member, "R6 " + member, &error), "r6.member", error);
    }
    auto addAssignment = [&](const std::string& id, const std::string& member,
                             const std::string& permissions, int64_t end = 0) {
        AssignmentInput input;
        input.id = id;
        input.memberId = member;
        input.positionId = "POS-REVIEWER";
        input.orgUnit = "review";
        input.startMs = base - 1000;
        input.endMs = end;
        input.state = "active";
        input.permissions = permissions;
        require(app.addAssignment(input, &error), "r6.assignment " + id, error);
    };
    addAssignment("A30", "M30", "execute,review,propose");
    addAssignment("A31", "M31", "execute"); // unqualified: no review permission
    addAssignment("A32", "M32", "execute,review,propose", base + 500); // expired
    addAssignment("A33", "M33", "execute,review,propose");
    addAssignment("A34", "M34", "execute,review,propose");
    addAssignment("A36", "M36", "execute"); // qualification changed by A36R later
    addAssignment("A40", "M40", "execute,review,propose");
    addAssignment("A41N", "M41", "execute,review,propose");
    addAssignment("A41R", "M41", "execute,review,propose");
    addAssignment("A41E", "M41", "execute,review,propose");
    addAssignment("A41Q", "M41", "execute,review,propose");
    addAssignment("A41D", "M41", "execute,review,propose");
    addAssignment("A41S", "M41", "execute,review,propose");
    addAssignment("A41W", "M41", "execute,review,propose");
    addAssignment("A41H", "M41", "execute,review,propose");
}

void createReviewWork(AppStore& app, const std::string& workId,
                      const std::string& fixture, int64_t now,
                      const std::string& m41Assignment)
{
    require(boolean(parse(app.createWork(workId, "review", "R6 " + workId,
                                         "M1", "A1", fixture, now), "create"), "ok"),
            "r6.create " + workId);
    require(boolean(parse(app.addWorkNode({workId, "rev_m4", "reviewer", "M40", "A40", "S3", true}),
                          "node_m4"), "ok"), "r6.node_m4 " + workId);
    require(boolean(parse(app.addWorkNode({workId, "rev_m8", "reviewer", "M41", m41Assignment, "S3", true}),
                          "node_m8"), "ok"), "r6.node_m8 " + workId);
}

struct ContributionRef {
    std::string id, nodeId, memberId, assignmentId, uri, sha, judgment;
};

ContributionRef findContribution(const rapidjson::Value& work, const std::string& nodeId,
                                 int version)
{
    for (const auto& c : work["contributions"].GetArray()) {
        if (i64(c, "version") == version && str(c, "node_id") == nodeId) {
            ContributionRef ref;
            ref.id = str(c, "contribution_id");
            ref.nodeId = nodeId;
            ref.memberId = str(c, "member_id");
            ref.assignmentId = str(c, "assignment_id");
            ref.uri = str(c, "artifact_uri");
            ref.sha = str(c, "artifact_sha256");
            ref.judgment = rawField(c, "judgment");
            return ref;
        }
    }
    throw std::runtime_error("contribution not found: " + nodeId);
}

std::string runChildHandoffRecover(const std::string& selfPath,
                                    const std::string& root,
                                    const std::string& host, std::uint16_t port,
                                    const std::string& handoffId, int64_t nowMs)
{
    require(!selfPath.empty(), "handoff.child", "self executable path missing");
    int fds[2];
    require(::pipe(fds) == 0, "handoff.child", std::strerror(errno));
    const pid_t pid = ::fork();
    require(pid >= 0, "handoff.child", std::strerror(errno));
    if (pid == 0) {
        ::close(fds[0]);
        if (::dup2(fds[1], STDOUT_FILENO) < 0)
            ::_exit(127);
        ::close(fds[1]);
        const std::string portArg = std::to_string(port);
        const std::string nowArg = std::to_string(nowMs);
        ::execl(selfPath.c_str(), selfPath.c_str(), "--internal-phase",
                "handoff-recover", "--root", root.c_str(), "--host", host.c_str(),
                "--port", portArg.c_str(), "--handoff", handoffId.c_str(),
                "--now", nowArg.c_str(), "--json", static_cast<char*>(nullptr));
        ::_exit(127);
    }
    ::close(fds[1]);
    std::string output;
    char buffer[4096];
    ssize_t count = 0;
    while ((count = ::read(fds[0], buffer, sizeof(buffer))) > 0)
        output.append(buffer, static_cast<std::size_t>(count));
    ::close(fds[0]);
    int status = 0;
    require(::waitpid(pid, &status, 0) == pid, "handoff.child", "waitpid failed");
    require(WIFEXITED(status) && WEXITSTATUS(status) == 0, "handoff.child",
            "child exited abnormally: " + output);
    return output;
}

} // namespace

namespace {

void setupReviewAndSeal(AppStore& app, ContinuityEnv& env,
                        const std::string& workId, const std::string& fixture,
                        const std::string& m41Assignment, const std::string& decisionId,
                        int64_t now)
{
    createReviewWork(app, workId, fixture, now, m41Assignment);
    runFreshIntent(app, env, workId, 1, {"rev_m4", "rev_m8"}, "S3",
                   workId + "-initial", now + 10, {}, {}, "r6.initial." + workId);
    sealWork(app, workId, 1, decisionId, "M1", "A1", now + 20,
             "r6.seal." + workId);
}

std::string rejectInitialAdoption(AppStore& app, const std::string& workId,
                                  const std::string& decisionId,
                                  const std::string& assignmentToRevoke,
                                  int64_t now)
{
    require(boolean(parse(app.setAssignmentState(assignmentToRevoke, "revoked",
                                                  now + 20, "removed"), "revoke"), "ok"),
            "r6.revoke " + assignmentToRevoke);
    const std::string rejected = adoptWork(app, "REQ-" + workId, "M1", "A1",
                                           workId, 1, decisionId, now + 30,
                                           "r6.adopt_reject." + workId);
    const auto doc = parse(rejected, "adopt_reject");
    require(!boolean(doc, "effective"), "r6.adopt_reject",
            "initial adoption should be rejected: " + rejected);
    require(str(doc, "reason") == "contributor_assignment_invalid",
            "r6.adopt_reject", rejected);
    return rejected;
}

struct InvitationChoice {
    std::string invitationId;
    std::string memberId;
    std::string assignmentId;
    std::string evalJson;
    std::string inviteJson;
};

struct InvitationIdentity {
    std::string invitationId;
    std::string memberId;
    std::string assignmentId;
    std::string status;
};

InvitationIdentity invitationIdentity(AppStore& app, const std::string& handoffId,
                                      const std::string& invitationId)
{
    const auto doc = parse(app.queryHandoff(handoffId), "invitation.identity");
    for (const auto& inv : doc["invitations"].GetArray()) {
        if (str(inv, "invitation_id") == invitationId) {
            return {invitationId, str(inv, "member_id"), str(inv, "assignment_id"),
                    str(inv, "status")};
        }
    }
    throw std::runtime_error("invitation not found: " + invitationId);
}

std::string pendingInvitationForHandoff(AppStore& app, const std::string& handoffId)
{
    const auto doc = parse(app.queryHandoff(handoffId), "invitation.pending");
    for (const auto& inv : doc["invitations"].GetArray()) {
        if (str(inv, "status") == "pending")
            return str(inv, "invitation_id");
    }
    return {};
}

// Single path from persisted evaluation to the actual invitation. The target
// identity is read from the evaluation result, then verified against the
// persisted invitation record before any caller can respond.
InvitationChoice evaluateAndInviteNext(AppStore& app, const std::string& handoffId,
                                       const std::string& requestId,
                                       int64_t expiresMs, int64_t nowMs,
                                       const std::string& step)
{
    const std::string evalText = app.evaluateHandoffCandidates(handoffId, nowMs);
    const auto eval = parse(evalText, step + ".evaluate");
    require(boolean(eval, "ok"), step + ".evaluate", evalText);
    const std::string member = str(eval, "selected_member_id");
    const std::string assignment = str(eval, "selected_assignment_id");
    if (member.empty() || assignment.empty())
        return {"", "", "", evalText, ""};
    const auto handoff = parse(app.queryHandoff(handoffId), step + ".handoff");
    const std::string ownerMember = str(handoff["handoff"], "owner_member_id");
    const std::string ownerAssignment = str(handoff["handoff"], "owner_assignment_id");
    const std::string inviteText = app.inviteHandoff(
        requestId, ownerMember, ownerAssignment, handoffId, member, expiresMs,
        nowMs + 1);
    const auto invite = parse(inviteText, step + ".invite");
    require(boolean(invite, "ok"), step + ".invite", inviteText);
    InvitationChoice choice;
    choice.invitationId = str(invite, "invitation_id");
    choice.evalJson = evalText;
    choice.inviteJson = inviteText;
    const InvitationIdentity target = invitationIdentity(app, handoffId,
                                                         choice.invitationId);
    require(target.memberId == member && target.assignmentId == assignment,
            step + ".invite", "invitation target does not match evaluation selection");
    choice.memberId = target.memberId;
    choice.assignmentId = target.assignmentId;
    return choice;
}

std::string acceptAndExecute(AppStore& app, ContinuityEnv& env,
                             const std::string& handoffId,
                             const std::string& requestId,
                             int64_t now)
{
    const std::string invitationId = pendingInvitationForHandoff(app, handoffId);
    require(!invitationId.empty(), "accept", "no pending invitation");
    const InvitationIdentity target = invitationIdentity(app, handoffId, invitationId);
    const std::string accepted = app.respondHandoff(requestId, target.memberId,
                                                    target.assignmentId,
                                                    invitationId, "accept",
                                                    "accepting review responsibility",
                                                    now);
    const auto acceptedDoc = parse(accepted, "accept");
    require(boolean(acceptedDoc, "ok") && boolean(acceptedDoc, "accepted"),
            "accept", accepted);
    const std::string recovered = app.recoverHandoff(handoffId, env.host(),
                                                     env.port(), now + 10);
    const auto recoveredDoc = parse(recovered, "recover");
    require(boolean(recoveredDoc, "ok"), "recover", recovered);
    return "{\"accept\":" + accepted + ",\"recover\":" + recovered + "}";
}

std::string sealAndAdoptHandoff(AppStore& app, const std::string& workId,
                                const std::string& handoffId,
                                const std::string& decisionId,
                                const std::string& requestId, int64_t now)
{
    auto workDoc = workJson(app, workId, "final_work");
    const auto& work = workDoc["work"];
    const ContributionRef original = findContribution(work, "rev_m4", 1);
    auto handoffDoc = parse(app.queryHandoff(handoffId), "final_handoff");
    const std::string currentNode = str(handoffDoc["handoff"], "current_node_id");
    require(!currentNode.empty(), "final_handoff", "no current handoff node");
    const ContributionRef substitute = findContribution(work, currentNode, 1);
    const std::string sealed = app.sealDecision(workId, 1, decisionId, "M1", "A1",
                                                original.judgment,
                                                {original.id, substitute.id}, now);
    const auto sealedDoc = parse(sealed, "final_seal");
    require(boolean(sealedDoc, "ok"), "final_seal", sealed);
    const std::string adopted = adoptWork(app, requestId, "M1", "A1", workId,
                                          1, decisionId, now + 1, "final_adopt");
    const auto adoptedDoc = parse(adopted, "final_adopt");
    require(boolean(adoptedDoc, "effective"), "final_adopt", adopted);
    return "{\"decision\":" + sealed + ",\"adoption\":" + adopted
        + ",\"original_contribution\":" + q(original.id)
        + ",\"substitute_node\":" + q(currentNode)
        + ",\"substitute_contribution\":" + q(substitute.id) + "}";
}

} // namespace

std::string runHandoff(ContinuityEnv& env, AppStore& app,
                       const std::string& selfPath)
{
    const int64_t base = kHandoffBase;
    seedR6(app, base);

    // Control 1: no revocation, no handoff or substitute dispatch.
    const int64_t tNoRev = base + 10000;
    setupReviewAndSeal(app, env, "H-NOREV", reviewFixture("H-NOREV"),
                       "A41W", "D-H-NOREV", tNoRev);
    const std::string norevAdopt = adoptWork(app, "REQ-H-NOREV", "M1", "A1",
                                             "H-NOREV", 1, "D-H-NOREV",
                                             tNoRev + 30, "norev.adopt");
    require(boolean(parse(norevAdopt, "norev.adopt"), "effective"),
            "norev.adopt", norevAdopt);
    auto norev = workJson(app, "H-NOREV", "norev.work");
    require(i64(norev["work"]["ledger"], "flow_count") == 1
                && i64(norev["work"]["ledger"], "attempt_count") == 2
                && i64(norev["work"]["ledger"], "known_total") == 1200,
            "norev.work", "unexpected baseline totals");
    require(norev["work"]["handoff"].IsNull()
                && norev["work"]["obligations"].Empty(),
            "norev.work", "no handoff/substitute should exist");

    // Control 2: no eligible candidate; exhausted scope stops at 1200/0 adoption.
    const int64_t tNoCand = base + 20000;
    setupReviewAndSeal(app, env, "H-NOCAND", reviewFixture("H-NOCAND"),
                       "A41N", "D-H-NOCAND", tNoCand);
    const std::string nocandReject = rejectInitialAdoption(
        app, "H-NOCAND", "D-H-NOCAND", "A41N", tNoCand + 100);
    const auto nocandOpen = parse(app.openHandoff(
        "REQ-OPEN-H-NOCAND", "M1", "A1", "H-NOCAND", "H-NOCAND", 1,
        "review_2", "rev_m8", {"M31", "M32", "M1"}, tNoCand + 200),
        "nocand.open");
    require(boolean(nocandOpen, "ok"), "nocand.open", stringify(nocandOpen));
    const auto nocandEval = parse(app.evaluateHandoffCandidates(
        "H-NOCAND", tNoCand + 210), "nocand.evaluate");
    require(boolean(nocandEval, "ok") && i64(nocandEval, "eligible_count") == 0,
            "nocand.evaluate", stringify(nocandEval));
    require(str(nocandEval, "status") == "blocked"
                && str(nocandEval, "reason") == "no_eligible_candidate"
                && !str(nocandEval, "next_action").empty()
                && !str(nocandEval, "wake_condition").empty(),
            "nocand.evaluate", stringify(nocandEval));
    const auto nocandInvite = parse(app.inviteHandoff(
        "REQ-INV-H-NOCAND", "M1", "A1", "H-NOCAND", "M31",
        tNoCand + 1000, tNoCand + 220), "nocand.invite");
    require(!boolean(nocandInvite, "ok")
                && str(nocandInvite, "reason") == "candidate_ineligible",
            "nocand.invite", stringify(nocandInvite));
    const auto n1 = parse(app.notifyHandoff("H-NOCAND", tNoCand + 230), "n1");
    const auto n2 = parse(app.notifyHandoff("H-NOCAND", tNoCand + 230), "n2");
    require(stringify(n1) == stringify(n2), "nocand.notify",
            "repeated notification changed state");
    auto nocand = workJson(app, "H-NOCAND", "nocand.work");
    require(i64(nocand["work"], "adopted_version") == 0
                && nocand["work"]["adoptions"].Empty()
                && i64(nocand["work"]["ledger"], "known_total") == 1200
                && i64(nocand["work"]["ledger"], "flow_count") == 1
                && i64(nocand["work"]["ledger"], "attempt_count") == 2
                && nocand["work"]["obligations"].Empty(),
            "nocand.work", "exhausted scope must not dispatch or adopt");
    require(!nocand["work"]["blocker"].IsNull()
                && str(nocand["work"]["blocker"], "responsible_member_id") == "M1"
                && !str(nocand["work"]["blocker"], "next_action").empty(),
            "nocand.work", "missing owner/next action for exhausted scope");

    // Control 3: decline, then invite the next eligible candidate.
    const int64_t tReject = base + 30000;
    setupReviewAndSeal(app, env, "H-REJECT", reviewFixture("H-REJECT"),
                       "A41R", "D-H-REJECT", tReject);
    const std::string rejectReject = rejectInitialAdoption(
        app, "H-REJECT", "D-H-REJECT", "A41R", tReject + 100);
    const auto rejectOpen = parse(app.openHandoff(
        "REQ-OPEN-H-REJECT", "M1", "A1", "H-REJECT", "H-REJECT", 1,
        "review_2", "rev_m8", {"M31", "M30", "M33"}, tReject + 200),
        "reject.open");
    require(boolean(rejectOpen, "ok"), "reject.open", stringify(rejectOpen));
    const auto rejectChoice1 = evaluateAndInviteNext(
        app, "H-REJECT", "REQ-INV1-H-REJECT", tReject + 1000, tReject + 210,
        "reject.first");
    const auto rejectEval = parse(rejectChoice1.evalJson, "reject.evaluate");
    const auto rejectInvite1 = parse(rejectChoice1.inviteJson, "reject.invite1");
    require(rejectChoice1.memberId == "M30" && rejectChoice1.assignmentId == "A30"
                && str(rejectEval, "selected_member_id") == "M30"
                && str(rejectEval, "selected_assignment_id") == "A30",
            "reject.evaluate", "selected candidate mismatch");
    const std::string invite1 = rejectChoice1.invitationId;
    const InvitationIdentity rejectTarget = invitationIdentity(app, "H-REJECT", invite1);
    const auto declined = parse(app.respondHandoff(
        "REQ-DECLINE-H-REJECT", rejectTarget.memberId, rejectTarget.assignmentId,
        invite1, "decline", "cannot serve this week", tReject + 300), "reject.decline");
    require(boolean(declined, "ok") && !boolean(declined, "accepted")
                && str(declined, "status") == "declined",
            "reject.decline", stringify(declined));
    auto afterDecline = workJson(app, "H-REJECT", "reject.after_decline");
    require(afterDecline["work"]["obligations"].Empty()
                && i64(afterDecline["work"], "adopted_version") == 0
                && i64(afterDecline["work"]["ledger"], "known_total") == 1200,
            "reject.after_decline", "decline must not dispatch");
    const auto rejectChoice2 = evaluateAndInviteNext(
        app, "H-REJECT", "REQ-INV2-H-REJECT", tReject + 2000, tReject + 400,
        "reject.second");
    const auto rejectInvite2 = parse(rejectChoice2.inviteJson, "reject.invite2");
    require(rejectChoice2.memberId == "M33" && rejectChoice2.assignmentId == "A33",
            "reject.invite2", "next selected candidate mismatch");
    const std::string rejectRun = acceptAndExecute(
        app, env, "H-REJECT", "REQ-ACCEPT-H-REJECT", tReject + 500);
    const std::string rejectFinal = sealAndAdoptHandoff(
        app, "H-REJECT", "H-REJECT", "D-H-REJECT-R6", "REQ-H-REJECT-R6",
        tReject + 600);
    auto rejectWork = workJson(app, "H-REJECT", "reject.final");
    require(i64(rejectWork["work"], "adopted_version") == 1
                && rejectWork["work"]["adoptions"].Size() == 1
                && i64(rejectWork["work"]["ledger"], "flow_count") == 2
                && i64(rejectWork["work"]["ledger"], "attempt_count") == 3
                && i64(rejectWork["work"]["ledger"], "known_total") == 1600
                && str(rejectWork["work"]["handoff"], "status") == "fulfilled",
            "reject.final", "unexpected final state");

    // Control 4: expiry boundary terminates first invitation, next candidate completes.
    const int64_t tExpire = base + 40000;
    setupReviewAndSeal(app, env, "H-EXPIRE", reviewFixture("H-EXPIRE"),
                       "A41E", "D-H-EXPIRE", tExpire);
    const std::string expireReject = rejectInitialAdoption(
        app, "H-EXPIRE", "D-H-EXPIRE", "A41E", tExpire + 100);
    const auto expireOpen = parse(app.openHandoff(
        "REQ-OPEN-H-EXPIRE", "M1", "A1", "H-EXPIRE", "H-EXPIRE", 1,
        "review_2", "rev_m8", {"M30", "M33"}, tExpire + 200),
        "expire.open");
    require(boolean(expireOpen, "ok"), "expire.open", stringify(expireOpen));
    const auto expireChoice1 = evaluateAndInviteNext(
        app, "H-EXPIRE", "REQ-INV1-H-EXPIRE", tExpire + 1000, tExpire + 220,
        "expire.first");
    const auto expireInvite1 = parse(expireChoice1.inviteJson, "expire.invite1");
    require(expireChoice1.memberId == "M30" && expireChoice1.assignmentId == "A30",
            "expire.invite1", "selected candidate mismatch");
    const std::string expireInvId = expireChoice1.invitationId;
    const InvitationIdentity expireTarget = invitationIdentity(app, "H-EXPIRE", expireInvId);
    const auto expiredAccept = parse(app.respondHandoff(
        "REQ-ACCEPT-EXPIRED-H-EXPIRE", expireTarget.memberId,
        expireTarget.assignmentId, expireInvId, "accept",
        "too late", tExpire + 1000), "expire.accept");
    require(!boolean(expiredAccept, "ok")
                && str(expiredAccept, "reason") == "invitation_expired",
            "expire.accept", stringify(expiredAccept));
    auto expireAfter = workJson(app, "H-EXPIRE", "expire.after");
    require(expireAfter["work"]["obligations"].Empty()
                && str(expireAfter["work"]["handoff"], "status") == "blocked"
                && str(expireAfter["work"]["handoff"], "reason") == "invitation_expired",
            "expire.after", "expired invitation must not dispatch");
    const auto expireChoice2 = evaluateAndInviteNext(
        app, "H-EXPIRE", "REQ-INV2-H-EXPIRE", tExpire + 2000, tExpire + 1100,
        "expire.second");
    const auto expireInvite2 = parse(expireChoice2.inviteJson, "expire.invite2");
    require(expireChoice2.memberId == "M33" && expireChoice2.assignmentId == "A33",
            "expire.invite2", "next selected candidate mismatch");
    const std::string expireRun = acceptAndExecute(
        app, env, "H-EXPIRE", "REQ-ACCEPT-H-EXPIRE", tExpire + 1200);
    const std::string expireFinal = sealAndAdoptHandoff(
        app, "H-EXPIRE", "H-EXPIRE", "D-H-EXPIRE-R6", "REQ-H-EXPIRE-R6",
        tExpire + 1300);
    auto expireWork = workJson(app, "H-EXPIRE", "expire.final");
    require(i64(expireWork["work"], "adopted_version") == 1
                && i64(expireWork["work"]["ledger"], "known_total") == 1600
                && i64(expireWork["work"]["ledger"], "flow_count") == 2
                && i64(expireWork["work"]["ledger"], "attempt_count") == 3,
            "expire.final", "next candidate did not complete handoff");

    // Control 5: changing candidate qualification changes selection (no work-id rule).
    const int64_t tQual = base + 50000;
    setupReviewAndSeal(app, env, "H-QUALIFY", reviewFixture("H-QUALIFY"),
                       "A41Q", "D-H-QUALIFY", tQual);
    const std::string qualifyReject = rejectInitialAdoption(
        app, "H-QUALIFY", "D-H-QUALIFY", "A41Q", tQual + 100);
    const auto qualOpen = parse(app.openHandoff(
        "REQ-OPEN-H-QUALIFY", "M1", "A1", "H-QUALIFY", "H-QUALIFY", 1,
        "review_2", "rev_m8", {"M36"}, tQual + 200), "qual.open");
    require(boolean(qualOpen, "ok"), "qual.open", stringify(qualOpen));
    const auto qualBefore = parse(app.evaluateHandoffCandidates(
        "H-QUALIFY", tQual + 210), "qual.before");
    require(i64(qualBefore, "eligible_count") == 0
                && str(qualBefore, "status") == "blocked",
            "qual.before", stringify(qualBefore));
    require(str(qualBefore["candidates"][0], "reason") == "permission_denied",
            "qual.before", stringify(qualBefore));
    std::string assignError;
    AssignmentInput reviewer36;
    reviewer36.id = "A36R";
    reviewer36.memberId = "M36";
    reviewer36.positionId = "POS-REVIEWER";
    reviewer36.orgUnit = "review";
    reviewer36.startMs = base - 1000;
    reviewer36.permissions = "execute,review,propose";
    require(app.addAssignment(reviewer36, &assignError), "qual.assign", assignError);
    const auto qualChoice = evaluateAndInviteNext(
        app, "H-QUALIFY", "REQ-INV-H-QUALIFY", tQual + 1000, tQual + 220,
        "qual.after");
    const auto qualAfter = parse(qualChoice.evalJson, "qual.after");
    const auto qualInvite = parse(qualChoice.inviteJson, "qual.invite");
    require(i64(qualAfter, "eligible_count") == 1
                && str(qualAfter, "selected_member_id") == "M36"
                && str(qualAfter, "selected_assignment_id") == "A36R"
                && qualChoice.memberId == "M36" && qualChoice.assignmentId == "A36R",
            "qual.after", stringify(qualAfter));
    const std::string qualifyRun = acceptAndExecute(
        app, env, "H-QUALIFY", "REQ-ACCEPT-H-QUALIFY", tQual + 300);
    const std::string qualifyFinal = sealAndAdoptHandoff(
        app, "H-QUALIFY", "H-QUALIFY", "D-H-QUALIFY-R6", "REQ-H-QUALIFY-R6",
        tQual + 400);
    auto qualifyWork = workJson(app, "H-QUALIFY", "qual.final");
    require(i64(qualifyWork["work"], "adopted_version") == 1
                && i64(qualifyWork["work"]["ledger"], "known_total") == 1600
                && str(qualifyWork["work"]["handoff"], "current_member_id") == "M36",
            "qual.final", "qualification change did not select M36");

    // Control 6: disagreement retains both opinions/costs, owner must resolve.
    const int64_t tDis = base + 60000;
    setupReviewAndSeal(app, env, "H-DISAGREE",
                       reviewFixture("H-DISAGREE", 108, 20, true),
                       "A41D", "D-H-DISAGREE", tDis);
    const std::string disReject = rejectInitialAdoption(
        app, "H-DISAGREE", "D-H-DISAGREE", "A41D", tDis + 100);
    const auto disOpen = parse(app.openHandoff(
        "REQ-OPEN-H-DISAGREE", "M1", "A1", "H-DISAGREE", "H-DISAGREE", 1,
        "review_2", "rev_m8", {"M30"}, tDis + 200), "dis.open");
    require(boolean(disOpen, "ok"), "dis.open", stringify(disOpen));
    const auto disChoice = evaluateAndInviteNext(
        app, "H-DISAGREE", "REQ-INV-H-DISAGREE", tDis + 1000, tDis + 210,
        "dis.invite");
    const auto disInvite = parse(disChoice.inviteJson, "dis.invite");
    require(disChoice.memberId == "M30" && disChoice.assignmentId == "A30",
            "dis.invite", "selected candidate mismatch");
    const std::string disRun = acceptAndExecute(
        app, env, "H-DISAGREE", "REQ-ACCEPT-H-DISAGREE", tDis + 300);
    auto disWork = workJson(app, "H-DISAGREE", "dis.before_seal");
    auto disHandoff = parse(app.queryHandoff("H-DISAGREE"), "dis.handoff");
    const std::string disNode = str(disHandoff["handoff"], "current_node_id");
    const ContributionRef disM4 = findContribution(disWork["work"], "rev_m4", 1);
    const ContributionRef disSub = findContribution(disWork["work"], disNode, 1);
    const auto disOpinion = parse(disSub.judgment, "dis.opinion");
    require(str(disOpinion, "action") == "keep_tag", "dis.opinion",
            "substitute should disagree: " + disSub.judgment);
    const std::string disSealText = app.sealDecision(
        "H-DISAGREE", 1, "D-H-DISAGREE-R6", "M1", "A1", disM4.judgment,
        {disM4.id, disSub.id}, tDis + 400);
    const auto disSealed = parse(disSealText, "dis.seal");
    require(!boolean(disSealed, "ok")
                && str(disSealed, "reason") == "review_opinions_disagree"
                && boolean(disSealed, "disputed"),
            "dis.seal", disSealText);
    const std::string disAgainText = app.sealDecision(
        "H-DISAGREE", 1, "D-H-DISAGREE-R6-B", "M1", "A1", disM4.judgment,
        {disM4.id, disSub.id}, tDis + 410);
    const auto disAgain = parse(disAgainText, "dis.seal_again");
    require(!boolean(disAgain, "ok")
                && str(disAgain, "reason") == "handoff_disputed",
            "dis.seal_again", disAgainText);
    const std::string disAdoptText = adoptWork(
        app, "REQ-H-DISAGREE-R6", "M1", "A1", "H-DISAGREE", 1,
        "D-H-DISAGREE", tDis + 420, "dis.adopt");
    const auto disAdopt = parse(disAdoptText, "dis.adopt");
    require(!boolean(disAdopt, "effective"), "dis.adopt", disAdoptText);
    auto disFinal = workJson(app, "H-DISAGREE", "dis.final");
    require(i64(disFinal["work"], "adopted_version") == 0
                && disFinal["work"]["adoptions"].Empty()
                && i64(disFinal["work"]["ledger"], "known_total") == 1600
                && i64(disFinal["work"]["ledger"], "flow_count") == 2
                && i64(disFinal["work"]["ledger"], "attempt_count") == 3
                && str(disFinal["work"]["handoff"], "status") == "disputed"
                && !disFinal["work"]["blocker"].IsNull()
                && str(disFinal["work"]["blocker"], "reason") == "review_opinions_disagree",
            "dis.final", "dispute retention/owner handling mismatch");

    // Control 7: a correction input change changes the output judgment.
    const int64_t tCorr = base + 70000;
    require(boolean(parse(app.createWork("H-CORR", "review", "R6 input change",
                                         "M1", "A1", reviewFixture("H-CORR"),
                                         tCorr), "corr.create"), "ok"), "corr.create");
    require(boolean(parse(app.addWorkNode({"H-CORR", "check", "executor",
                                           "M4", "A7", "S3", true}), "corr.node"), "ok"),
            "corr.node");
    runFreshIntent(app, env, "H-CORR", 1, {"check"}, "S3", "H-CORR-v1",
                   tCorr + 10, {}, {}, "corr.v1");
    auto corrV1Work = workJson(app, "H-CORR", "corr.v1_work");
    const ContributionRef corrV1 = findContribution(corrV1Work["work"], "check", 1);
    const auto corrJ1 = parse(corrV1.judgment, "corr.j1");
    require(str(corrJ1, "action") == "remove_tag", "corr.j1", corrV1.judgment);
    const auto corrEvent = parse(app.applyWorkEvent(
        "H-CORR", "E-CORR", "correction", reviewFixture("H-CORR", 121, 20),
        tCorr + 20), "corr.event");
    require(boolean(corrEvent, "ok") && i64(corrEvent, "version") == 2,
            "corr.event", stringify(corrEvent));
    runFreshIntent(app, env, "H-CORR", 2, {"check"}, "S3", "H-CORR-v2",
                   tCorr + 30, {}, {}, "corr.v2");
    auto corrV2Work = workJson(app, "H-CORR", "corr.v2_work");
    const ContributionRef corrV2 = findContribution(corrV2Work["work"], "check", 2);
    const auto corrJ2 = parse(corrV2.judgment, "corr.j2");
    require(str(corrJ2, "action") == "keep_tag" && corrV1.judgment != corrV2.judgment,
            "corr.j2", "input correction did not change judgment: " + corrV2.judgment);
    const std::string corrSeal = sealWork(app, "H-CORR", 2, "D-H-CORR-v2",
                                          "M1", "A1", tCorr + 40, "corr.seal");
    const std::string corrAdopt = adoptWork(app, "REQ-H-CORR-v2", "M1", "A1",
                                            "H-CORR", 2, "D-H-CORR-v2",
                                            tCorr + 50, "corr.adopt");
    require(boolean(parse(corrAdopt, "corr.adopt"), "effective"), "corr.adopt", corrAdopt);

    // Control 8: holder revoked after acceptance/result cannot bypass validity.
    const int64_t tSub = base + 80000;
    setupReviewAndSeal(app, env, "H-SUBREV", reviewFixture("H-SUBREV"),
                       "A41S", "D-H-SUBREV", tSub);
    const std::string subrevReject = rejectInitialAdoption(
        app, "H-SUBREV", "D-H-SUBREV", "A41S", tSub + 100);
    const auto subrevOpen = parse(app.openHandoff(
        "REQ-OPEN-H-SUBREV", "M1", "A1", "H-SUBREV", "H-SUBREV", 1,
        "review_2", "rev_m8", {"M34"}, tSub + 200), "subrev.open");
    require(boolean(subrevOpen, "ok"), "subrev.open", stringify(subrevOpen));
    const auto subrevChoice = evaluateAndInviteNext(
        app, "H-SUBREV", "REQ-INV-H-SUBREV", tSub + 1000, tSub + 210,
        "subrev.invite");
    const auto subrevInvite = parse(subrevChoice.inviteJson, "subrev.invite");
    require(subrevChoice.memberId == "M34" && subrevChoice.assignmentId == "A34",
            "subrev.invite", "selected candidate mismatch");
    const std::string subrevRun = acceptAndExecute(
        app, env, "H-SUBREV", "REQ-ACCEPT-H-SUBREV", tSub + 300);
    require(boolean(parse(app.setAssignmentState(subrevChoice.assignmentId, "revoked",
                                                  tSub + 350, "removed"),
                          "subrev.revoke"), "ok"), "subrev.revoke");
    auto subrevWork = workJson(app, "H-SUBREV", "subrev.before");
    auto subrevHandoff = parse(app.queryHandoff("H-SUBREV"), "subrev.handoff");
    const std::string subrevNode = str(subrevHandoff["handoff"], "current_node_id");
    const ContributionRef subrevM4 = findContribution(subrevWork["work"], "rev_m4", 1);
    const ContributionRef subrevSub = findContribution(subrevWork["work"], subrevNode, 1);
    const std::string subrevSealText = app.sealDecision(
        "H-SUBREV", 1, "D-H-SUBREV-R6", "M1", "A1", subrevM4.judgment,
        {subrevM4.id, subrevSub.id}, tSub + 360);
    const auto subrevSealed = parse(subrevSealText, "subrev.seal");
    require(!boolean(subrevSealed, "ok")
                && str(subrevSealed, "reason") == "handoff_holder_invalid",
            "subrev.seal", subrevSealText);
    const std::string subrevAdoptText = adoptWork(
        app, "REQ-H-SUBREV-OLD", "M1", "A1", "H-SUBREV", 1,
        "D-H-SUBREV", tSub + 370, "subrev.adopt");
    const auto subrevAdopt = parse(subrevAdoptText, "subrev.adopt");
    require(!boolean(subrevAdopt, "effective")
                && str(subrevAdopt, "reason") == "handoff_holder_invalid",
            "subrev.adopt", subrevAdoptText);
    const auto subrevPrepare = parse(app.prepareIntent(
        "H-SUBREV", 1, "S3", {subrevNode}, "H-SUBREV-new", tSub + 380,
        nullptr, subrevChoice.memberId, subrevChoice.assignmentId), "subrev.prepare");
    require(!boolean(subrevPrepare, "ok")
                && str(subrevPrepare, "reason") == "node_assignment_invalid",
            "subrev.prepare", stringify(subrevPrepare));
    auto subrevFinal = workJson(app, "H-SUBREV", "subrev.final");
    require(i64(subrevFinal["work"], "adopted_version") == 0
                && subrevFinal["work"]["adoptions"].Empty()
                && i64(subrevFinal["work"]["ledger"], "known_total") == 1600
                && i64(subrevFinal["work"]["ledger"], "flow_count") == 2
                && i64(subrevFinal["work"]["ledger"], "attempt_count") == 3
                && str(subrevFinal["work"]["handoff"], "status") == "blocked"
                && str(subrevFinal["work"]["handoff"], "reason") == "handoff_holder_invalid",
            "subrev.final", "revoked holder must not bypass current relationship");

    // Control 9: all eligible candidates decline/expire -> scope exhausted at 1200/0.
    const int64_t tExh = base + 90000;
    setupReviewAndSeal(app, env, "H-EXHAUST", reviewFixture("H-EXHAUST"),
                       "A41H", "D-H-EXHAUST", tExh);
    const std::string exhaustReject = rejectInitialAdoption(
        app, "H-EXHAUST", "D-H-EXHAUST", "A41H", tExh + 100);
    const auto exhaustOpen = parse(app.openHandoff(
        "REQ-OPEN-H-EXHAUST", "M1", "A1", "H-EXHAUST", "H-EXHAUST", 1,
        "review_2", "rev_m8", {"M30", "M33"}, tExh + 200), "exhaust.open");
    require(boolean(exhaustOpen, "ok"), "exhaust.open", stringify(exhaustOpen));
    const auto exhaustChoice1 = evaluateAndInviteNext(
        app, "H-EXHAUST", "REQ-INV1-H-EXHAUST", tExh + 1000, tExh + 210,
        "exhaust.first");
    const auto exhaustInvite1 = parse(exhaustChoice1.inviteJson, "exhaust.invite1");
    require(exhaustChoice1.memberId == "M30" && exhaustChoice1.assignmentId == "A30",
            "exhaust.invite1", "selected candidate mismatch");
    const InvitationIdentity exhaustTarget1 = invitationIdentity(
        app, "H-EXHAUST", exhaustChoice1.invitationId);
    const auto exhaustDecline = parse(app.respondHandoff(
        "REQ-DECLINE-H-EXHAUST", exhaustTarget1.memberId,
        exhaustTarget1.assignmentId, exhaustChoice1.invitationId,
        "decline", "not available", tExh + 300), "exhaust.decline");
    require(boolean(exhaustDecline, "ok") && str(exhaustDecline, "status") == "declined",
            "exhaust.decline", stringify(exhaustDecline));
    const auto exhaustChoice2 = evaluateAndInviteNext(
        app, "H-EXHAUST", "REQ-INV2-H-EXHAUST", tExh + 2000, tExh + 400,
        "exhaust.second");
    const auto exhaustInvite2 = parse(exhaustChoice2.inviteJson, "exhaust.invite2");
    require(exhaustChoice2.memberId == "M33" && exhaustChoice2.assignmentId == "A33",
            "exhaust.invite2", "next selected candidate mismatch");
    const InvitationIdentity exhaustTarget2 = invitationIdentity(
        app, "H-EXHAUST", exhaustChoice2.invitationId);
    const auto exhaustExpired = parse(app.respondHandoff(
        "REQ-EXPIRED-H-EXHAUST", exhaustTarget2.memberId,
        exhaustTarget2.assignmentId, exhaustChoice2.invitationId,
        "accept", "too late", tExh + 2000), "exhaust.expired");
    require(!boolean(exhaustExpired, "ok")
                && str(exhaustExpired, "reason") == "invitation_expired",
            "exhaust.expired", stringify(exhaustExpired));
    const auto exhaustEval = parse(app.evaluateHandoffCandidates(
        "H-EXHAUST", tExh + 2001), "exhaust.evaluate");
    require(boolean(exhaustEval, "ok")
                && str(exhaustEval, "status") == "blocked"
                && str(exhaustEval, "reason") == "candidate_scope_exhausted",
            "exhaust.evaluate", stringify(exhaustEval));
    auto exhaustWork = workJson(app, "H-EXHAUST", "exhaust.work");
    require(i64(exhaustWork["work"], "adopted_version") == 0
                && exhaustWork["work"]["adoptions"].Empty()
                && i64(exhaustWork["work"]["ledger"], "known_total") == 1200
                && i64(exhaustWork["work"]["ledger"], "flow_count") == 1
                && i64(exhaustWork["work"]["ledger"], "attempt_count") == 2
                && exhaustWork["work"]["obligations"].Empty()
                && str(exhaustWork["work"]["handoff"], "status") == "blocked"
                && str(exhaustWork["work"]["handoff"], "reason") == "candidate_scope_exhausted"
                && !str(exhaustWork["work"]["handoff"], "next_action").empty()
                && !str(exhaustWork["work"]["handoff"], "wake_condition").empty(),
            "exhaust.work", "exhausted scope must stop at 1200/0 with reason");

    // Main W19: start from the real R5 revocation block, then delegate and hand off.
    const std::string w19Setup = runRevocation(env, app, base);
    const auto w19SetupDoc = parse(w19Setup, "w19.setup");
    const std::string w19Rejection = rawField(w19SetupDoc, "adoption");
    const int64_t tMain = base + 500000;
    auto w19Pre = workJson(app, "W19", "w19.pre");
    require(i64(w19Pre["work"], "adopted_version") == 0
                && w19Pre["work"]["adoptions"].Empty()
                && w19Pre["work"]["contributions"].Size() == 2
                && i64(w19Pre["work"]["ledger"], "flow_count") == 1
                && i64(w19Pre["work"]["ledger"], "attempt_count") == 2
                && i64(w19Pre["work"]["ledger"], "known_total") == 1200,
            "w19.pre", "unexpected W19 blocked baseline");

    const std::vector<std::string> w19Scope = {"M31", "M4", "M8", "M1", "M32", "M30"};
    const std::string w19OpenText = app.openHandoff(
        "REQ-OPEN-W19", "M1", "A1", "H-W19", "W19", 1, "review_2",
        "rev_m8", w19Scope, tMain);
    const auto w19Open = parse(w19OpenText, "w19.open");
    require(boolean(w19Open, "ok"), "w19.open", w19OpenText);
    bool sawM30 = false, sawM31 = false, sawM32 = false, sawM4 = false, sawM8 = false, sawM1 = false;
    for (const auto& candidate : w19Open["candidates"].GetArray()) {
        const std::string id = str(candidate, "member_id");
        const std::string reason = str(candidate, "reason");
        const bool eligible = boolean(candidate, "eligible");
        if (id == "M30") { sawM30 = eligible && str(candidate, "assignment_id") == "A30"; }
        if (id == "M31") { sawM31 = !eligible && reason == "permission_denied"; }
        if (id == "M32") { sawM32 = !eligible && reason == "assignment_expired"; }
        if (id == "M4") { sawM4 = !eligible && reason == "already_participated"; }
        if (id == "M8") { sawM8 = !eligible && reason == "original_reviewer"; }
        if (id == "M1") { sawM1 = !eligible && reason == "work_owner"; }
    }
    require(sawM30 && sawM31 && sawM32 && sawM4 && sawM8 && sawM1,
            "w19.open", "candidate screening reasons mismatch: " + w19OpenText);
    const InvitationChoice w19Choice = evaluateAndInviteNext(
        app, "H-W19", "REQ-INV-W19", tMain + 1000, tMain + 95, "w19");
    const std::string w19EvalText = w19Choice.evalJson;
    const std::string w19InviteText = w19Choice.inviteJson;
    const auto w19Eval = parse(w19EvalText, "w19.evaluate");
    const auto w19Invite = parse(w19InviteText, "w19.invite");
    require(boolean(w19Eval, "ok") && str(w19Eval, "selected_member_id") == "M30"
                && str(w19Eval, "selected_assignment_id") == "A30"
                && i64(w19Eval, "handoff_version") == 1
                && w19Choice.memberId == "M30" && w19Choice.assignmentId == "A30"
                && boolean(w19Invite, "ok"),
            "w19.evaluate", "selected candidate/invitation mismatch");
    const std::string w19InvitationId = w19Choice.invitationId;
    const InvitationIdentity w19Target = invitationIdentity(app, "H-W19", w19InvitationId);
    const std::string w19Notify1 = app.notifyHandoff("H-W19", tMain + 110);
    const std::string w19Notify2 = app.notifyHandoff("H-W19", tMain + 110);
    require(w19Notify1 == w19Notify2, "w19.notify",
            "repeated notification changed state");
    auto w19Pending = workJson(app, "W19", "w19.pending");
    require(w19Pending["work"]["obligations"].Empty()
                && w19Pending["work"]["contributions"].Size() == 2
                && i64(w19Pending["work"]["ledger"], "flow_count") == 1
                && i64(w19Pending["work"]["ledger"], "attempt_count") == 2,
            "w19.pending", "invitation without acceptance must not dispatch");
    const std::string w19OldRetryText = adoptWork(
        app, "REQ-W19-OLD2", "M1", "A1", "W19", 1, "D-W19",
        tMain + 120, "w19.old_retry");
    const auto w19OldRetry = parse(w19OldRetryText, "w19.old_retry");
    require(!boolean(w19OldRetry, "effective")
                && str(w19OldRetry, "reason") == "handoff_no_valid_holder",
            "w19.old_retry", w19OldRetryText);

    const std::string w19AcceptText = app.respondHandoff(
        "REQ-ACC-W19", w19Target.memberId, w19Target.assignmentId, w19InvitationId,
        "accept", "accepting second review responsibility", tMain + 200);
    const auto w19Accept = parse(w19AcceptText, "w19.accept");
    require(boolean(w19Accept, "ok") && boolean(w19Accept, "accepted")
                && i64(w19Accept, "handoff_version") == 2
                && str(w19Accept, "owner_member_id") == "M1"
                && str(w19Accept, "owner_assignment_id") == "A1",
            "w19.accept", w19AcceptText);
    const std::string w19NodeId = str(w19Accept, "node_id");
    const std::string w19ObligationId = str(w19Accept, "obligation_id");
    const std::string w19AcceptReplay = app.respondHandoff(
        "REQ-ACC-W19", w19Target.memberId, w19Target.assignmentId, w19InvitationId,
        "accept", "accepting second review responsibility", tMain + 250);
    require(w19AcceptReplay == w19AcceptText, "w19.accept_replay",
            "identical accept replay must return original result");
    const std::string w19AcceptConflict = app.respondHandoff(
        "REQ-ACC-W19", w19Target.memberId, w19Target.assignmentId, w19InvitationId,
        "accept", "different note", tMain + 260);
    const auto w19ConflictDoc = parse(w19AcceptConflict, "w19.accept_conflict");
    require(!boolean(w19ConflictDoc, "ok")
                && str(w19ConflictDoc, "reason") == "request_id_conflict",
            "w19.accept_conflict", w19AcceptConflict);
    const std::string w19SecondAccept = app.respondHandoff(
        "REQ-ACC-W19-2", w19Target.memberId, w19Target.assignmentId, w19InvitationId,
        "accept", "second attempt", tMain + 270);
    const auto w19SecondDoc = parse(w19SecondAccept, "w19.second_accept");
    require(!boolean(w19SecondDoc, "ok")
                && str(w19SecondDoc, "reason") == "invitation_not_pending",
            "w19.second_accept", w19SecondAccept);
    auto w19AcceptedWork = workJson(app, "W19", "w19.accepted");
    require(w19AcceptedWork["work"]["obligations"].Size() == 1
                && str(w19AcceptedWork["work"]["handoff"], "status") == "waiting_execution"
                && str(w19AcceptedWork["work"]["handoff"], "current_member_id") == "M30"
                && str(w19AcceptedWork["work"]["handoff"], "current_assignment_id") == "A30"
                && str(w19AcceptedWork["work"]["handoff"], "current_node_id") == w19NodeId
                && w19AcceptedWork["work"]["contributions"].Size() == 2
                && i64(w19AcceptedWork["work"]["ledger"], "flow_count") == 1
                && i64(w19AcceptedWork["work"]["ledger"], "attempt_count") == 2
                && i64(w19AcceptedWork["work"]["ledger"], "known_total") == 1200
                && str(w19AcceptedWork["work"], "owner_member_id") == "M1"
                && str(w19AcceptedWork["work"], "owner_assignment_id") == "A1",
            "w19.accepted", "accept must persist holder/todo without dispatch");

    const std::string w19Child1 = runChildHandoffRecover(
        selfPath, env.root(), env.host(), env.port(), "H-W19", tMain + 400);
    const auto child1 = parse(w19Child1, "w19.child1");
    require(boolean(child1, "ok") && str(child1, "process") == "handoff-recovery"
                && boolean(child1, "dispatched") && !boolean(child1, "recovered_existing")
                && str(child1, "handoff_status") == "result_ready"
                && !str(child1, "flow_id").empty()
                && str(child1["current_holder"], "member_id") == "M30"
                && str(child1["current_holder"], "node_id") == w19NodeId,
            "w19.child1", w19Child1);
    const std::string w19FlowId = str(child1, "flow_id");
    auto w19AfterChild1 = workJson(app, "W19", "w19.after_child1");
    require(w19AfterChild1["work"]["contributions"].Size() == 3
                && i64(w19AfterChild1["work"]["ledger"], "flow_count") == 2
                && i64(w19AfterChild1["work"]["ledger"], "attempt_count") == 3
                && i64(w19AfterChild1["work"]["ledger"], "known_total") == 1600
                && str(w19AfterChild1["work"]["handoff"], "status") == "result_ready"
                && w19AfterChild1["work"]["intents"].Size() == 2,
            "w19.after_child1", "first OS-process recovery did not complete substitute");
    const ContributionRef w19M4 = findContribution(w19AfterChild1["work"], "rev_m4", 1);
    const ContributionRef w19OldM8 = findContribution(w19AfterChild1["work"], "rev_m8", 1);
    const ContributionRef w19Sub = findContribution(w19AfterChild1["work"], w19NodeId, 1);
    require(w19Sub.memberId == "M30" && w19Sub.assignmentId == "A30",
            "w19.after_child1", "wrong substitute member/assignment");
    const auto subJudgment = parse(w19Sub.judgment, "w19.sub_judgment");
    require(str(subJudgment, "action") == "remove_tag"
                && i64(subJudgment, "ratio") == 8,
            "w19.after_child1", "substitute judgment mismatch: " + w19Sub.judgment);

    const std::string w19Child2 = runChildHandoffRecover(
        selfPath, env.root(), env.host(), env.port(), "H-W19", tMain + 500);
    const auto child2 = parse(w19Child2, "w19.child2");
    require(boolean(child2, "ok") && !boolean(child2, "dispatched")
                && boolean(child2, "recovered_existing")
                && str(child2, "flow_id") == w19FlowId
                && str(child2, "handoff_status") == "result_ready",
            "w19.child2", w19Child2);
    auto w19AfterChild2 = workJson(app, "W19", "w19.after_child2");
    require(w19AfterChild2["work"]["contributions"].Size() == 3
                && i64(w19AfterChild2["work"]["ledger"], "flow_count") == 2
                && i64(w19AfterChild2["work"]["ledger"], "attempt_count") == 3
                && i64(w19AfterChild2["work"]["ledger"], "known_total") == 1600
                && w19AfterChild2["work"]["intents"].Size() == 2,
            "w19.after_child2", "duplicate recovery dispatched extra work");

    const std::string w19SealText = app.sealDecision(
        "W19", 1, "D-W19-R6", "M1", "A1", w19M4.judgment,
        {w19M4.id, w19Sub.id}, tMain + 600);
    const auto w19Seal = parse(w19SealText, "w19.seal");
    require(boolean(w19Seal, "ok"), "w19.seal", w19SealText);
    const std::string w19AdoptText = adoptWork(
        app, "REQ-W19-R6", "M1", "A1", "W19", 1, "D-W19-R6",
        tMain + 610, "w19.adopt");
    const auto w19Adopt = parse(w19AdoptText, "w19.adopt");
    require(boolean(w19Adopt, "effective"), "w19.adopt", w19AdoptText);
    auto w19Final = workJson(app, "W19", "w19.final");
    const auto& finalWork = w19Final["work"];
    require(i64(finalWork, "adopted_version") == 1
                && str(finalWork, "adopted_decision_id") == "D-W19-R6"
                && finalWork["adoptions"].Size() == 1
                && finalWork["contributions"].Size() == 3
                && finalWork["intents"].Size() == 2
                && i64(finalWork["ledger"], "flow_count") == 2
                && i64(finalWork["ledger"], "attempt_count") == 3
                && i64(finalWork["ledger"], "known_total") == 1600
                && i64(finalWork["ledger"], "missing_attempts") == 0
                && i64(finalWork["ledger"], "duplicate_executions") == 0
                && boolean(finalWork["ledger"], "complete")
                && str(finalWork["handoff"], "status") == "fulfilled"
                && str(finalWork["handoff"], "current_member_id") == "M30"
                && str(finalWork["handoff"], "current_assignment_id") == "A30"
                && str(finalWork["handoff"], "current_node_id") == w19NodeId
                && str(finalWork["handoff"], "owner_member_id") == "M1"
                && str(finalWork["handoff"], "owner_assignment_id") == "A1"
                && str(finalWork["handoff"]["todo"], "status") == "completed",
            "w19.final", "unexpected final W19 adoption/handoff state");
    std::map<std::string, std::string> finalMemberTotals;
    for (const auto& member : finalWork["ledger"]["members"].GetArray())
        finalMemberTotals[str(member, "member_id")] = std::to_string(i64(member, "known_total"));
    require(finalMemberTotals["M4"] == "700" && finalMemberTotals["M8"] == "500"
                && finalMemberTotals["M30"] == "400",
            "w19.final", "member ledger totals mismatch");
    bool decisionReferencesM4 = false, decisionReferencesSub = false, decisionHasM8 = false;
    for (const auto& decision : finalWork["decisions"].GetArray()) {
        if (str(decision, "decision_id") != "D-W19-R6")
            continue;
        for (const auto& id : decision["contributions"].GetArray()) {
            const std::string text = stringify(id);
            const std::string cid = std::string(id.GetString(), id.GetStringLength());
            if (cid == w19M4.id) decisionReferencesM4 = true;
            if (cid == w19Sub.id) decisionReferencesSub = true;
            if (cid == w19OldM8.id) decisionHasM8 = true;
            (void)text;
        }
    }
    require(decisionReferencesM4 && decisionReferencesSub && !decisionHasM8,
            "w19.final", "effective decision must reference M4 and substitute only");
    const ContributionRef finalM4 = findContribution(finalWork, "rev_m4", 1);
    const ContributionRef finalM8 = findContribution(finalWork, "rev_m8", 1);
    const ContributionRef finalSub = findContribution(finalWork, w19NodeId, 1);
    require(finalM4.uri == w19M4.uri && finalM4.sha == w19M4.sha
                && finalM8.uri == w19OldM8.uri && finalM8.sha == w19OldM8.sha
                && finalSub.uri == w19Sub.uri && finalSub.sha == w19Sub.sha,
            "w19.final", "historical/sealed contribution changed");
    const auto finalVerdict = parse(rawField(finalWork["adoptions"][0], "verdict"), "w19.verdict");
    require(str(finalVerdict, "action") == "remove_tag" && i64(finalVerdict, "ratio") == 8,
            "w19.verdict", "final verdict mismatch");
    const auto finalInitial = parse(rawField(finalVerdict, "initial"), "w19.initial");
    require(i64(finalInitial, "ratio") == 25, "w19.verdict", "C1 ratio mismatch");

    std::string oldIntentId;
    for (const auto& intent : finalWork["intents"].GetArray()) {
        for (const auto& node : intent["nodes"].GetArray()) {
            if (str(node, "node_id") == "rev_m8")
                oldIntentId = str(intent, "intent_id");
        }
    }
    require(!oldIntentId.empty(), "w19.late", "old W19 intent not found");
    const std::string w19LateSyncText = app.syncIntent(
        oldIntentId, env.host(), env.port(), tMain + 700);
    const auto w19LateSync = parse(w19LateSyncText, "w19.late_sync");
    require(boolean(w19LateSync, "ok"), "w19.late_sync", w19LateSyncText);
    const std::string w19OldDecisionText = adoptWork(
        app, "REQ-W19-OLD3", "M1", "A1", "W19", 1, "D-W19",
        tMain + 710, "w19.old_decision_after");
    const auto w19OldDecision = parse(w19OldDecisionText, "w19.old_decision_after");
    require(!boolean(w19OldDecision, "effective")
                && str(w19OldDecision, "reason") == "already_adopted",
            "w19.old_decision_after", w19OldDecisionText);
    const std::string w19AdoptReplay = app.adopt(
        "REQ-W19-R6", "M1", "A1", "W19", 1, "D-W19-R6", tMain + 720);
    require(w19AdoptReplay == w19AdoptText, "w19.adopt_replay",
            "replayed effective adoption must return original result");
    auto w19AfterLate = workJson(app, "W19", "w19.after_late");
    require(i64(w19AfterLate["work"]["ledger"], "flow_count") == 2
                && i64(w19AfterLate["work"]["ledger"], "attempt_count") == 3
                && i64(w19AfterLate["work"]["ledger"], "known_total") == 1600
                && w19AfterLate["work"]["adoptions"].Size() == 1
                && str(w19AfterLate["work"], "adopted_decision_id") == "D-W19-R6"
                && str(w19AfterLate["work"]["handoff"], "status") == "fulfilled",
            "w19.after_late", "late old result/retry altered final decision");
    require(findContribution(w19AfterLate["work"], "rev_m4", 1).uri == finalM4.uri
                && findContribution(w19AfterLate["work"], "rev_m8", 1).uri == finalM8.uri
                && findContribution(w19AfterLate["work"], w19NodeId, 1).uri == finalSub.uri,
            "w19.after_late", "late sync replaced sealed artifacts");
    const auto incomplete = parse(app.listIncomplete(), "w19.incomplete");
    bool w19StillPending = false;
    for (const auto& item : incomplete["works"].GetArray()) {
        if (str(item, "work_id") == "W19")
            w19StillPending = true;
    }
    require(!w19StillPending, "w19.incomplete", "adopted W19 still listed incomplete");

    std::string evidence = "{\"ok\":true,\"scenario\":\"handoff\",\"w19\":{"
        "\"rejection\":" + w19Rejection + ","
        "\"open\":" + w19OpenText + ","
        "\"evaluation\":" + w19EvalText + ","
        "\"invitation\":" + w19InviteText + ","
        "\"notify_repeat_equal\":true,"
        "\"old_retry\":" + w19OldRetryText + ","
        "\"accept\":" + w19AcceptText + ","
        "\"accept_replay_equal\":" + std::string(w19AcceptReplay == w19AcceptText ? "true" : "false") + ","
        "\"accept_conflict\":" + w19AcceptConflict + ","
        "\"second_accept\":" + w19SecondAccept + ","
        "\"node_id\":" + q(w19NodeId) + ","
        "\"obligation_id\":" + q(w19ObligationId) + ","
        "\"after_accept_work\":" + stringify(w19AcceptedWork["work"]) + ","
        "\"child_recovery_1\":" + w19Child1 + ","
        "\"child_recovery_2\":" + w19Child2 + ","
        "\"seal\":" + w19SealText + ","
        "\"adoption\":" + w19AdoptText + ","
        "\"late_old_flow_sync\":" + w19LateSyncText + ","
        "\"old_decision_after_adoption\":" + w19OldDecisionText + ","
        "\"replay_adoption_equal\":" + std::string(w19AdoptReplay == w19AdoptText ? "true" : "false") + ","
        "\"final_work\":" + stringify(w19Final["work"]) +
        "},\"controls\":{";
    evidence += "\"no_revocation\":{\"adoption\":" + norevAdopt + ",\"work\":" + stringify(norev["work"]) + "},";
    evidence += "\"no_candidate\":{\"rejection\":" + nocandReject + ",\"open\":" + stringify(nocandOpen)
        + ",\"evaluation\":" + stringify(nocandEval) + ",\"invite_attempt\":" + stringify(nocandInvite)
        + ",\"work\":" + stringify(nocand["work"]) + "},";
    evidence += "\"decline_next\":{\"rejection\":" + rejectReject + ",\"open\":" + stringify(rejectOpen)
        + ",\"evaluation\":" + stringify(rejectEval) + ",\"invite\":" + stringify(rejectInvite1)
        + ",\"decline\":" + stringify(declined) + ",\"invite_next\":" + stringify(rejectInvite2)
        + ",\"execute\":" + rejectRun + ",\"final\":" + rejectFinal + "},";
    evidence += "\"expiry_boundary\":{\"rejection\":" + expireReject + ",\"open\":" + stringify(expireOpen)
        + ",\"invite\":" + stringify(expireInvite1) + ",\"expired_accept\":" + stringify(expiredAccept)
        + ",\"invite_next\":" + stringify(expireInvite2) + ",\"execute\":" + expireRun
        + ",\"final\":" + expireFinal + ",\"work\":" + stringify(expireWork["work"]) + "},";
    evidence += "\"qualification_change\":{\"rejection\":" + qualifyReject + ",\"open\":" + stringify(qualOpen)
        + ",\"before\":" + stringify(qualBefore) + ",\"after\":" + stringify(qualAfter)
        + ",\"invite\":" + stringify(qualInvite) + ",\"execute\":" + qualifyRun
        + ",\"final\":" + qualifyFinal + ",\"work\":" + stringify(qualifyWork["work"]) + "},";
    evidence += "\"disagreement\":{\"rejection\":" + disReject + ",\"open\":" + stringify(disOpen)
        + ",\"execute\":" + disRun + ",\"original_judgment\":" + disM4.judgment
        + ",\"substitute_judgment\":" + disSub.judgment + ",\"seal\":" + disSealText
        + ",\"seal_again\":" + disAgainText + ",\"adoption_attempt\":" + disAdoptText
        + ",\"work\":" + stringify(disFinal["work"]) + "},";
    evidence += "\"input_change\":{\"work_id\":\"H-CORR\",\"v1_judgment\":" + corrV1.judgment
        + ",\"v2_judgment\":" + corrV2.judgment + ",\"seal\":" + corrSeal
        + ",\"adoption\":" + corrAdopt
        + ",\"v2_work\":" + stringify(corrV2Work["work"]) + "},";
    evidence += "\"responses_exhausted\":{\"rejection\":" + exhaustReject
        + ",\"open\":" + stringify(exhaustOpen) + ",\"decline\":" + stringify(exhaustDecline)
        + ",\"expired_accept\":" + stringify(exhaustExpired) + ",\"evaluation\":" + stringify(exhaustEval)
        + ",\"work\":" + stringify(exhaustWork["work"]) + "},";
    evidence += "\"substitute_revoked\":{\"rejection\":" + subrevReject + ",\"open\":" + stringify(subrevOpen)
        + ",\"invite\":" + stringify(subrevInvite) + ",\"execute\":" + subrevRun
        + ",\"seal_attempt\":" + subrevSealText + ",\"adoption_attempt\":" + subrevAdoptText
        + ",\"prepare_attempt\":" + stringify(subrevPrepare)
        + ",\"work\":" + stringify(subrevFinal["work"]) + "}";
    evidence += "}}";
    (void)w19Pre;
    (void)w19Pending;
    (void)w19AfterChild2;
    (void)w19AcceptReplay;
    return evidence;
}

} // namespace detail
} // namespace continuity
