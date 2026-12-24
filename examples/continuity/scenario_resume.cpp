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

std::string runW17(ContinuityEnv& env, AppStore& app, int64_t now);

namespace {

std::string runChildRecover(const std::string& selfPath,
                            const std::string& root,
                            const std::string& host, std::uint16_t port,
                            const std::string& intentId)
{
    require(!selfPath.empty(), "resume.child", "self executable path missing");
    int fds[2];
    require(::pipe(fds) == 0, "resume.child", std::strerror(errno));
    const pid_t pid = ::fork();
    require(pid >= 0, "resume.child", std::strerror(errno));
    if (pid == 0) {
        ::close(fds[0]);
        if (::dup2(fds[1], STDOUT_FILENO) < 0)
            ::_exit(127);
        ::close(fds[1]);
        const std::string portArg = std::to_string(port);
        ::execl(selfPath.c_str(), selfPath.c_str(), "--internal-phase",
                "recover", "--root", root.c_str(), "--host", host.c_str(),
                "--port", portArg.c_str(), "--intent", intentId.c_str(), "--json",
                static_cast<char*>(nullptr));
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
    require(::waitpid(pid, &status, 0) == pid, "resume.child", "waitpid failed");
    require(WIFEXITED(status) && WEXITSTATUS(status) == 0, "resume.child",
            "child exited abnormally: " + output);
    return output;
}

} // namespace

std::string runResume(ContinuityEnv& env, AppStore& app, const std::string& selfPath,
                      int64_t baseNow)
{
    const int64_t now = baseNow + 100000;
    auto existing = parse(app.queryWork("W17"), "resume.w17_query");
    if (!boolean(existing, "ok")) {
        runW17(env, app, baseNow);
    }

    auto oldBefore = workJson(app, "W17", "resume.w17_before");
    std::vector<std::string> oldRunners;
    for (const auto& member : oldBefore["work"]["ledger"]["members"].GetArray())
        oldRunners.push_back(str(member, "runner_ids"));

    env.stopRunner();
    env.startRunner("runner-s4");

    const std::string fixture =
        "{\"task\":\"followup\",\"work\":\"W18\",\"base\":100,\"current\":125,"
        "\"correction\":108,\"threshold\":20,\"evidence\":[\"E1\",\"E2\",\"E3\"]}";
    require(boolean(parse(app.createWork("W18", "followup", "W18 follow-up",
                                         "M1", "A1", fixture, now),
                          "resume.create_w18"), "ok"), "resume.create_w18");
    require(boolean(parse(app.addWorkNode({"W18", "followup", "executor", "M4", "A7", "S4", true}),
                          "resume.node"), "ok"), "resume.node");

    const auto prepared = parse(app.prepareIntent(
        "W18", 1, "S4", {"followup"}, "W18-S4-followup", now + 100, nullptr,
        "M4", "A7"), "resume.prepare");
    require(boolean(prepared, "ok"), "resume.prepare", stringify(prepared));
    const std::string intentId = str(prepared, "intent_id");
    require(!intentId.empty(), "resume.prepare", "missing intent id");

    const auto submitted = parse(app.submitIntent(
        intentId, env.host(), env.port(), now + 200, false), "resume.submit");
    require(boolean(submitted, "ok"), "resume.submit", stringify(submitted));
    require(boolean(submitted, "controller_accepted"), "resume.submit",
            "controller did not accept flow");
    require(!boolean(submitted, "persisted"), "resume.submit",
            "crash simulation must not persist flow id");
    require(str(submitted, "flow_id").empty(), "resume.submit",
            "crash simulation exposed flow id");
    auto beforeRecover = workJson(app, "W18", "resume.before_recover");
    require(str(beforeRecover["work"]["intents"][0], "flow_id").empty(), "resume.before_recover",
            "flow id should be unknown before recovery");

    const std::string childOutput = runChildRecover(
        selfPath, env.root(), env.host(), env.port(), intentId);
    const auto child = parse(childOutput, "resume.child_output");
    require(boolean(child, "ok"), "resume.child_output", childOutput);
    require(str(child, "process") == "new-os-process", "resume.child_output",
            "child process marker missing");
    require(boolean(child["recover"], "recovered_by_lookup"), "resume.child_output",
            "expected lookup recovery: " + stringify(child["recover"]));
    require(boolean(child["recover"], "query_first"), "resume.child_output",
            "expected query-first recovery");
    const std::string recoveredFlowId = str(child["recover"], "flow_id");
    require(!recoveredFlowId.empty(), "resume.child_output", "missing flow id");

    auto afterRecover = workJson(app, "W18", "resume.after_recover");
    const auto& w18 = afterRecover["work"];
    require(str(w18["intents"][0], "flow_id") == recoveredFlowId,
            "resume.after_recover", "flow id not persisted by child process");
    require(i64(w18["intents"][0], "recoveries") >= 1, "resume.after_recover",
            "recovery count not recorded");
    require(w18["contributions"].Size() == 1, "resume.after_recover",
            "expected one contribution");
    require(i64(w18, "adopted_version") == 0, "resume.after_recover",
            "W18 should not be adopted yet");
    std::string attemptRunner, attemptConfig, attemptMember, attemptAssignment;
    std::string attemptModel;
    int64_t attemptTotal = 0;
    for (const auto& attempt : w18["ledger"]["attempts"].GetArray()) {
        if (str(attempt, "node_id") != "followup")
            continue;
        attemptRunner = str(attempt, "runner_id");
        attemptConfig = str(attempt, "config_id");
        attemptMember = str(attempt, "member_id");
        attemptAssignment = str(attempt, "assignment_id");
        attemptModel = str(attempt, "model");
        attemptTotal = i64(attempt, "usage_total");
        require(boolean(attempt, "usage_known"), "resume.after_recover",
                "S4 attempt usage missing");
    }
    require(attemptRunner == "runner-s4", "resume.after_recover",
            "expected new runner runner-s4, got " + attemptRunner);
    require(attemptConfig == "S4", "resume.after_recover", "wrong config");
    require(attemptMember == "M4" && attemptAssignment == "A7",
            "resume.after_recover", "identity/assignment continuity broken");
    require(attemptModel == "sim-model-s4", "resume.after_recover",
            "wrong S4 model");
    require(attemptTotal == 300, "resume.after_recover", "expected usage 300");

    const std::string sealed = sealWork(app, "W18", 1, "D-W18", "M1", "A1",
                                        now + 5000, "resume.seal");
    const std::string adopted = adoptWork(app, "REQ-W18", "M1", "A1", "W18",
                                          1, "D-W18", now + 5100, "resume.adopt");
    require(boolean(parse(adopted, "resume.adopt"), "effective"), "resume.adopt",
            "W18 adoption failed: " + adopted);

    const auto copy = parse(app.copyConfig("S4", "S4-copy", now + 5200),
                            "resume.copy_config");
    require(boolean(copy, "ok"), "resume.copy_config", stringify(copy));

    const auto deniedImpersonate = parse(app.prepareIntent(
        "W18", 1, "S4", {"followup"}, "W18-M9-impersonate", now + 5300,
        nullptr, "M9", "A9C"), "resume.denied_impersonate");
    require(!boolean(deniedImpersonate, "ok"), "resume.denied_impersonate",
            "M9 should not be able to act as M4");
    require(str(deniedImpersonate, "reason") == "identity_or_assignment_mismatch"
                || str(deniedImpersonate, "reason") == "work_already_adopted",
            "resume.denied_impersonate",
            "wrong denial reason: " + stringify(deniedImpersonate));

    require(boolean(parse(app.createWork(
        "W18C", "followup-copy", "W18 config copy check", "M1", "A1",
        fixture, now + 5400), "resume.create_w18c"), "ok"), "resume.create_w18c");
    require(boolean(parse(app.addWorkNode({"W18C", "copy_node", "executor", "M4", "A7", "S4-copy", true}),
                          "resume.copy_node"), "ok"), "resume.copy_node");
    const auto deniedCopy = parse(app.prepareIntent(
        "W18C", 1, "S4-copy", {"copy_node"}, "W18C-M9-copy", now + 5500,
        nullptr, "M9", "A9C"), "resume.denied_copy");
    require(!boolean(deniedCopy, "ok"), "resume.denied_copy",
            "config copy should not grant M9 M4's assignment authority");
    require(str(deniedCopy, "reason") == "identity_or_assignment_mismatch",
            "resume.denied_copy", "wrong denial reason: " + stringify(deniedCopy));
    auto w18cAfter = workJson(app, "W18C", "resume.w18c_after");
    require(w18cAfter["work"]["intents"].Empty(), "resume.denied_copy",
            "denied copy attempt must not create an intent");
    auto w18After = workJson(app, "W18", "resume.w18_after");
    require(w18After["work"]["intents"].Size() == 1, "resume.denied_impersonate",
            "denied impersonation must not create an intent");

    auto oldAfter = workJson(app, "W17", "resume.w17_after");
    std::vector<std::string> newRunners;
    for (const auto& member : oldAfter["work"]["ledger"]["members"].GetArray())
        newRunners.push_back(str(member, "runner_ids"));
    require(oldRunners == newRunners, "resume.old_runner",
            "W17 old runner/config history changed");

    return "{"
        "\"ok\":true,"
        "\"scenario\":\"resume\","
        "\"intent_id\":" + q(intentId) + ","
        "\"flow_id\":" + q(recoveredFlowId) + ","
        "\"child_process\":" + childOutput + ","
        "\"attempt\":{"
            "\"runner_id\":" + q(attemptRunner) + ","
            "\"config_id\":" + q(attemptConfig) + ","
            "\"member_id\":" + q(attemptMember) + ","
            "\"assignment_id\":" + q(attemptAssignment) + ","
            "\"model\":" + q(attemptModel) + ","
            "\"usage_total\":" + std::to_string(attemptTotal) +
        "},"
        "\"sealed\":" + sealed + ","
        "\"adoption\":" + adopted + ","
        "\"config_copy\":" + stringify(copy) + ","
        "\"denied_impersonation\":" + stringify(deniedImpersonate) + ","
        "\"denied_config_copy\":" + stringify(deniedCopy) + ","
        "\"old_runner_history\":" + stringify(oldAfter["work"]["ledger"]) +
        "}";
}

} // namespace detail
} // namespace continuity
