#include "takt/runner/process_runtime.hpp"

#include <rapidjson/document.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <spawn.h>
#include <signal.h>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "takt/agent/json.hpp"

namespace takt::runner {
namespace {

class TempDir {
public:
    TempDir()
    {
        std::error_code error;
        std::string base = std::filesystem::temp_directory_path(error).string();
        if (error)
            return;
        while (base.size() > 1 && base.back() == '/')
            base.pop_back();

        std::string pattern = base + "/takt-job-XXXXXX";
        std::vector<char> buffer(pattern.begin(), pattern.end());
        buffer.push_back('\0');
        if (char* created = mkdtemp(buffer.data()))
            path_ = created;
    }

    ~TempDir()
    {
        if (!path_.empty()) {
            std::error_code ignored;
            std::filesystem::remove_all(path_, ignored);
        }
    }

    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;

    bool valid() const { return !path_.empty(); }
    std::string file(const std::string& name) const { return path_ + "/" + name; }

private:
    std::string path_;
};

bool writeAll(const std::string& path, const std::string& content)
{
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out)
        return false;
    out.write(content.data(), static_cast<std::streamsize>(content.size()));
    return static_cast<bool>(out);
}

std::string readAll(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    if (!in)
        return {};
    return std::string(
        std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

std::vector<std::string> workerEnvironment()
{
    std::vector<std::string> environment;
    for (const char* name : {"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL"}) {
        if (const char* value = std::getenv(name))
            environment.push_back(std::string(name) + "=" + value);
    }
    return environment;
}

std::string exitDescription(int status)
{
    if (WIFEXITED(status))
        return "job worker exited with code " + std::to_string(WEXITSTATUS(status));
    if (WIFSIGNALED(status))
        return "job worker killed by signal " + std::to_string(WTERMSIG(status));
    return "job worker failed";
}

// Reaps the child after a termination request. The caller is not interested in
// its exit status because the job is already being aborted.
void terminateChild(pid_t pid, int graceMs)
{
    kill(-pid, SIGTERM);

    constexpr int stepMs = 50;
    for (int waited = 0; waited < graceMs; waited += stepMs) {
        int status = 0;
        const pid_t reaped = waitpid(pid, &status, WNOHANG);
        if (reaped == pid)
            return;
        if (reaped < 0 && errno != EINTR)
            return;
        std::this_thread::sleep_for(std::chrono::milliseconds(stepMs));
    }

    kill(-pid, SIGKILL);
    int status = 0;
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {
    }
}

} // namespace

ProcessRuntime::ProcessRuntime(ProcessRuntimeConfig config)
    : config_(std::move(config))
{
    if (config_.pollMs < 1)
        config_.pollMs = 1;
    if (config_.terminateGraceMs < 0)
        config_.terminateGraceMs = 0;
}

RuntimeResult ProcessRuntime::run(const agent::TaskEnvelope& task, const AbortFn& aborted)
{
    RuntimeResult failure;
    if (config_.executable.empty()) {
        failure.error = "process runtime has no worker executable";
        return failure;
    }

    TempDir directory;
    if (!directory.valid()) {
        failure.error = "cannot create job temp directory";
        return failure;
    }

    const std::string jobFile = directory.file("task.json");
    const std::string resultFile = directory.file("result.json");
    const std::string logFile = directory.file("worker.log");

    if (!writeAll(jobFile, agent::toJson(task))) {
        failure.error = "cannot write job file";
        return failure;
    }

    std::vector<std::string> arguments = {
        config_.executable, "--job-file", jobFile, "--result-file", resultFile};
    arguments.insert(
        arguments.end(), config_.extraArgs.begin(), config_.extraArgs.end());

    std::vector<char*> argv;
    argv.reserve(arguments.size() + 1);
    for (std::string& argument : arguments)
        argv.push_back(argument.data());
    argv.push_back(nullptr);

    std::vector<std::string> environment = workerEnvironment();
    std::vector<char*> envp;
    envp.reserve(environment.size() + 1);
    for (std::string& entry : environment)
        envp.push_back(entry.data());
    envp.push_back(nullptr);

    posix_spawnattr_t attributes;
    posix_spawnattr_init(&attributes);
    posix_spawnattr_setpgroup(&attributes, 0);
    posix_spawnattr_setflags(&attributes, POSIX_SPAWN_SETPGROUP);

    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(
        &actions, STDOUT_FILENO, logFile.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    posix_spawn_file_actions_addopen(
        &actions, STDERR_FILENO, logFile.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0600);

    pid_t pid = 0;
    const int spawnResult = posix_spawn(
        &pid, config_.executable.c_str(), &actions, &attributes, argv.data(), envp.data());
    posix_spawn_file_actions_destroy(&actions);
    posix_spawnattr_destroy(&attributes);

    if (spawnResult != 0) {
        failure.error = "cannot start job worker: "
            + std::string(std::strerror(spawnResult));
        return failure;
    }

    int status = 0;
    bool reaped = false;
    bool abortedFlag = false;
    bool timedOut = false;
    const int wallSeconds = task.policy.wallSeconds;
    const auto wallDeadline = std::chrono::steady_clock::now()
        + std::chrono::seconds(wallSeconds > 0 ? wallSeconds : 0);
    for (;;) {
        const pid_t waited = waitpid(pid, &status, WNOHANG);
        if (waited == pid) {
            reaped = true;
            break;
        }
        if (waited < 0) {
            if (errno == EINTR)
                continue;
            failure.error = "cannot wait for job worker";
            break;
        }
        if (aborted()) {
            abortedFlag = true;
            terminateChild(pid, config_.terminateGraceMs);
            reaped = true;
            break;
        }
        if (wallSeconds > 0 && std::chrono::steady_clock::now() >= wallDeadline) {
            timedOut = true;
            terminateChild(pid, config_.terminateGraceMs);
            reaped = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(config_.pollMs));
    }

    if (!reaped) {
        kill(pid, SIGKILL);
        waitpid(pid, &status, 0);
    } else if (!abortedFlag && !timedOut) {
        // The harness leader exited; make sure descendants in its process
        // group cannot survive and keep writing after the result is read.
        kill(-pid, SIGKILL);
    }

    if (abortedFlag) {
        failure.error = "aborted";
        return failure;
    }
    if (timedOut) {
        failure.error = "wall clock exceeded after "
            + std::to_string(wallSeconds) + "s";
        return failure;
    }

    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        failure.error = exitDescription(status);
        return failure;
    }

    const std::string text = readAll(resultFile);
    if (text.empty()) {
        failure.error = "job worker produced no result";
        return failure;
    }

    try {
        const rapidjson::Document document = agent::parseJsonObject(text);
        RuntimeResult result;
        result.success = agent::jsonBool(document, "success", false);
        result.resultUri = agent::jsonString(document, "result_uri");
        result.error = agent::jsonString(document, "error");
        return result;
    } catch (const std::exception& error) {
        failure.error = std::string("invalid job result: ") + error.what();
        return failure;
    }
}

std::string defaultJobWorkerPath()
{
    char buffer[4096];
    const ssize_t length = readlink("/proc/self/exe", buffer, sizeof(buffer) - 1);
    if (length <= 0)
        return "takt_job_worker";

    buffer[length] = '\0';
    const std::filesystem::path executable(buffer);
    return (executable.parent_path() / "takt_job_worker").string();
}

} // namespace takt::runner