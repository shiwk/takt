#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>

#include "capsule/process_runner.hpp"
#include "capsule/sandbox.hpp"

namespace {

using namespace capsule::sdk;

bool dockerEnabled()
{
    const char* value = std::getenv("TAKT_TEST_DOCKER");
    return value && std::string(value) == "1";
}

std::string dockerImage()
{
    const char* value = std::getenv("TAKT_TEST_DOCKER_IMAGE");
    return value && *value ? value : "alpine:3.20";
}

std::string uniqueName(const std::string& suffix)
{
    return "takt-docker-" + std::to_string(static_cast<long long>(getpid()))
        + "-" + suffix;
}

ProcessSpec containerSpec(const std::string& name,
                          std::vector<std::string> command,
                          int timeoutSeconds = 20)
{
    ContainerSpec container;
    container.image = dockerImage();
    container.name = name;
    container.command = std::move(command);
    container.env_allowlist = {"PATH"};
    container.timeout_seconds = timeoutSeconds;
    return dockerProcessSpec(container);
}

void removeContainer(const std::string& name)
{
    const std::string command =
        "docker rm -f " + name + " >/dev/null 2>&1";
    (void)std::system(command.c_str());
}

bool containerExists(const std::string& name)
{
    const std::string command =
        "docker inspect " + name + " >/dev/null 2>&1";
    return std::system(command.c_str()) == 0;
}

} // namespace

TEST(DockerSandboxTest, TwoContainersEchoTheirOwnInput)
{
    if (!dockerEnabled())
        GTEST_SKIP() << "set TAKT_TEST_DOCKER=1 with a reachable Docker daemon";

    const std::string first = "{\"task\":\"first\"}";
    const std::string second = "{\"task\":\"second\"}";
    std::atomic<int> matched{0};
    std::vector<std::string> errors(2);

    auto run = [&](const std::string& name, const std::string& payload,
                   int index) {
        const ProcessOutcome outcome = runProcess(
            containerSpec(name, {"sh", "-c", "cat"}), payload,
            [] { return false; });
        if (!outcome.ok) {
            errors[index] = outcome.error.empty() ? "run failed" : outcome.error;
            return;
        }
        if (outcome.output == payload)
            ++matched;
        else
            errors[index] = "output did not match the input";
    };

    std::thread a(run, uniqueName("a"), first, 0);
    std::thread b(run, uniqueName("b"), second, 1);
    a.join();
    b.join();

    EXPECT_EQ(2, matched.load()) << errors[0] << " / " << errors[1];
}

TEST(DockerSandboxTest, CancellationStopsTheContainerRun)
{
    if (!dockerEnabled())
        GTEST_SKIP() << "set TAKT_TEST_DOCKER=1 with a reachable Docker daemon";

    const std::string name = uniqueName("cancel");
    std::atomic<bool> cancelled{false};
    std::thread killer([&cancelled] {
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        cancelled.store(true);
    });

    const auto started = std::chrono::steady_clock::now();
    const ProcessOutcome outcome = runProcess(
        containerSpec(name, {"sh", "-c", "sleep 30"}), "",
        [&cancelled] { return cancelled.load(); });
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);
    killer.join();

    EXPECT_TRUE(outcome.cancelled);
    EXPECT_LT(elapsed.count(), 5000);
    EXPECT_FALSE(containerExists(name)) << "cancelled container still exists";
    removeContainer(name);
}

TEST(DockerSandboxTest, TimeoutBoundsTheContainerRun)
{
    if (!dockerEnabled())
        GTEST_SKIP() << "set TAKT_TEST_DOCKER=1 with a reachable Docker daemon";

    const std::string name = uniqueName("timeout");
    const auto started = std::chrono::steady_clock::now();
    const ProcessOutcome outcome = runProcess(
        containerSpec(name, {"sh", "-c", "sleep 30"}, 1), "",
        [] { return false; });
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);

    EXPECT_FALSE(outcome.ok);
    EXPECT_NE(std::string::npos, outcome.error.find("timeout"));
    EXPECT_LT(elapsed.count(), 5000);
    EXPECT_FALSE(containerExists(name)) << "timed-out container still exists";
    removeContainer(name);
}
