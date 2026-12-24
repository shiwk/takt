#include "continuity_harness.hpp"

#include <stdexcept>
#include <string>

#include "app_store.hpp"
#include "scenario_support.hpp"

namespace continuity {
namespace detail {

std::string runW17(ContinuityEnv& env, AppStore& app, int64_t baseNow);
std::string runResume(ContinuityEnv& env, AppStore& app, const std::string& selfPath,
                      int64_t baseNow);
std::string runDependency(ContinuityEnv& env, AppStore& app, int64_t baseNow);
std::string runMatrix(ContinuityEnv& env, AppStore& app, int64_t baseNow);
std::string runRevocation(ContinuityEnv& env, AppStore& app, int64_t baseNow);
std::string runHandoff(ContinuityEnv& env, AppStore& app, const std::string& selfPath);

std::string runScenarioImpl(const std::string& scenario, ContinuityEnv& env,
                            AppStore& app, const std::string& selfPath)
{
    const int64_t baseNow = 1'700'000'000'000LL;
    if (scenario == "w17")
        return runW17(env, app, baseNow);
    if (scenario == "resume")
        return runResume(env, app, selfPath, baseNow);
    if (scenario == "dependency")
        return runDependency(env, app, baseNow);
    if (scenario == "matrix")
        return runMatrix(env, app, baseNow);
    if (scenario == "revocation")
        return runRevocation(env, app, baseNow);
    if (scenario == "handoff")
        return runHandoff(env, app, selfPath);
    throw std::invalid_argument("unknown scenario: " + scenario);
}

} // namespace detail

std::string runScenario(const std::string& scenario, ContinuityEnv& env,
                        AppStore& app, const std::string& selfPath)
{
    if (scenario == "all")
        return runAllScenarios(env, app, selfPath);
    return detail::runScenarioImpl(scenario, env, app, selfPath);
}

} // namespace continuity
