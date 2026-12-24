#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

#include "app_store.hpp"
#include "continuity_harness.hpp"
#include "scenario_support.hpp"

namespace {

std::string errorJson(const std::string& error)
{
    return "{\"ok\":false,\"error\":" + continuity::detail::q(error) + "}";
}

bool jsonOk(const std::string& json)
{
    try {
        const auto doc = continuity::detail::parse(json, "output");
        return continuity::detail::boolean(doc, "ok");
    } catch (...) {
        return false;
    }
}

} // namespace

int main(int argc, char** argv)
{
    bool queryMode = false;
    bool list = false;
    bool json = false;
    std::string root;
    std::string scenario = "all";
    std::string work;
    std::string internalPhase;
    std::string host = "127.0.0.1";
    unsigned port = 0;
    std::string intent;
    std::string handoff;
    int64_t nowMs = 0;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto value = [&](const std::string& name) -> std::string {
            if (i + 1 >= argc)
                throw std::invalid_argument("missing value for " + name);
            return argv[++i];
        };
        try {
            if (arg == "query") {
                queryMode = true;
            } else if (arg == "--root") {
                root = value(arg);
            } else if (arg == "--scenario") {
                scenario = value(arg);
            } else if (arg == "--work") {
                work = value(arg);
            } else if (arg == "--json") {
                json = true;
            } else if (arg == "--list") {
                list = true;
            } else if (arg == "--internal-phase") {
                internalPhase = value(arg);
            } else if (arg == "--host") {
                host = value(arg);
            } else if (arg == "--port") {
                port = static_cast<unsigned>(std::stoul(value(arg)));
            } else if (arg == "--intent") {
                intent = value(arg);
            } else if (arg == "--handoff") {
                handoff = value(arg);
            } else if (arg == "--now") {
                nowMs = std::stoll(value(arg));
            } else {
                std::cerr << errorJson("unknown argument: " + arg) << "\n";
                return 2;
            }
        } catch (const std::exception& error) {
            std::cerr << errorJson(error.what()) << "\n";
            return 2;
        }
    }
    (void)json;

    if (!internalPhase.empty()) {
        if (internalPhase == "recover") {
            if (root.empty() || intent.empty() || port == 0) {
                std::cout << errorJson("internal recover requires root/port/intent") << "\n";
                return 2;
            }
            const std::string result = continuity::runRecoverPhase(
                root, host, static_cast<std::uint16_t>(port), intent);
            std::cout << result << "\n";
            return jsonOk(result) ? 0 : 1;
        }
        if (internalPhase == "handoff-recover") {
            if (root.empty() || handoff.empty() || port == 0) {
                std::cout << errorJson("internal handoff-recover requires root/port/handoff") << "\n";
                return 2;
            }
            continuity::AppStore app(root + "/app.sqlite");
            if (!app.ok()) {
                std::cout << errorJson("cannot open application database") << "\n";
                return 1;
            }
            const std::string result = app.recoverHandoff(
                handoff, host, static_cast<std::uint16_t>(port), nowMs);
            std::cout << result << "\n";
            return jsonOk(result) ? 0 : 1;
        }
        std::cout << errorJson("unknown internal phase") << "\n";
        return 2;
    }

    if (queryMode) {
        if (root.empty()) {
            std::cout << errorJson("query requires --root") << "\n";
            return 2;
        }
        if (!std::filesystem::exists(root + "/app.sqlite")) {
            std::cout << errorJson("no application database in root") << "\n";
            return 1;
        }
        continuity::AppStore app(root + "/app.sqlite", true);
        if (!app.ok()) {
            std::cout << errorJson("cannot open application database read-only") << "\n";
            return 1;
        }
        std::string result;
        if (list) {
            result = app.listIncomplete();
        } else if (!work.empty()) {
            result = app.queryWork(work);
        } else {
            std::cout << errorJson("query requires --work <id> or --list") << "\n";
            return 2;
        }
        std::cout << result << "\n";
        return jsonOk(result) ? 0 : 1;
    }

    if (root.empty()) {
        std::cout << errorJson("--root is required") << "\n";
        return 2;
    }
    std::error_code fsError;
    if (std::filesystem::exists(root, fsError)) {
        std::cout << errorJson("refusing existing root directory: " + root) << "\n";
        return 1;
    }
    const std::filesystem::path rootPath(root);
    if (rootPath.has_parent_path()) {
        std::filesystem::create_directories(rootPath.parent_path(), fsError);
        if (fsError) {
            std::cout << errorJson("cannot create root parent: " + fsError.message()) << "\n";
            return 1;
        }
    }
    if (!std::filesystem::create_directory(rootPath, fsError) || fsError) {
        std::cout << errorJson("cannot claim new root exclusively: " + fsError.message()) << "\n";
        return 1;
    }

    try {
        std::string selfPath = argv[0] ? std::filesystem::absolute(argv[0]).string() : "";
        continuity::AppStore app(root + "/app.sqlite");
        if (!app.ok())
            throw std::runtime_error("cannot open application database");
        continuity::seedBase(app, 1'700'000'000'000LL);

        continuity::ContinuityEnv env(root);
        env.startController();
        env.startRunner("runner-w17");
        const std::string result = continuity::runScenario(
            scenario, env, app, selfPath);
        std::cout << result << "\n";
        return jsonOk(result) ? 0 : 1;
    } catch (const std::exception& error) {
        std::cout << errorJson(error.what()) << "\n";
        return 1;
    }
}
