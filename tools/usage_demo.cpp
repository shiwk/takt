#include "usage_scenarios.hpp"

#include <iostream>
#include <string>

int main(int argc, char** argv)
{
    std::string scenario = "e01";
    std::string rootDir;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--scenario" && i + 1 < argc) {
            scenario = argv[++i];
        } else if (arg == "--root" && i + 1 < argc) {
            rootDir = argv[++i];
        } else if (arg == "--help" || arg == "-h") {
            std::cout << "usage: takt_usage_demo [--scenario e01|e02] [--root dir]\n";
            return 0;
        } else {
            std::cerr << "unknown argument: " << arg << "\n";
            return 2;
        }
    }
    const auto result = takt::usage_demo::runUsageScenario(scenario, rootDir);
    std::cout << result.detailJson << "\n";
    if (!result.ok)
        std::cerr << "usage scenario failed: " << result.error << "\n";
    return result.ok ? 0 : 1;
}
