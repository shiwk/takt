#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "takt/agent/policy.hpp"

namespace takt::agent {

// An agent is a configuration, not a process. The same AgentSpec can be
// executed by any runner that advertises a matching runtime; the controller
// never assumes the agent lives on a particular machine.
struct AgentSpec {
    std::string id;
    std::string runtime;
    std::string model;
    std::string promptRef;
    Policy policy;
};

class AgentRegistry {
public:
    void add(const AgentSpec& spec);
    std::optional<AgentSpec> get(const std::string& id) const;
    std::vector<AgentSpec> list() const;

private:
    mutable std::mutex mutex_;
    std::map<std::string, AgentSpec> specs_;
};

} // namespace takt::agent