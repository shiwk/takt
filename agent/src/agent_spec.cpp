#include "ordo/agent/agent_spec.hpp"

#include <stdexcept>

namespace ordo::agent {

void AgentRegistry::add(const AgentSpec& spec)
{
    if (spec.id.empty())
        throw std::invalid_argument("agent id must not be empty");

    std::lock_guard<std::mutex> lock(mutex_);
    specs_[spec.id] = spec;
}

std::optional<AgentSpec> AgentRegistry::get(const std::string& id) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = specs_.find(id);
    if (it == specs_.end())
        return std::nullopt;
    return it->second;
}

std::vector<AgentSpec> AgentRegistry::list() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<AgentSpec> result;
    result.reserve(specs_.size());
    for (const auto& entry : specs_)
        result.push_back(entry.second);
    return result;
}

} // namespace ordo::agent