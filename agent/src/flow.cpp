#include "ordo/agent/flow.hpp"

#include <algorithm>
#include <map>
#include <queue>
#include <set>

namespace ordo::agent {

ValidationResult validateFlow(const FlowSpec& spec, const AgentRegistry& registry)
{
    if (spec.nodes.empty())
        return {false, "flow must contain at least one node"};
    if (spec.maxConcurrency < 0)
        return {false, "flow maxConcurrency must be zero or positive"};

    std::set<std::string> ids;
    std::map<std::string, std::size_t> indexById;
    for (std::size_t i = 0; i < spec.nodes.size(); ++i) {
        const FlowNode& node = spec.nodes[i];
        if (node.id.empty())
            return {false, "node id must not be empty"};
        if (!ids.insert(node.id).second)
            return {false, "duplicate node id: " + node.id};
        if (node.agentId.empty())
            return {false, "node '" + node.id + "' has no agent id"};
        if (node.maxAttempts < 0)
            return {false, "node '" + node.id + "' has a negative maxAttempts"};
        if (!registry.get(node.agentId))
            return {false, "node '" + node.id + "' references unknown agent '" + node.agentId + "'"};
        indexById[node.id] = i;
    }

    std::vector<int> indegree(spec.nodes.size(), 0);
    std::vector<std::vector<std::size_t>> edges(spec.nodes.size());

    for (std::size_t i = 0; i < spec.nodes.size(); ++i) {
        const FlowNode& node = spec.nodes[i];
        std::set<std::string> seen;
        for (const std::string& dependency : node.dependsOn) {
            if (!seen.insert(dependency).second)
                return {false, "node '" + node.id + "' lists dependency '" + dependency + "' twice"};
            const auto it = indexById.find(dependency);
            if (it == indexById.end())
                return {false, "node '" + node.id + "' depends on unknown node '" + dependency + "'"};
            if (dependency == node.id)
                return {false, "node '" + node.id + "' depends on itself"};
            edges[it->second].push_back(i);
            ++indegree[i];
        }
    }

    // Kahn's algorithm. A non-empty remainder means at least one cycle.
    std::queue<std::size_t> ready;
    for (std::size_t i = 0; i < indegree.size(); ++i) {
        if (indegree[i] == 0)
            ready.push(i);
    }

    std::size_t visited = 0;
    while (!ready.empty()) {
        const std::size_t current = ready.front();
        ready.pop();
        ++visited;
        for (const std::size_t next : edges[current]) {
            if (--indegree[next] == 0)
                ready.push(next);
        }
    }

    if (visited != spec.nodes.size())
        return {false, "flow contains a dependency cycle"};

    return {};
}

} // namespace ordo::agent