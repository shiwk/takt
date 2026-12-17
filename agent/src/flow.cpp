#include "takt/agent/flow.hpp"

#include <algorithm>
#include <map>
#include <queue>
#include <set>

namespace takt::agent {

std::string outputArtifactSegment(const std::string& name)
{
    std::string safe;
    safe.reserve(name.size());
    for (unsigned char c : name) {
        const bool allowed = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
            || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.';
        safe.push_back(allowed ? static_cast<char>(c) : '_');
    }
    return safe;
}

bool validateOutputNames(const std::vector<std::string>& names,
                         std::string& error)
{
    std::set<std::string> seenNames;
    std::map<std::string, std::string> seenSegments;
    for (const std::string& name : names) {
        if (name.empty()) {
            error = "has an empty output name";
            return false;
        }
        if (name == "." || name == "..") {
            error = "declares invalid output name '" + name + "'";
            return false;
        }
        for (unsigned char c : name) {
            if (c == '/' || c == '\\' || c < 0x20 || c == 0x7f) {
                error = "declares invalid output name '" + name + "'";
                return false;
            }
        }
        if (!seenNames.insert(name).second) {
            error = "declares duplicate output '" + name + "'";
            return false;
        }
        const std::string segment = outputArtifactSegment(name);
        if (segment.empty() || segment == "." || segment == "..") {
            error = "declares invalid output name '" + name + "'";
            return false;
        }
        const auto inserted = seenSegments.emplace(segment, name);
        if (!inserted.second && inserted.first->second != name) {
            error = "output names '" + inserted.first->second + "' and '"
                + name + "' collide on artifact key '" + segment + "'";
            return false;
        }
    }
    return true;
}

ValidationResult validateFlow(const FlowSpec& spec, const AgentRegistry& registry)
{
    if (spec.nodes.empty())
        return {false, "flow must contain at least one node"};
    if (spec.maxConcurrency < 0)
        return {false, "flow maxConcurrency must be zero or positive"};

    std::set<std::string> ids;
    std::map<std::string, std::size_t> indexById;
    std::map<std::string, std::set<std::string>> outputsById;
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
        std::string outputError;
        if (!validateOutputNames(node.outputs, outputError))
            return {false, "node '" + node.id + "' " + outputError};
        for (const std::string& output : node.outputs)
            outputsById[node.id].insert(output);
        if (!registry.get(node.agentId))
            return {false, "node '" + node.id + "' references unknown agent '" + node.agentId + "'"};
        indexById[node.id] = i;
    }

    std::vector<int> indegree(spec.nodes.size(), 0);
    std::vector<std::vector<std::size_t>> edges(spec.nodes.size());

    for (std::size_t i = 0; i < spec.nodes.size(); ++i) {
        const FlowNode& node = spec.nodes[i];
        if (!node.inputUri.empty() && node.inputs.count("input"))
            return {false, "node '" + node.id
                + "' sets both input_uri and inputs.input"};
        std::set<std::string> seen;
        for (const auto& input : node.inputs) {
            if (input.first.empty())
                return {false, "node '" + node.id + "' has an empty input name"};
            const bool hasUri = !input.second.uri.empty();
            const bool hasRef = !input.second.fromNode.empty()
                || !input.second.output.empty();
            if (hasUri == hasRef)
                return {false, "node '" + node.id + "' input '" + input.first
                    + "' must set exactly one of uri or from_node/output"};
            if (!hasRef)
                continue;
            if (input.second.fromNode.empty() || input.second.output.empty())
                return {false, "node '" + node.id + "' input '" + input.first
                    + "' needs both from_node and output"};
            if (std::find(node.dependsOn.begin(), node.dependsOn.end(),
                          input.second.fromNode) == node.dependsOn.end())
                return {false, "node '" + node.id + "' input '" + input.first
                    + "' references a non-dependency '" + input.second.fromNode + "'"};
            if (!outputsById[input.second.fromNode].count(input.second.output))
                return {false, "node '" + node.id + "' input '" + input.first
                    + "' references unknown output '" + input.second.fromNode
                    + "." + input.second.output + "'"};
        }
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

    for (const auto& output : spec.outputs) {
        if (output.first.empty())
            return {false, "flow has an empty output name"};
        if (output.second.fromNode.empty() || output.second.output.empty())
            return {false, "flow output '" + output.first
                + "' needs from_node and output"};
        if (!ids.count(output.second.fromNode))
            return {false, "flow output '" + output.first
                + "' references unknown node '" + output.second.fromNode + "'"};
        if (!outputsById[output.second.fromNode].count(output.second.output))
            return {false, "flow output '" + output.first
                + "' references unknown node output '" + output.second.fromNode
                + "." + output.second.output + "'"};
    }

    return {};
}

} // namespace takt::agent