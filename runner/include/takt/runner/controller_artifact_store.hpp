#pragma once

#include "capsule/artifact.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace takt::runner {

// Stores Capsule artifacts through the controller's artifact API. The
// controller owns durable storage; runners and agents never receive object
// store credentials.
class ControllerArtifactStore final : public capsule::sdk::ArtifactStore {
public:
    ControllerArtifactStore(std::string host, std::uint16_t port, int timeoutMs = 10000);

    bool put(const capsule::sdk::Artifact& artifact) override;
    bool put(const capsule::sdk::Artifact& artifact, int timeoutMs) override;
    bool get(const std::string& key, capsule::sdk::Artifact& out) const override;
    bool exists(const std::string& key) const override;
    bool remove(const std::string& key) override;
    std::vector<std::string> list(const std::string& prefix = "") const override;

private:
    static bool validKey(const std::string& key);
    std::string pathFor(const std::string& key) const;

    std::string host_;
    std::uint16_t port_;
    int timeoutMs_;
};

} // namespace takt::runner