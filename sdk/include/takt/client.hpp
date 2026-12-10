#pragma once

#include <cstdint>
#include <string>

namespace takt {
namespace sdk {

struct ClientConfig {
    // Empty means the loopback address.
    std::string host;
    std::uint16_t port = 18080;
    std::string agentId = "agent";
    std::string runtime = "capsule";
    std::string model;
    std::string sandbox = "read-only";
    std::string network = "none";
    std::string tools;
    int maxTurns = 1;
    int wallSeconds = 600;
    int requestTimeoutSeconds = 10;
    int flowTimeoutSeconds = 900;
    int pollMs = 1000;
};

struct HttpResult {
    bool ok = false;
    int status = 0;
    std::string body;
    std::string error;
};

struct FlowResult {
    bool ok = false;
    std::string flowId;
    std::string status;
    std::string resultUri;
    std::string error;
};

// Blocking Takt control-plane client intended for worker threads, CLI tools
// and tests. It must not be called from an event-loop thread.
class Client {
public:
    explicit Client(ClientConfig config);
    ~Client() = default;

    HttpResult get(const std::string& path);
    HttpResult post(const std::string& path, const std::string& body);
    HttpResult putArtifact(const std::string& key, const std::string& body);
    HttpResult getArtifact(const std::string& key);

    FlowResult submit(const std::string& flowName,
                      const std::string& promptRef,
                      const std::string& idempotencyKey = "");
    FlowResult wait(const std::string& flowId);

    static std::string buildFlow(const std::string& flowName,
                                 const std::string& promptRef,
                                 const ClientConfig& config,
                                 const std::string& idempotencyKey);
    static std::string artifactKey(const std::string& resultUri);
    static std::string artifactPath(const std::string& artifactDir,
                                    const std::string& resultUri);
    static std::string extractOutput(const std::string& resultJson);

    const ClientConfig& config() const { return config_; }

private:
    HttpResult request(const std::string& method,
                       const std::string& path,
                       const std::string& body,
                       int timeoutMs = -1);

    ClientConfig config_;
};

} // namespace sdk
} // namespace takt