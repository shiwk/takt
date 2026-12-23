#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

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

// One named input of a submitted flow node: either a static URI or a
// reference to a direct predecessor's declared output.
struct FlowInputSpec {
    std::string uri;
    std::string fromNode;
    std::string output;
};

struct FlowNodeSpec {
    std::string id;
    std::string agentId;
    std::vector<std::string> dependsOn;
    std::string inputUri;
    std::map<std::string, FlowInputSpec> inputs;
    std::vector<std::string> outputs;
    // Runner capabilities this node requires.
    std::vector<std::string> requires;
};

struct FlowOutputSpec {
    std::string fromNode;
    std::string output;
};

struct FlowSpec {
    std::string name;
    std::vector<FlowNodeSpec> nodes;
    std::map<std::string, FlowOutputSpec> outputs;
    int maxConcurrency = 0;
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
    // Legacy shortcut for the first non-empty job result URI. When the flow
    // declares outputs, outputs is the authoritative result per output name.
    std::string resultUri;
    std::map<std::string, std::string> outputs;
    // Worst integrity status across adopted job artifacts.
    std::string artifactStatus;
    std::string error;
    // HTTP status of the last submit attempt (0 for transport failure).
    int httpStatus = 0;
    // The request may or may not have been accepted; keep the intent
    // recoverable and retry only with the same idempotency key and payload.
    bool unconfirmed = false;
    // The controller explicitly rejected the request (non-transient 4xx).
    bool rejected = false;
};

// Trusted per-attempt usage input for the public SDK. Field names mirror the
// controller usage schema; absent total is valid only for measure=unknown.
struct UsageInput {
    std::string source;
    std::string eventId;
    std::string model;
    std::string unit;
    std::string measure;
    bool hasTotal = false;
    std::int64_t total = 0;
    std::map<std::string, std::int64_t> details;
    std::int64_t occurredAtMs = 0;
    std::string currency;
};

struct UsageGroup {
    std::string model;
    std::string unit;
    std::string measure;
    std::string currency;
    std::int64_t total = 0;
    int attempts = 0;
};

struct UsageAttemptInfo {
    std::string jobId;
    std::string leaseId;
    std::string nodeId;
    std::string runnerId;
    std::string runtime;
    std::string model;
    std::string state;
    std::string decision;
    std::string usageStatus;
    std::string source;
    std::string eventId;
    std::string unit;
    std::string measure;
    bool hasTotal = false;
    std::int64_t total = 0;
    int conflictCount = 0;
};

struct FlowUsageResult {
    bool ok = false;
    int status = 0;
    std::string error;
    std::string body;
    int attemptCount = 0;
    int reportedAttempts = 0;
    int missingAttempts = 0;
    int unreadableAttempts = 0;
    int unknownMeasureAttempts = 0;
    int measuredAttempts = 0;
    int estimatedAttempts = 0;
    int partialAttempts = 0;
    int conflictCount = 0;
    bool complete = false;
    bool needsReview = false;
    bool denominatorComplete = false;
    int historicalUnrecordedAttempts = 0;
    bool comparable = true;
    bool hasKnownTotal = false;
    std::int64_t knownTotal = 0;
    std::string statusLabel;
    std::string usageStatus;
    std::string currency;
    std::vector<UsageGroup> totals;
    std::vector<UsageAttemptInfo> attempts;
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
    // Reports one trusted final usage total for an attempt. Late reports for
    // already completed attempts are accepted separately from receipts.
    HttpResult reportUsage(const std::string& jobId,
                           const std::string& leaseId,
                           const std::string& runnerId,
                           const UsageInput& usage);
    // Returns the flow usage summary and per-attempt detail.
    FlowUsageResult flowUsage(const std::string& flowId);

    FlowResult submit(const std::string& flowName,
                      const std::string& promptRef,
                      const std::string& idempotencyKey = "");
    // Replays an exact flow request body that was persisted earlier. The
    // idempotency key argument is used only to decide whether a transient
    // failure may be retried once with the identical body.
    FlowResult submitRequest(const std::string& body,
                             const std::string& idempotencyKey);
    // Submits a multi-node DAG with named inputs, outputs and flow outputs.
    // Agent specs are derived from this client's configuration.
    FlowResult submitFlow(const FlowSpec& spec,
                          const std::string& idempotencyKey = "");
    FlowResult wait(const std::string& flowId);
    // Recovers the flow id after a lost submit response using the same key.
    FlowResult lookup(const std::string& idempotencyKey);

    static std::string buildFlow(const std::string& flowName,
                                 const std::string& promptRef,
                                 const ClientConfig& config,
                                 const std::string& idempotencyKey = "");
    static std::string buildFlow(const FlowSpec& spec,
                                 const ClientConfig& config,
                                 const std::string& idempotencyKey = "");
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