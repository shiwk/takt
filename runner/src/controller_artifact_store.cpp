#include "takt/runner/controller_artifact_store.hpp"

#include <utility>

#include "takt/http/http.hpp"

namespace takt::runner {
namespace {

bool safeKey(const std::string& key)
{
    if (key.empty() || key.front() == '/')
        return false;
    if (key.find('\\') != std::string::npos
        || key.find("..") != std::string::npos)
        return false;
    return true;
}

} // namespace

ControllerArtifactStore::ControllerArtifactStore(std::string host,
                                                 std::uint16_t port,
                                                 int timeoutMs)
    : host_(std::move(host))
    , port_(port)
    , timeoutMs_(timeoutMs)
{
}

bool ControllerArtifactStore::validKey(const std::string& key)
{
    return safeKey(key);
}

std::string ControllerArtifactStore::pathFor(const std::string& key) const
{
    return "/v1/artifacts/" + key;
}

bool ControllerArtifactStore::put(const capsule::sdk::Artifact& artifact)
{
    return put(artifact, timeoutMs_);
}

bool ControllerArtifactStore::put(const capsule::sdk::Artifact& artifact,
                                  int timeoutMs)
{
    if (!safeKey(artifact.key))
        return false;
    const int effectiveTimeout = timeoutMs > 0 ? timeoutMs : timeoutMs_;
    http::HttpClient client(host_, port_, effectiveTimeout);
    const auto result = client.request("PUT", pathFor(artifact.key), artifact.data);
    return result.ok && result.status == 200;
}

bool ControllerArtifactStore::get(const std::string& key,
                                  capsule::sdk::Artifact& out) const
{
    if (!safeKey(key))
        return false;
    http::HttpClient client(host_, port_, timeoutMs_);
    const auto result = client.get(pathFor(key));
    if (!result.ok || result.status != 200)
        return false;
    out.key = key;
    out.content_type = "application/octet-stream";
    out.metadata_json = "{}";
    out.data = result.body;
    return true;
}

bool ControllerArtifactStore::exists(const std::string& key) const
{
    if (!safeKey(key))
        return false;
    http::HttpClient client(host_, port_, timeoutMs_);
    const auto result = client.get(pathFor(key));
    return result.ok && result.status == 200;
}

bool ControllerArtifactStore::remove(const std::string&)
{
    return false;
}

std::vector<std::string> ControllerArtifactStore::list(const std::string&) const
{
    return {};
}

} // namespace takt::runner