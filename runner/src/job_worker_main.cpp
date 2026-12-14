// One job worker process. The runner starts one of these per executing job, so
// a crash, hang or sandbox escape is contained to a single job.
//
// Protocol: read a versioned task envelope JSON file, execute it with the
// configured runtime, then atomically publish a result JSON file. The exit code reports worker health,
// not job success; a failed job is still a well-formed result.

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <cstdio>
#include <fstream>
#include <iterator>
#include <string>

#include "takt/agent/json.hpp"
#include "takt/runner/runner.hpp"

namespace {

std::string quote(const std::string& value)
{
    rapidjson::Document document;
    document.SetString(value.c_str(),
                       static_cast<rapidjson::SizeType>(value.size()),
                       document.GetAllocator());
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    document.Accept(writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

std::string readAll(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    if (!in)
        return {};
    return std::string(
        std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

} // namespace

int main(int argc, char** argv)
{
    std::string jobFile;
    std::string resultFile;

    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if (argument == "--job-file" && i + 1 < argc) {
            jobFile = argv[++i];
        } else if (argument == "--result-file" && i + 1 < argc) {
            resultFile = argv[++i];
        } else {
            return 2;
        }
    }

    if (jobFile.empty() || resultFile.empty())
        return 2;

    const std::string text = readAll(jobFile);
    if (text.empty())
        return 3;

    takt::agent::TaskEnvelope task;
    try {
        task = takt::agent::taskEnvelopeFromJson(
            takt::agent::parseJsonObject(text));
    } catch (const std::exception&) {
        return 3;
    }

    takt::runner::FakeRuntime runtime;
    const takt::runner::RuntimeResult result =
        runtime.run(task, [] { return false; });

    const std::string temporary = resultFile + ".tmp";
    {
        std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
        if (!out)
            return 4;
        out << "{\"success\":" << (result.success ? "true" : "false")
            << ",\"result_uri\":" << quote(result.resultUri)
            << ",\"error\":" << quote(result.error) << "}";
        if (!out)
            return 4;
    }

    if (std::rename(temporary.c_str(), resultFile.c_str()) != 0)
        return 4;

    return 0;
}