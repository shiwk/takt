#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>

namespace ordo::http {

struct Request {
    std::string method;
    std::string target;
    std::string body;
    std::map<std::string, std::string> headers;
};

struct Response {
    int status = 200;
    std::string body = "{}";
    std::string contentType = "application/json";
};

// Blocking client with a bounded connect/read deadline. It opens one
// connection per request, which is enough for the runner's polling loop and
// keeps timeout behaviour easy to reason about.
class HttpClient {
public:
    struct Result {
        bool ok = false;
        int status = 0;
        std::string body;
        std::string error;
    };

    HttpClient(std::string host, std::uint16_t port, int timeoutMs = 5000);
    ~HttpClient();

    Result get(const std::string& target);
    Result post(const std::string& target, const std::string& body);
    Result request(const std::string& method,
                   const std::string& target,
                   const std::string& body);

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

// Synchronous HTTP/1.1 server. One accept thread handles one short request at
// a time; the controller handler only touches in-memory state and returns, so
// this is a deliberate tradeoff rather than a general-purpose web server.
class HttpServer {
public:
    using Handler = std::function<Response(const Request&)>;

    HttpServer(std::string host, std::uint16_t port, Handler handler);
    ~HttpServer();

    void start();
    void stop();

    // Actual bound port. Useful when the constructor was given port 0.
    std::uint16_t port() const;

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace ordo::http