#pragma once

#include <boost/asio/io_context.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>

namespace takt::http {

// Canonical loopback address, resolved at runtime rather than spelled out in
// call sites.
std::string loopbackHost();

// User-Agent and Server header value, derived from the project version.
std::string userAgent();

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
    bool keepAlive = true;
};

struct ServerOptions {
    int ioThreads = 2;
    int handlerThreads = 1;
    int readTimeoutMs = 30000;
    int writeTimeoutMs = 30000;
    int idleTimeoutMs = 60000;
    std::size_t maxBodyBytes = 1024 * 1024;
    int maxConnections = 256;
    bool keepAlive = true;
};

// Blocking client kept for small test tools and compatibility.  Production
// runners use AsyncHttpClient.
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

// Asynchronous keep-alive HTTP/1.1 client.  Calls are serialized per client;
// concurrent work uses separate clients.  Callbacks run on the io_context
// thread and must not block it.
class AsyncHttpClient {
public:
    struct Result {
        bool ok = false;
        int status = 0;
        std::string body;
        std::string error;
    };

    using Callback = std::function<void(Result)>;

    AsyncHttpClient(boost::asio::io_context& io,
                    std::string host,
                    std::uint16_t port,
                    int timeoutMs = 5000,
                    bool keepAlive = true);
    ~AsyncHttpClient();

    AsyncHttpClient(const AsyncHttpClient&) = delete;
    AsyncHttpClient& operator=(const AsyncHttpClient&) = delete;

    void get(std::string target, Callback callback);
    void post(std::string target, std::string body, Callback callback);
    void request(std::string method,
                 std::string target,
                 std::string body,
                 Callback callback);
    void stop();

private:
    class Impl;
    std::shared_ptr<Impl> impl_;
};

// Asynchronous HTTP/1.1 server.  Network I/O runs on an asio io_context;
// request handlers run on a bounded handler pool so a slow client cannot block
// scheduling state.
class HttpServer {
public:
    using Handler = std::function<Response(const Request&)>;

    HttpServer(std::string host,
               std::uint16_t port,
               Handler handler,
               ServerOptions options = ServerOptions());
    ~HttpServer();

    void start();
    void stop();

    std::uint16_t port() const;
    const std::string& host() const;

private:
    class Impl;
    std::shared_ptr<Impl> impl_;
};

} // namespace takt::http
