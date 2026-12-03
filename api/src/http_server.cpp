#include "takt/http/http.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/socket_base.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace takt::http {

std::string loopbackHost()
{
    return boost::asio::ip::address_v4::loopback().to_string();
}

std::string userAgent()
{
    return "takt/" TAKT_VERSION;
}

namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace bhttp = boost::beast::http;
using tcp = asio::ip::tcp;

class Session : public std::enable_shared_from_this<Session> {
public:
    Session(tcp::socket socket,
            HttpServer::Handler handler,
            asio::thread_pool& handlerPool,
            ServerOptions options,
            std::function<void(const std::shared_ptr<Session>&)> onClose)
        : stream_(std::move(socket))
        , parser_(std::make_unique<bhttp::request_parser<bhttp::string_body>>())
        , handler_(std::move(handler))
        , handlerPool_(handlerPool)
        , options_(options)
        , onClose_(std::move(onClose))
    {
        parser_->body_limit(options_.maxBodyBytes);
    }

    ~Session()
    {
        beast::error_code ignored;
        stream_.socket().close(ignored);
    }

    void start(int timeoutMs)
    {
        auto self = shared_from_this();
        stream_.expires_after(std::chrono::milliseconds(timeoutMs));
        bhttp::async_read(
            stream_, buffer_, *parser_,
            [self](beast::error_code error, std::size_t) {
                if (error) {
                    self->closeNow();
                    return;
                }
                self->onRead();
            });
    }

    void closeNow()
    {
        if (closed_.exchange(true))
            return;
        beast::error_code ignored;
        stream_.socket().shutdown(tcp::socket::shutdown_both, ignored);
        stream_.socket().close(ignored);
        if (onClose_)
            onClose_(shared_from_this());
    }

private:
    void onRead()
    {
        auto request = parser_->release();
        Request incoming;
        incoming.method = std::string(request.method_string());
        incoming.target = std::string(request.target());
        incoming.body = request.body();
        for (const auto& field : request) {
            incoming.headers[std::string(field.name_string())] =
                std::string(field.value());
        }

        auto self = shared_from_this();
        asio::post(handlerPool_, [self, incoming, request]() mutable {
            Response outgoing;
            try {
                outgoing = self->handler_(incoming);
            } catch (const std::exception&) {
                outgoing.status = 500;
                outgoing.body = "{\"error\":\"internal error\"}";
                outgoing.contentType = "application/json";
            }
            asio::post(self->stream_.get_executor(),
                       [self, outgoing, request]() mutable {
                           self->write(outgoing, request);
                       });
        });
    }

    void write(Response outgoing, const bhttp::request<bhttp::string_body>& request)
    {
        const bool keepAlive = options_.keepAlive && outgoing.keepAlive
            && request.keep_alive();
        auto response = std::make_shared<bhttp::response<bhttp::string_body>>(
            static_cast<bhttp::status>(outgoing.status), request.version());
        response->set(bhttp::field::server, userAgent());
        response->set(bhttp::field::content_type, outgoing.contentType);
        response->keep_alive(keepAlive);
        response->body() = std::move(outgoing.body);
        response->prepare_payload();

        stream_.expires_after(std::chrono::milliseconds(options_.writeTimeoutMs));
        auto self = shared_from_this();
        bhttp::async_write(
            stream_, *response,
            [self, response, keepAlive](beast::error_code error, std::size_t) {
                if (error) {
                    self->closeNow();
                    return;
                }
                if (!keepAlive) {
                    self->closeNow();
                    return;
                }
                self->parser_ = std::make_unique<bhttp::request_parser<bhttp::string_body>>();
                self->parser_->body_limit(self->options_.maxBodyBytes);
                self->buffer_.consume(self->buffer_.size());
                self->start(self->options_.idleTimeoutMs);
            });
    }

    beast::tcp_stream stream_;
    beast::flat_buffer buffer_;
    std::unique_ptr<bhttp::request_parser<bhttp::string_body>> parser_;
    HttpServer::Handler handler_;
    asio::thread_pool& handlerPool_;
    ServerOptions options_;
    std::function<void(const std::shared_ptr<Session>&)> onClose_;
    std::atomic<bool> closed_{false};
};

} // namespace

class HttpServer::Impl : public std::enable_shared_from_this<HttpServer::Impl> {
public:
    Impl(std::string host, std::uint16_t port, Handler handler, ServerOptions options)
        : host_(host.empty() ? loopbackHost() : std::move(host))
        , requestedPort_(port)
        , handler_(std::move(handler))
        , options_(options)
        , acceptor_(io_)
        , handlerPool_(options.handlerThreads > 0 ? options.handlerThreads : 1)
    {
        if (options_.ioThreads < 1)
            options_.ioThreads = 1;
        if (options_.maxConnections < 1)
            options_.maxConnections = 1;
        if (options_.readTimeoutMs < 1)
            options_.readTimeoutMs = 30000;
        if (options_.writeTimeoutMs < 1)
            options_.writeTimeoutMs = 30000;
        if (options_.idleTimeoutMs < 1)
            options_.idleTimeoutMs = 60000;
    }

    ~Impl() { stop(); }

    void start()
    {
        if (started_)
            return;
        if (stopping_.load())
            throw std::runtime_error("HTTP server cannot be restarted after stop");

        const tcp::endpoint endpoint(asio::ip::make_address(host_), requestedPort_);
        beast::error_code error;
        acceptor_.open(endpoint.protocol(), error);
        if (error)
            throw std::runtime_error("HTTP server open failed: " + error.message());
        acceptor_.set_option(asio::socket_base::reuse_address(true), error);
        if (error)
            throw std::runtime_error("HTTP server setsockopt failed: " + error.message());
        acceptor_.bind(endpoint, error);
        if (error)
            throw std::runtime_error("HTTP server bind failed: " + error.message());
        acceptor_.listen(asio::socket_base::max_listen_connections, error);
        if (error)
            throw std::runtime_error("HTTP server listen failed: " + error.message());

        port_ = acceptor_.local_endpoint().port();
        started_ = true;
        doAccept();
        for (int i = 0; i < options_.ioThreads; ++i)
            ioThreads_.emplace_back([this] { io_.run(); });
    }

    void stop()
    {
        if (!started_)
            return;
        stopping_.store(true);
        beast::error_code ignored;
        acceptor_.cancel(ignored);
        acceptor_.close(ignored);

        // Drain both pools before touching a session socket.  Closing a
        // socket while an I/O or handler callback still owns it would race
        // with the async operation.
        io_.stop();
        for (auto& thread : ioThreads_) {
            if (thread.joinable())
                thread.join();
        }
        ioThreads_.clear();
        handlerPool_.stop();
        handlerPool_.join();

        std::vector<std::shared_ptr<Session>> sessions;
        {
            std::lock_guard<std::mutex> lock(sessionsMutex_);
            for (const auto& session : sessions_)
                sessions.push_back(session);
            sessions_.clear();
            connectionCount_.store(0);
        }
        for (const auto& session : sessions)
            session->closeNow();

        started_ = false;
    }

    std::uint16_t port() const { return port_; }
    const std::string& host() const { return host_; }

private:
    void doAccept()
    {
        auto self = shared_from_this();
        acceptor_.async_accept(
            io_, [self](beast::error_code error, tcp::socket socket) {
                if (error) {
                    if (!self->stopping_.load())
                        self->doAccept();
                    return;
                }
                if (self->stopping_.load()
                    || self->connectionCount_.load() >= self->options_.maxConnections) {
                    beast::error_code ignored;
                    socket.close(ignored);
                    if (!self->stopping_.load())
                        self->doAccept();
                    return;
                }
                auto session = std::make_shared<Session>(
                    std::move(socket), self->handler_, self->handlerPool_,
                    self->options_,
                    [weak = std::weak_ptr<Impl>(self)](
                        const std::shared_ptr<Session>& session) {
                        if (auto server = weak.lock()) {
                            std::lock_guard<std::mutex> lock(server->sessionsMutex_);
                            server->sessions_.erase(session);
                            if (server->connectionCount_.load() > 0)
                                --server->connectionCount_;
                        }
                    });
                {
                    std::lock_guard<std::mutex> lock(self->sessionsMutex_);
                    if (self->stopping_.load())
                        return;
                    ++self->connectionCount_;
                    self->sessions_.insert(session);
                }
                session->start(self->options_.readTimeoutMs);
                self->doAccept();
            });
    }

    std::string host_;
    std::uint16_t requestedPort_;
    Handler handler_;
    ServerOptions options_;
    asio::io_context io_;
    tcp::acceptor acceptor_;
    asio::thread_pool handlerPool_;
    std::vector<std::thread> ioThreads_;
    std::atomic<bool> stopping_{false};
    bool started_ = false;
    std::uint16_t port_ = 0;
    mutable std::mutex sessionsMutex_;
    std::set<std::shared_ptr<Session>> sessions_;
    std::atomic<int> connectionCount_{0};
};

HttpServer::HttpServer(std::string host,
                       std::uint16_t port,
                       Handler handler,
                       ServerOptions options)
    : impl_(std::make_shared<Impl>(std::move(host), port, std::move(handler), options))
{
}

HttpServer::~HttpServer() = default;

void HttpServer::start()
{
    impl_->start();
}

void HttpServer::stop()
{
    impl_->stop();
}

std::uint16_t HttpServer::port() const
{
    return impl_->port();
}

const std::string& HttpServer::host() const
{
    return impl_->host();
}

} // namespace takt::http