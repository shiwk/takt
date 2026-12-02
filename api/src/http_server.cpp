#include "takt/http/http.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/socket_base.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>
#include <utility>

namespace takt::http {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace bhttp = boost::beast::http;
using tcp = asio::ip::tcp;

} // namespace

class HttpServer::Impl {
public:
    Impl(std::string host, std::uint16_t port, Handler handler)
        : host_(std::move(host))
        , requestedPort_(port)
        , handler_(std::move(handler))
        , acceptor_(ioc_)
    {
    }

    ~Impl() { stop(); }

    void start()
    {
        if (started_)
            return;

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

        // A blocking accept cannot be reliably interrupted by close() from
        // another thread. Poll in non-blocking mode so stop() is bounded.
        acceptor_.non_blocking(true, error);
        if (error)
            throw std::runtime_error("HTTP server non-blocking failed: " + error.message());

        port_ = acceptor_.local_endpoint().port();
        started_ = true;
        thread_ = std::thread([this] { acceptLoop(); });
    }

    void stop()
    {
        if (!started_)
            return;
        if (stopping_.exchange(true))
            return;

        beast::error_code error;
        acceptor_.cancel(error);
        acceptor_.close(error);

        if (thread_.joinable())
            thread_.join();
        started_ = false;
    }

    std::uint16_t port() const { return port_; }

private:
    void acceptLoop()
    {
        while (!stopping_.load()) {
            beast::error_code error;
            tcp::socket socket(ioc_);
            acceptor_.accept(socket, error);
            if (error) {
                if (stopping_.load() || error == asio::error::operation_aborted
                    || error == asio::error::bad_descriptor) {
                    break;
                }
                if (error == asio::error::would_block
                    || error == asio::error::try_again) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    continue;
                }
                continue;
            }

            // The listening socket is non-blocking; make the accepted
            // connection blocking again for the synchronous HTTP read/write.
            socket.non_blocking(false, error);
            if (error)
                continue;
            handleConnection(std::move(socket));
        }
    }

    void handleConnection(tcp::socket socket)
    {
        beast::tcp_stream stream(std::move(socket));
        stream.expires_after(std::chrono::seconds(10));

        beast::flat_buffer buffer;
        bhttp::request<bhttp::string_body> request;
        beast::error_code error;
        bhttp::read(stream, buffer, request, error);
        if (error)
            return;

        Request incoming;
        incoming.method = std::string(request.method_string());
        incoming.target = std::string(request.target());
        incoming.body = request.body();
        for (const auto& field : request) {
            incoming.headers[std::string(field.name_string())] = std::string(field.value());
        }

        Response outgoing;
        try {
            outgoing = handler_(incoming);
        } catch (const std::exception&) {
            outgoing.status = 500;
            outgoing.body = "{\"error\":\"internal error\"}";
            outgoing.contentType = "application/json";
        }

        bhttp::response<bhttp::string_body> response{
            static_cast<bhttp::status>(outgoing.status), request.version()};
        response.set(bhttp::field::server, "takt/0.1");
        response.set(bhttp::field::content_type, outgoing.contentType);
        response.keep_alive(false);
        response.body() = outgoing.body;
        response.prepare_payload();

        bhttp::write(stream, response, error);
        if (error)
            return;

        stream.socket().shutdown(tcp::socket::shutdown_send, error);
    }

    std::string host_;
    std::uint16_t requestedPort_;
    Handler handler_;
    asio::io_context ioc_;
    tcp::acceptor acceptor_;
    std::thread thread_;
    std::atomic<bool> stopping_{false};
    bool started_ = false;
    std::uint16_t port_ = 0;
};

HttpServer::HttpServer(std::string host, std::uint16_t port, Handler handler)
    : impl_(std::make_unique<Impl>(std::move(host), port, std::move(handler)))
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

} // namespace takt::http