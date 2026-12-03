#include "takt/http/http.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

#include <chrono>
#include <deque>
#include <optional>
#include <stdexcept>
#include <utility>

namespace takt::http {
namespace {

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace bhttp = boost::beast::http;
using tcp = asio::ip::tcp;

bhttp::verb methodVerb(const std::string& method)
{
    if (method == "GET")
        return bhttp::verb::get;
    if (method == "POST")
        return bhttp::verb::post;
    if (method == "PUT")
        return bhttp::verb::put;
    if (method == "DELETE")
        return bhttp::verb::delete_;
    return bhttp::verb::get;
}

} // namespace

class AsyncHttpClient::Impl
    : public std::enable_shared_from_this<AsyncHttpClient::Impl> {
public:
    Impl(asio::io_context& io,
         std::string host,
         std::uint16_t port,
         int timeoutMs,
         bool keepAlive)
        : strand_(asio::make_strand(io))
        , resolver_(strand_)
        , stream_(strand_)
        , timer_(strand_)
        , host_(std::move(host))
        , port_(port)
        , timeoutMs_(timeoutMs > 0 ? timeoutMs : 5000)
        , keepAlive_(keepAlive)
    {
    }

    void enqueue(std::string method,
                 std::string target,
                 std::string body,
                 Callback callback)
    {
        auto self = shared_from_this();
        asio::post(strand_,
                   [self, method = std::move(method), target = std::move(target),
                    body = std::move(body), callback = std::move(callback)]() mutable {
                       if (self->stopping_) {
                           callback({false, 0, {}, "client stopped"});
                           return;
                       }
                       self->queue_.push_back(
                           Pending{std::move(method), std::move(target),
                                   std::move(body), std::move(callback)});
                       self->pump();
                   });
    }

    void stop()
    {
        auto self = shared_from_this();
        asio::post(strand_, [self]() {
            if (self->stopping_)
                return;
            self->stopping_ = true;
            ++self->generation_;
            self->cancelTimer();
            self->close();
            if (self->current_) {
                auto callback = std::move(self->current_->callback);
                self->current_.reset();
                if (callback)
                    callback({false, 0, {}, "client stopped"});
            }
            while (!self->queue_.empty()) {
                auto callback = std::move(self->queue_.front().callback);
                self->queue_.pop_front();
                if (callback)
                    callback({false, 0, {}, "client stopped"});
            }
            self->busy_ = false;
        });
    }

private:
    struct Pending {
        std::string method;
        std::string target;
        std::string body;
        Callback callback;
    };

    void pump()
    {
        if (stopping_ || busy_ || queue_.empty())
            return;
        busy_ = true;
        current_ = std::move(queue_.front());
        queue_.pop_front();
        const std::uint64_t generation = ++generation_;
        startTimer(generation);
        if (connected_)
            send(generation);
        else
            resolve(generation);
    }

    void startTimer(std::uint64_t generation)
    {
        timer_.expires_after(std::chrono::milliseconds(timeoutMs_));
        auto self = shared_from_this();
        timer_.async_wait([self, generation](beast::error_code error) {
            if (!error && self->generation_ == generation)
                self->fail("request timeout", generation);
        });
    }

    void cancelTimer()
    {
        timer_.cancel();
    }

    void resolve(std::uint64_t generation)
    {
        auto self = shared_from_this();
        resolver_.async_resolve(
            host_, std::to_string(port_),
            [self, generation](beast::error_code error,
                               tcp::resolver::results_type results) {
                if (self->generation_ != generation || self->stopping_)
                    return;
                if (error) {
                    self->fail("resolve: " + error.message(), generation);
                    return;
                }
                self->stream_.async_connect(
                    results,
                    [self, generation](beast::error_code connectError,
                                       const tcp::endpoint&) {
                        if (self->generation_ != generation || self->stopping_)
                            return;
                        if (connectError) {
                            self->fail("connect: " + connectError.message(),
                                       generation);
                            return;
                        }
                        self->connected_ = true;
                        self->send(generation);
                    });
            });
    }

    void send(std::uint64_t generation)
    {
        auto request = std::make_shared<bhttp::request<bhttp::string_body>>(
            methodVerb(current_->method), current_->target, 11);
        request->set(bhttp::field::host,
                     host_ + ":" + std::to_string(port_));
        request->set(bhttp::field::user_agent, userAgent());
        request->set(bhttp::field::content_type, "application/json");
        request->keep_alive(keepAlive_);
        request->body() = current_->body;
        request->prepare_payload();

        auto self = shared_from_this();
        bhttp::async_write(
            stream_, *request,
            [self, request, generation](beast::error_code error, std::size_t) {
                if (self->generation_ != generation || self->stopping_)
                    return;
                if (error) {
                    self->fail("write: " + error.message(), generation);
                    return;
                }
                self->read(generation);
            });
    }

    void read(std::uint64_t generation)
    {
        response_ = bhttp::response<bhttp::string_body>();
        auto self = shared_from_this();
        bhttp::async_read(
            stream_, buffer_, response_,
            [self, generation](beast::error_code error, std::size_t) {
                if (self->generation_ != generation || self->stopping_)
                    return;
                if (error) {
                    self->fail("read: " + error.message(), generation);
                    return;
                }
                const bool keep = self->keepAlive_ && self->response_.keep_alive();
                Result result;
                result.ok = true;
                result.status = self->response_.result_int();
                result.body = self->response_.body();
                self->connected_ = keep;
                self->buffer_.consume(self->buffer_.size());
                if (!keep)
                    self->close();
                self->finish(std::move(result), generation);
            });
    }

    void fail(const std::string& error, std::uint64_t generation)
    {
        if (generation_ != generation)
            return;
        ++generation_;
        connected_ = false;
        close();
        finish(Result{false, 0, {}, error}, generation);
    }

    void finish(Result result, std::uint64_t)
    {
        cancelTimer();
        auto callback = current_ ? std::move(current_->callback) : Callback();
        current_.reset();
        busy_ = false;
        if (callback)
            callback(std::move(result));
        pump();
    }

    void close()
    {
        beast::error_code ignored;
        stream_.socket().cancel(ignored);
        stream_.socket().shutdown(tcp::socket::shutdown_both, ignored);
        stream_.socket().close(ignored);
        resolver_.cancel();
    }

    asio::strand<asio::io_context::executor_type> strand_;
    tcp::resolver resolver_;
    beast::tcp_stream stream_;
    asio::steady_timer timer_;
    beast::flat_buffer buffer_;
    bhttp::response<bhttp::string_body> response_;
    std::string host_;
    std::uint16_t port_;
    int timeoutMs_;
    bool keepAlive_;
    std::deque<Pending> queue_;
    std::optional<Pending> current_;
    bool busy_ = false;
    bool connected_ = false;
    bool stopping_ = false;
    std::uint64_t generation_ = 0;
};

AsyncHttpClient::AsyncHttpClient(asio::io_context& io,
                                 std::string host,
                                 std::uint16_t port,
                                 int timeoutMs,
                                 bool keepAlive)
    : impl_(std::make_shared<Impl>(io, std::move(host), port, timeoutMs, keepAlive))
{
}

AsyncHttpClient::~AsyncHttpClient()
{
    stop();
}

void AsyncHttpClient::get(std::string target, Callback callback)
{
    request("GET", std::move(target), {}, std::move(callback));
}

void AsyncHttpClient::post(std::string target,
                           std::string body,
                           Callback callback)
{
    request("POST", std::move(target), std::move(body), std::move(callback));
}

void AsyncHttpClient::request(std::string method,
                              std::string target,
                              std::string body,
                              Callback callback)
{
    impl_->enqueue(std::move(method), std::move(target), std::move(body),
                   std::move(callback));
}

void AsyncHttpClient::stop()
{
    impl_->stop();
}

} // namespace takt::http