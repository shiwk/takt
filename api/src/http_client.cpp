#include "takt/http/http.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

#include <chrono>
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

class HttpClient::Impl {
public:
    Impl(std::string host, std::uint16_t port, int timeoutMs)
        : host_(std::move(host))
        , port_(port)
        , timeoutMs_(timeoutMs > 0 ? timeoutMs : 5000)
    {
    }

    std::string host_;
    std::uint16_t port_;
    int timeoutMs_;
};

HttpClient::HttpClient(std::string host, std::uint16_t port, int timeoutMs)
    : impl_(std::make_unique<Impl>(std::move(host), port, timeoutMs))
{
}

HttpClient::~HttpClient() = default;

HttpClient::Result HttpClient::get(const std::string& target)
{
    return request("GET", target, {});
}

HttpClient::Result HttpClient::post(const std::string& target, const std::string& body)
{
    return request("POST", target, body);
}

HttpClient::Result HttpClient::request(const std::string& method,
                                       const std::string& target,
                                       const std::string& body)
{
    try {
        asio::io_context ioc;
        tcp::resolver resolver(ioc);
        beast::tcp_stream stream(ioc);
        stream.expires_after(std::chrono::milliseconds(impl_->timeoutMs_));

        const auto endpoints = resolver.resolve(impl_->host_, std::to_string(impl_->port_));
        stream.connect(endpoints);

        bhttp::request<bhttp::string_body> request{methodVerb(method), target, 11};
        request.set(bhttp::field::host,
                    impl_->host_ + ":" + std::to_string(impl_->port_));
        request.set(bhttp::field::user_agent, userAgent());
        request.set(bhttp::field::content_type, "application/json");
        request.keep_alive(false);
        request.body() = body;
        request.prepare_payload();

        bhttp::write(stream, request);

        stream.expires_after(std::chrono::milliseconds(impl_->timeoutMs_));
        beast::flat_buffer buffer;
        bhttp::response<bhttp::string_body> response;
        bhttp::read(stream, buffer, response);

        Result result;
        result.ok = true;
        result.status = response.result_int();
        result.body = response.body();
        return result;
    } catch (const std::exception& error) {
        Result result;
        result.error = error.what();
        return result;
    }
}

} // namespace takt::http