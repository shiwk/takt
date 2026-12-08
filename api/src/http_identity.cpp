#include "takt/http/http.hpp"

#include <boost/asio/ip/address_v4.hpp>

#ifndef TAKT_VERSION
#define TAKT_VERSION "0.0.0"
#endif

namespace takt::http {

std::string loopbackHost()
{
    return boost::asio::ip::address_v4::loopback().to_string();
}

std::string userAgent()
{
    return "takt/" TAKT_VERSION;
}

} // namespace takt::http