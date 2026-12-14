#pragma once

#include <string>

namespace takt::http {

// Lower-case hexadecimal SHA-256 of the given bytes.
std::string sha256Hex(const std::string& data);

} // namespace takt::http