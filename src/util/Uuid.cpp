#include "qu/util/Uuid.h"

#include <array>
#include <cstdint>
#include <iomanip>
#include <random>
#include <sstream>

namespace qu {

std::string generateUuid() {
    std::array<std::uint8_t, 16> bytes{};

    std::random_device randomDevice;

    for (auto& byte : bytes) {
        byte = static_cast<std::uint8_t>(randomDevice());
    }

    // UUID v4
    bytes[6] = static_cast<std::uint8_t>((bytes[6] & 0x0F) | 0x40);

    // RFC 4122 variant
    bytes[8] = static_cast<std::uint8_t>((bytes[8] & 0x3F) | 0x80);

    std::ostringstream stream;

    stream << std::hex << std::setfill('0');

    for (std::size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            stream << '-';
        }

        stream << std::setw(2) << static_cast<int>(bytes[i]);
    }

    return stream.str();
}

} // namespace qu
