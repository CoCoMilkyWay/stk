#pragma once

#include <cstdint>

namespace data::orders {

enum ValidType : uint8_t {
  kValidAll = 0,
  kValidData = 1,
  kValidDepth = 2, // depth valid ⊆ data valid
};

} // namespace data::orders
