#pragma once
#include "data/orders/Order.hpp"

namespace data::orders {
struct FrameHead {
  uint32_t count, price_base;
};
struct FrameView {
  const Order *orders;
  FrameHead head;
};
}
