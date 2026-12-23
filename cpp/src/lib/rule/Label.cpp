#include "lib/rule/Label.hpp"

namespace rule {

std::string hold_name(HoldId h) {
  switch (hold_kind(h)) {
  case HoldKind::Open:
    return "T+" + std::to_string(hold_n(h)) + "开";
  case HoldKind::Same:
    return "T+" + std::to_string(hold_n(h));
  default:
    return kHoldToken[h];
  }
}

bool hold_parse(std::string_view s, HoldId &h) {
  for (int i = 0; i < kHoldCount; ++i)
    if (s == kHoldToken[i]) {
      h = static_cast<HoldId>(i);
      return true;
    }
  return false;
}

} // namespace rule
