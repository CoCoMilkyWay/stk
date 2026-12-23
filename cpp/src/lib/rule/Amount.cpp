#include "lib/rule/Amount.hpp"

namespace rule {

std::string amount_name(AmountId a) { return std::to_string(amount_wan(a)) + "w"; }

bool amount_of_wan(int wan, AmountId &a) {
  for (int i = 0; i < kAmtCount; ++i)
    if (kAmountWan[i] == wan) {
      a = static_cast<AmountId>(i);
      return true;
    }
  return false;
}

} // namespace rule
