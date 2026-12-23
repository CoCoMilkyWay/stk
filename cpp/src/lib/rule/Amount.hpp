#pragma once

#include <cstdint>
#include <string>

namespace rule {

// ---- 冲击金额段 AmountId (= 每笔吃单金额, 万元升序; 成本口径只选其一): 冲击平面 = 成本模型 (alpha/engine/cost/Model.hpp) 在各价点吃该金额的两侧冲击;
//   平面 / 流水一律按它索引, 要冲击即全部金额段一起装 (口径段只在读流水时选)
#define LABEL_AMTS(X, ...) X(5, __VA_ARGS__) X(30, __VA_ARGS__)
#define AMT_ID_ONE(a, ...) kAmt##a##w,
enum AmountId : uint8_t { LABEL_AMTS(AMT_ID_ONE) kAmtCount };
#undef AMT_ID_ONE
#define AMT_WAN_ONE(a, ...) a,
inline constexpr int kAmountWan[] = {LABEL_AMTS(AMT_WAN_ONE)};
#undef AMT_WAN_ONE
static_assert(sizeof(kAmountWan) / sizeof(kAmountWan[0]) == kAmtCount);
static_assert([] {
  for (int k = 1; k < kAmtCount; ++k)
    if (kAmountWan[k] <= kAmountWan[k - 1])
      return false;
  return true;
}(),
              "LABEL_AMTS 须严格升序");
constexpr int amount_wan(AmountId a) { return kAmountWan[a]; } // 万元
inline std::string amount_name(AmountId a) { return std::to_string(amount_wan(a)) + "w"; }
// 万元 → 金额段; 不在表里 → false
inline bool amount_of_wan(int wan, AmountId &a) {
  for (int i = 0; i < kAmtCount; ++i)
    if (kAmountWan[i] == wan) {
      a = static_cast<AmountId>(i);
      return true;
    }
  return false;
}

} // namespace rule
