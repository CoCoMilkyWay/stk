#pragma once

namespace rule {

// 成交方向也是流水和冲击平面的侧下标。
enum Side : int { kBuy = 0,
                  kSell = 1 };
inline constexpr int kSideCount = 2;

} // namespace rule
