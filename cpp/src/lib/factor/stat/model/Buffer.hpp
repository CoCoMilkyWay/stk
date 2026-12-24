#pragma once

#include "lib/factor/stat/model/Mode.hpp"
#include <compare>

namespace factor::stat {

// ---- 调仓缓冲 (做多一本 × 持仓率行 × 缓冲率档; 全部持有期: 锚点型从不交接, 无前一批可留, 各缓冲率档同一份 = 持仓率前 M 整建整平) ----
//   进出只看信号强度 (秩分位), 只数只设上限: 持仓率行 kBufRatios (升序) M × 缓冲率档 N, TS / CS 同一判据
//     满仓 K = round(M · 池内标签有效数) 只; 留仓优先占位, 空位才建仓 —
//     留仓 = 前一批成员 ∧ 秩分位 ≥ (1 − M)(1 − N/2) (缓冲 = 入场线下方区域的 N/2), 按秩高留至满仓;
//     建仓 = 未持有 ∧ 秩分位 ≥ 1 − M ∧ 本价点可买, 按秩高补空位至满仓; 过线的不足 K 只 = 部分空仓 (同组的【持仓口径】)
//     留仓占位 ⇒ N 只降换手不拉宽持仓; 换因子时新因子下仍在留仓线以上的旧仓不动
//   缓冲率档 N = n / (kBufs − 1), n ∈ [0, kBufs); N = 0 的本 = 秩进前 M 即持, 跌出即卖 (持仓率 5% 的进出线 = G20 下边界)
//   持仓率 40% 起的行 = 拿池子的大半, 只剔秩最低的一截 (缓冲同式: 入场线 = 1 − M 分位, 留仓线随 N 再往下)
//   【涨跌停都不交易】(eo 已按 eo_no_limit 改码): 封板的持仓照持 (秩跌出也不卖), 封板的不买
//   成员 ≡ 真持有 (Pos.hpp Chain::back 同一判据): 成员只数即账里持仓只数
//   权 (BookBlock::buffers): 目标权 = 1 / max(成员只数, 满仓); 前一批的实持权随价漂移到交接点, 留仓的偏离目标权超过 kRebalBand (总仓位的比例) 才调回目标
//     (超配减 / 欠配补), 否则不动; 封板的留仓不动; 清仓 = 全卖, 建仓 = 目标权; 补仓与建仓按卖后现金同比缩 (不加杠杆)
inline constexpr double kBufRatios[] = {0.01, 0.02, 0.05, 0.10, 0.20, 0.40, 0.60, 0.80};
inline constexpr int kBufRowN = static_cast<int>(sizeof(kBufRatios) / sizeof(kBufRatios[0]));
inline constexpr int kBufs = 6;
static_assert(kBufs >= 2 && kBufs <= 8, "两档起; 一行的成员位集用 uint8_t");
constexpr double buf_n(int n) { return static_cast<double>(n) / (kBufs - 1); }
// 秩分位 q → r16 阈 (r ≥ 阈 ⟺ 分位 ≥ q; 与 group_of / tail_thr 同口径)
constexpr int rank_thr(double q) {
  const double x = q * (kRankMax + 1.0);
  const int i = static_cast<int>(x);
  return i < x ? i + 1 : i;
}
// 一本 = 持仓率行 × 缓冲率档。展示读池内前 in / out, 选股读同一对线的 r16 阈值。
struct BufAt {
  int r = -1, n = -1;
  std::strong_ordering operator<=>(const BufAt &) const = default;
  constexpr bool valid() const { return r >= 0 && r < kBufRowN && n >= 0 && n < kBufs; }
  constexpr double in() const { return kBufRatios[r]; }
  constexpr double floor() const { return (1.0 - in()) * (1.0 - buf_n(n) / 2); }
  constexpr double out() const { return 1.0 - floor(); }
  constexpr int enter() const { return rank_thr(1.0 - in()); }
  constexpr int keep() const { return rank_thr(floor()); }
  constexpr double cap(float group_cap) const { return in() * kGroups * group_cap; }
};
inline constexpr BufAt kBufTop{2, 0};
static_assert(kBufTop.in() * kGroups == 1.0 && kBufTop.keep() * kGroups >= (kGroups - 1) * (kRankMax + 1) &&
                  (kBufTop.keep() - 1) * kGroups < (kGroups - 1) * (kRankMax + 1),
              "无缓冲端组的留仓线 = G20 的下边界");

} // namespace factor::stat
