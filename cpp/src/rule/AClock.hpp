#pragma once

// =============================================================================
// A 股交易时钟: 全仓唯一一张时段表, 单位 = 当日秒 (北京时间自 0 点起); 各轴 / 判据 / 时段条全从它推
//   段 p = [kEdges[p], kEdges[p + 1]), 首尾相接盖住 [09:15, 15:00):
//     开盘集合竞价 09:15 | 开盘撮合 09:25 (只收单不撮合) | 连续竞价 09:30 | 午休 11:30 | 连续竞价 13:00 | 收盘集合竞价 14:57 | 收盘 15:00
//   折叠 fold = 去掉午休: 时刻 → 自起点 origin 起的交易秒 ⇄ 展开 unfold = 其逆. 各轴只差起点:
//     起于 kOpenCall (含开盘竞价): L_sec / L_1min / 分钟箱 (features/schema/TimeIndex.hpp) · 层几何 (rule/Geo.hpp) · 标签交易时钟
//     起于 kAmOpen (连续竞价起): 行情 240 槽 (market/quote/Axis.hpp, 竞价并入首槽) · 成本模型日内时刻 (alpha/cost/Model.hpp)
//     界面的日内横轴 (kit/chart/TodAxis.hpp) = 二者之一按秒 / 分
// =============================================================================

#include <cstdint>

namespace rule::aclock {

constexpr int at(int h, int m, int s = 0) { return h * 3600 + m * 60 + s; }

enum Phase : uint8_t { kPhaseOpenCall,
                       kPhaseOpenMatch,
                       kPhaseAm,
                       kPhaseLunch,
                       kPhasePm,
                       kPhaseCloseCall,
                       kPhaseCount };
inline constexpr int kEdges[kPhaseCount + 1] = {at(9, 15), at(9, 25), at(9, 30), at(11, 30), at(13, 0), at(14, 57), at(15, 0)};
inline constexpr const char *kPhaseNames[kPhaseCount] = {"开盘集合竞价", "开盘撮合", "连续竞价", "午休", "连续竞价", "收盘集合竞价"};
constexpr int begin_of(Phase p) { return kEdges[p]; }
constexpr int end_of(Phase p) { return kEdges[p + 1]; }

// 各界: 开盘竞价 / 撮合 ⇄ 收盘竞价 / 收盘, 上午开 / 收 ⇄ 下午开
inline constexpr int kOpenCall = begin_of(kPhaseOpenCall), kOpenMatch = begin_of(kPhaseOpenMatch), kCloseCall = begin_of(kPhaseCloseCall), kClose = end_of(kPhaseCloseCall);
inline constexpr int kAmOpen = begin_of(kPhaseAm), kAmClose = end_of(kPhaseAm), kPmOpen = begin_of(kPhasePm);

// 时刻 sec 所在段; [kOpenCall, kClose) 外 → kPhaseCount
constexpr Phase phase_of(int sec) {
  if (sec < kOpenCall || sec >= kClose)
    return kPhaseCount;
  int p = 0;
  while (sec >= kEdges[p + 1])
    ++p;
  return static_cast<Phase>(p);
}
// 盘中 (午休外): [kOpenCall, kAmClose) ∪ [kPmOpen, kClose)
constexpr bool trading(int sec) { return (sec >= kOpenCall && sec < kAmClose) || (sec >= kPmOpen && sec < kClose); }
// 去掉午休的交易秒: 自 origin (上午的界) 起; 盘前 → 0, 午休 → 下午首秒, 收盘后 → span(origin)
constexpr int fold(int sec, int origin) {
  const int am = sec < origin ? origin : sec > kAmClose ? kAmClose
                                                        : sec;
  const int pm = sec < kPmOpen ? kPmOpen : sec > kClose ? kClose
                                                        : sec;
  return am - origin + pm - kPmOpen;
}
constexpr int span(int origin) { return fold(kClose, origin); }
// fold 之逆: 自 origin 起的交易秒 t → 时刻; 午休压成的那一点 (t = 上午长) 记下午首秒, 不钳
constexpr int unfold(int t, int origin) { return t < kAmClose - origin ? origin + t : kPmOpen + t - (kAmClose - origin); }

static_assert(span(kOpenCall) == 15300 && span(kAmOpen) == 14400, "A 股: 含开盘竞价 255 分钟 / 连续竞价起 240 分钟");
static_assert(phase_of(kOpenMatch) == kPhaseOpenMatch && phase_of(kAmClose) == kPhaseLunch && phase_of(kClose - 1) == kPhaseCloseCall && phase_of(kClose) == kPhaseCount);
static_assert(fold(kAmClose, kOpenCall) == fold(kPmOpen, kOpenCall) && fold(at(12, 0), kAmOpen) == fold(kPmOpen, kAmOpen), "午休压成一点");
static_assert(unfold(fold(at(10, 0), kOpenCall), kOpenCall) == at(10, 0) && unfold(fold(at(13, 30), kAmOpen), kAmOpen) == at(13, 30) &&
                  unfold(fold(kAmClose, kOpenCall), kOpenCall) == kPmOpen && unfold(span(kOpenCall), kOpenCall) == kClose,
              "unfold 与 fold 互逆 (午休点 → 下午首秒)");

} // namespace rule::aclock
