// 时段轴 (各所统一框架, A 股不再特殊; 设计见 foreign.md "时段轴与落盘"): 轴 = 本地钟 + 一组交易段 → 每交易日 N 槽
//   槽 = 段内一分钟, 标号 = bar 终点; 段的时刻 = 本地钟自交易日 0 点起的分 (可负 = 归本日的前一日夜盘 / 尾段, 可过 24 时 = 归本日的次日凌晨)
//   一品种挂一条轴 (A 股 / 篮子 / 账户恒 A股轴; 外盘见 ForeignDef::axis); 落盘一轴一格式 (日 × N 槽), 显示一律经 "槽 → 墙钟"
#pragma once

#include "misc/date.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>

namespace GUI::Quote {

enum class Tz : uint8_t;
int tz_shift(Tz z, misc::Ymd d);

enum class AxisId : uint8_t { A,      // A 股 / 中金所: 09:30–11:30 · 13:00–15:00 (开盘竞价并入首槽)
                              Inner,  // 国内商品: 夜盘 (前一日) 21:00–次日 02:30 · 09:00–10:15 · 10:30–11:30 · 13:30–15:00
                              Hk,     // 港股现货: 09:30–12:00 · 13:00–16:00
                              Tw,     // 台股: 09:00–13:30
                              Kr,     // 韩股: 09:00–15:30 (东京钟)
                              Au,     // 澳股: 10:00–16:00 (悉尼钟)
                              In,     // 印股: 09:15–15:30 (孟买钟)
                              Id,     // 印尼: 09:00–12:00 · 13:30–15:50 (雅加达钟)
                              Eu,     // 欧股: 09:00–17:30 (法兰克福钟; 伦交所 08:00–16:30 伦敦 = 同一段)
                              Br,     // 巴股: 10:00–17:00 (圣保罗钟)
                              Us,     // 美股: 09:30–16:00 (纽约钟)
                              FullNy, // 全天 · 纽约切点 17:00 (CME / CBOT / NYMEX / COMEX / ICE US / CFE / 外汇 / 伦敦金银)
                              FullLd, // 全天 · 伦敦切点 23:00 (ICE EU / LME / ICE Endex)
                              FullBj, // 全天 · 北京切点 06:00, 本日 06:00 起 (港期所 / 新交所 / 马衍所 / 大阪所: 日盘 + 其后的夜盘归本日)
                              FullUtc // 全天 · UTC 0 点 = 北京 08:00 起 (数字币)
};
inline constexpr int kAxisSegs = 4;
struct AxisSeg {
  int a = 0, b = 0; // [a, b) 本地钟分 (自交易日 0 点起)
};
struct AxisDef {
  const char *name;
  Tz tz;
  std::array<AxisSeg, kAxisSegs> seg; // 升序, 空段 (a == b) 在后
  int slots;                          // = 各段长之和
};
// 编译期一张 (行序同 AxisId); Tz 值在 Foreign.hpp, 这里按其枚举序写 (Beijing 0 / Tokyo 1 / Jakarta 2 / Mumbai 3 / Sydney 4 / London 5 / Frankfurt 6 / NewYork 7 / Chicago 8 / SaoPaulo 9)
inline constexpr AxisDef kAxes[] = {
    {"A股", Tz{0}, {{{570, 690}, {780, 900}}}, 240},
    {"内商", Tz{0}, {{{-180, 150}, {540, 615}, {630, 690}, {810, 900}}}, 555},
    {"港股", Tz{0}, {{{570, 720}, {780, 960}}}, 330},
    {"台股", Tz{0}, {{{540, 810}}}, 270},
    {"韩股", Tz{1}, {{{540, 930}}}, 390},
    {"澳股", Tz{4}, {{{600, 960}}}, 360},
    {"印股", Tz{3}, {{{555, 930}}}, 375},
    {"尼股", Tz{2}, {{{540, 720}, {810, 950}}}, 320},
    {"欧股", Tz{6}, {{{540, 1050}}}, 510},
    {"巴股", Tz{9}, {{{600, 1020}}}, 420},
    {"美股", Tz{7}, {{{570, 960}}}, 390},
    {"全天纽", Tz{7}, {{{-420, 1020}}}, 1440},
    {"全天伦", Tz{5}, {{{-60, 1380}}}, 1440},
    {"全天京", Tz{0}, {{{360, 1800}}}, 1440},
    {"全天币", Tz{0}, {{{480, 1920}}}, 1440},
};
inline constexpr size_t kAxisCount = std::size(kAxes);
constexpr const AxisDef &axis_def(AxisId x) { return kAxes[static_cast<size_t>(x)]; }
static_assert([] {
  for (const AxisDef &d : kAxes) {
    int n = 0;
    for (const AxisSeg &s : d.seg)
      n += s.b - s.a;
    if (n != d.slots)
      return false;
  }
  return true;
}(),
              "kAxes: 槽数须 = 各段长之和");
inline constexpr int kMaxSlots = 1440; // 各轴槽数的上界

// 轴 x 的槽 s → 标号 (本地钟分, 自交易日 0 点起; = bar 终点)
constexpr int axis_label(AxisId x, int s) {
  for (const AxisSeg &g : axis_def(x).seg) {
    if (s < g.b - g.a)
      return g.a + s + 1;
    s -= g.b - g.a;
  }
  return -1;
}
// 轴 x 的标号 m (本地钟分) → 槽; 不在段内 → -1
constexpr int axis_slot(AxisId x, int m) {
  int base = 0;
  for (const AxisSeg &g : axis_def(x).seg) {
    if (m > g.a && m <= g.b)
      return base + m - g.a - 1;
    base += g.b - g.a;
  }
  return -1;
}
static_assert(axis_label(AxisId::A, 0) == 9 * 60 + 31 && axis_label(AxisId::A, 239) == 15 * 60 && axis_slot(AxisId::A, 13 * 60 + 1) == 120, "A股轴须同现 240 槽标号");
// 轴 x 交易日 d 的槽 s → 墙钟绝对分 (北京时间, 自 1970-01-01 0 点; bar 终点)
inline double axis_wall(AxisId x, misc::Ymd d, int s) {
  const AxisDef &a = axis_def(x);
  return static_cast<double>(misc::to_days(d).time_since_epoch().count()) * 1440 + axis_label(x, s) + tz_shift(a.tz, d);
}
// 轴 x 交易日 d 的窗 (墙钟绝对分): 首槽起点 / 末槽标号
inline double axis_open(AxisId x, misc::Ymd d) { return axis_wall(x, d, 0) - 1; }
inline double axis_close(AxisId x, misc::Ymd d) { return axis_wall(x, d, axis_def(x).slots - 1); }

} // namespace GUI::Quote
