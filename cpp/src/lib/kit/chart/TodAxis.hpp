#pragma once

// 日内横轴 (各日内图同一份): 坐标 = 自起点 origin 起去掉午休的交易时长 (lib/rule/AClock.hpp fold) / unit, 午休压成一点; 读数 / 刻度字 = 钟点
//   kTodMin   起于开盘集合竞价, 分 (= L_1min 分钟号 / 层行): Alpha 日内 rIC / 因子表 tod~
//   kTodSec   起于开盘集合竞价, 秒 (= L_sec): OrderFlow 秒图
//   kTodCont  起于连续竞价, 分 (= 成本模型日内时刻 cost::tod_of): Cost 各维图 / 热力图
//   层行: 层几何 g 的行 [t0, t1] 在轴上 = span(g, t0, t1) = [首行行首, 末行行末)
//   读数格式经 ImPlot 的 user data 取轴: 只用下面的常量 (活过 EndPlot)

#include "implot.h"
#include "lib/base/time/Date.hpp"
#include "lib/rule/AClock.hpp"
#include "lib/rule/Geo.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <iterator>

namespace kit {

// 全日刻度 (钟点): 连续竞价起 / 10:30 / 午休 (两端挨着, 只标 11:30) / 14:00 / 收盘
inline constexpr int kTodMarks[] = {rule::aclock::kAmOpen, rule::aclock::kAmOpen + 3600, rule::aclock::kAmClose, rule::aclock::kPmOpen + 3600, rule::aclock::kClose};

struct TodSpan {
  double a, b; // 轴上 [a, b)
};

struct TodAxis {
  int origin, unit; // 起点 (当日秒) / 坐标单位 [秒]

  double x(int clock) const { return rule::aclock::fold(clock, origin) / static_cast<double>(unit); }
  // 坐标 → 钟点 (当日秒; 钳到 [起点, 收盘], 午休点 = 13:00)
  int clock(double v) const { return rule::aclock::unfold(std::clamp(static_cast<int>(std::lround(v * unit)), 0, rule::aclock::span(origin)), origin); }
  double hi() const { return x(rule::aclock::kClose); } // 轴首恒 0
  TodSpan span(const rule::Geo &g, int t0, int t1) const { return {x(g.begin_clock(t0)), x(g.end_clock(t1))}; }
  // 钟点 c 的字: 分轴 HH:MM ⇄ 秒轴 HH:MM:SS
  int name(int c, char *buf, int size) const { return std::snprintf(buf, static_cast<size_t>(size), "%s", (unit < 60 ? base::hms(c) : base::hm(c / 60)).c_str()); }
  int text(double v, char *buf, int size) const { return name(clock(v), buf, size); }
  // 轴 ax 的读数 (默认刻度随缩放, 逐值换算)
  void fmt(ImAxis ax) const {
    ImPlot::SetupAxisFormat(ax, [](double v, char *buf, int size, void *ud) { return static_cast<const TodAxis *>(ud)->text(v, buf, size); }, const_cast<TodAxis *>(this));
  }
  // 轴 ax 的读数 + 全日刻度 kTodMarks
  void marks(ImAxis ax) const {
    constexpr int n = static_cast<int>(std::size(kTodMarks));
    double at[n];
    char s[n][16];
    const char *labels[n];
    for (int i = 0; i < n; ++i)
      at[i] = x(kTodMarks[i]), name(kTodMarks[i], s[i], static_cast<int>(sizeof(s[i]))), labels[i] = s[i];
    fmt(ax);
    ImPlot::SetupAxisTicks(ax, at, n, labels);
  }
};

inline constexpr TodAxis kTodMin{rule::aclock::kOpenCall, 60}, kTodSec{rule::aclock::kOpenCall, 1}, kTodCont{rule::aclock::kAmOpen, 60};

} // namespace kit
