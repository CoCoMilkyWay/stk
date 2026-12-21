// 时段轴 (各所统一框架, A 股只是其中一条): 轴 = 本地钟 + 一组交易段 → 每交易日 N 槽
//   槽 = 段内一分钟, 标号 = bar 终点; 段的时刻 = 本地钟自交易日 0 点起的分 (可负 = 归本日的前一日夜盘 / 尾段, 可过 24 时 = 归本日的次日凌晨)
//   夜盘段 (AxisSeg::night) 的 0 点 = 前一工作日的次日 0 点: 周一的夜盘 = 上周五 21:00 起; 有夜盘段的轴周六日不是交易日
//     (内地节前无夜盘 ⇒ 节后首日的夜盘段自然无根, 无须日历)
//   段首之前那一分不在轴上 (竞价) 的根并入段首槽 (foreign_day; 同 A 股开盘竞价并入首槽)
//   一品种挂一条轴 (A 股 / 篮子 / 账户恒 A股轴; 外盘见 ForeignDef::axis); 落盘一轴一格式 (日 × N 槽), 显示一律经 "槽 → 墙钟"
#pragma once

#include "lib/base/time/Date.hpp"
#include "lib/rule/AClock.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>

namespace market::quote {

// 交易所的本地钟 (各处时刻都写本地钟, 换北京时间只经 tz_shift). 夏令规则四种 (无 / 南半球 / 欧 / 美), 余为固定偏移:
//   北京 (内地 / 港 / 台 / 新 / 马) / 东京 (韩 / 日) / 雅加达 / 孟买 / 悉尼 (南半球夏令) / 伦敦 (欧夏令) / 法兰克福 (同伦敦 +1) / 纽约 (美夏令) / 芝加哥 (同纽约 −1) / 圣保罗
enum class Tz : uint8_t { Beijing,
                          Tokyo,
                          Jakarta,
                          Mumbai,
                          Sydney,
                          London,
                          Frankfurt,
                          NewYork,
                          Chicago,
                          SaoPaulo };
enum class TzRule : uint8_t { None,
                              South, // 南半球: 10 月首周日 ~ 4 月首周日
                              Eu,    // 3 月末周日 ~ 10 月末周日
                              Us };  // 3 月第二周日 ~ 11 月首周日
// 钟表 [Tz]: 标准时 (非夏令) 本地 → 北京的偏移 [分] / 夏令规则 (夏令时偏移少 60)
struct TzDef {
  int shift;
  TzRule rule;
};
inline constexpr TzDef kTzDefs[] = {{0, TzRule::None}, {-60, TzRule::None}, {60, TzRule::None}, {150, TzRule::None}, {-120, TzRule::South}, {480, TzRule::Eu}, {420, TzRule::Eu}, {780, TzRule::Us}, {840, TzRule::Us}, {660, TzRule::None}};
constexpr const TzDef &tz_def(Tz z) { return kTzDefs[static_cast<size_t>(z)]; }
// 本地日 d 的本地钟分钟 → 北京时间的偏移 [分]. 各钟各按本规则换算即自然正确:
//   夏令按日粒度 (各国都在周日凌晨切, 各所周日休市; 周日开市的 CME 18:00 / 外汇 17:00 纽约都在切换之后开);
//   欧美错位 (3 月美先切欧后切, 中间 2 ~ 3 周; 10 / 11 月欧先回美后回, 中间 1 周: 这几周纽约 − 伦敦 = 4 小时) 与南半球反向同理, 无须另处理;
//   跟别国调时段的所须挂到被跟的钟上 (巴交所收盘钉纽约 16:00 / 外汇周开周收钉纽约 17:00)
int tz_shift(Tz z, base::Ymd d);

enum class AxisId : uint8_t { A,      // A 股 / 中金所股指: 09:30–11:30 · 13:00–15:00 (开盘竞价并入首槽)
                              Bond,   // 中金所国债: 09:30–11:30 · 13:00–15:15
                              Inner,  // 国内商品: 夜盘 (前一工作日) 21:00–次日 02:30 · 09:00–10:15 · 10:30–11:30 · 13:30–15:00
                              Hk,     // 港股现货: 09:30–12:00 · 13:00–16:10 (16:00 起收盘竞价)
                              Tw,     // 台股: 09:00–13:30 (13:25 起收盘竞价)
                              Kr,     // 韩股: 09:00–15:30 (东京钟; 15:20 起收盘竞价)
                              Au,     // 澳股: 10:00–16:10 (悉尼钟; 16:00 起收盘竞价)
                              In,     // 印股: 09:15–15:30 (孟买钟)
                              Id,     // 印尼: 09:00–12:00 · 13:30–16:00 (雅加达钟; 周五 09:00–11:30 · 14:00–16:00; 15:50 起收盘竞价)
                              Eu,     // 欧股: 09:00–17:30 (法兰克福钟; 伦交所 08:00–16:30 伦敦 = 同一段)
                              Br,     // 巴股: 10:00–18:00 (圣保罗钟; 收盘随美国夏令: 美冬 18:00 / 美夏 17:00, 末 60 槽空着)
                              Us,     // 美股: 09:30–16:00 (纽约钟)
                              FullNy, // 全天 · 纽约切点 17:00 (CME / CBOT / NYMEX / COMEX / ICE US / CFE / 外汇 / 伦敦金银)
                              FullLd, // 全天 · 伦敦切点 23:00 (ICE EU / LME / ICE Endex)
                              FullBj, // 全天 · 北京切点 06:00, 本日 06:00 起 (港期所 / 新交所 / 马衍所 / 大阪所: 日盘 + 其后的夜盘归本日)
                              FullUtc // 全天 · UTC 0 点 = 北京 08:00 起 (数字币)
};
inline constexpr int kAxisSegs = 4;
struct AxisSeg {
  int a = 0, b = 0;   // [a, b) 本地钟分 (自交易日 0 点起)
  bool night = false; // 夜盘段: 0 点 = 前一工作日的次日 0 点
};
struct AxisDef {
  const char *name;
  Tz tz;
  std::array<AxisSeg, kAxisSegs> seg; // 升序, 空段 (a == b) 在后
  int slots;                          // = 各段长之和
};
// 编译期一张 (行序同 AxisId); A股轴 = 时段表 (lib/rule/AClock.hpp) 自连续竞价起去掉午休
inline constexpr AxisDef kAxes[] = {
    {"A股", Tz::Beijing, {{{rule::aclock::kAmOpen / 60, rule::aclock::kAmClose / 60}, {rule::aclock::kPmOpen / 60, rule::aclock::kClose / 60}}}, rule::aclock::span(rule::aclock::kAmOpen) / 60},
    {"中金债", Tz::Beijing, {{{570, 690}, {780, 915}}}, 255},
    {"内商", Tz::Beijing, {{{-180, 150, true}, {540, 615}, {630, 690}, {810, 900}}}, 555},
    {"港股", Tz::Beijing, {{{570, 720}, {780, 970}}}, 340},
    {"台股", Tz::Beijing, {{{540, 810}}}, 270},
    {"韩股", Tz::Tokyo, {{{540, 930}}}, 390},
    {"澳股", Tz::Sydney, {{{600, 970}}}, 370},
    {"印股", Tz::Mumbai, {{{555, 930}}}, 375},
    {"尼股", Tz::Jakarta, {{{540, 720}, {810, 960}}}, 330},
    {"欧股", Tz::Frankfurt, {{{540, 1050}}}, 510},
    {"巴股", Tz::SaoPaulo, {{{600, 1080}}}, 480},
    {"美股", Tz::NewYork, {{{570, 960}}}, 390},
    {"全天纽", Tz::NewYork, {{{-420, 1020}}}, 1440},
    {"全天伦", Tz::London, {{{-60, 1380}}}, 1440},
    {"全天京", Tz::Beijing, {{{360, 1800}}}, 1440},
    {"全天币", Tz::Beijing, {{{480, 1920}}}, 1440},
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

// 轴 x 的槽 s 所在的段
constexpr const AxisSeg &axis_seg(AxisId x, int s) {
  for (const AxisSeg &g : axis_def(x).seg) {
    if (s < g.b - g.a)
      return g;
    s -= g.b - g.a;
  }
  return axis_def(x).seg.back();
}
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
// 标号 m (本地钟分, 自交易日 0 点起) 落在轴 x 前一日 / 本日 / 次日的槽上 (全天轴的段首 = 前一日的末槽)
constexpr bool axis_covers(AxisId x, int m) {
  for (int d = -1; d <= 1; ++d)
    if (axis_slot(x, m + d * 1440) >= 0)
      return true;
  return false;
}
static_assert(axis_label(AxisId::A, 0) == 9 * 60 + 31 && axis_label(AxisId::A, 239) == 15 * 60 && axis_slot(AxisId::A, 13 * 60 + 1) == 120, "A股轴: 240 槽, 标号 09:31 … 11:30, 13:01 … 15:00");
static_assert(axis_covers(AxisId::FullNy, -420) && !axis_covers(AxisId::Hk, 570) && !axis_covers(AxisId::Inner, -180), "段首之前那一分: 全天轴在轴上, 余不在");
// 轴 x 有夜盘段 (⇒ 周六日不是其交易日)
constexpr bool axis_night(AxisId x) {
  for (const AxisSeg &g : axis_def(x).seg)
    if (g.night)
      return true;
  return false;
}
// 日 d 是轴 x 的交易日 (自然日; 有夜盘段的轴除去周六日, 假日照算, 其窗内无根)
inline bool axis_trades(AxisId x, base::Ymd d) { return !axis_night(x) || base::weekday_of(d) < 5; }
// 交易日 d 的本地 0 点的墙钟绝对分 (北京时间, 自 1970-01-01 0 点)
inline double axis_zero(AxisId x, base::Ymd d) { return static_cast<double>(base::to_days(d).time_since_epoch().count()) * 1440 + tz_shift(axis_def(x).tz, d); }
// 交易日 d 的夜盘段 0 点相对本日 0 点 [分]: 周一 = 上周六 0 点 (夜盘起于上周五 21:00), 余 = 本日
inline int axis_back(base::Ymd d) { return base::weekday_of(d) == 0 ? -2 * 1440 : 0; }
// 轴 x 交易日 d 的槽 s → 墙钟绝对分 (北京时间, 自 1970-01-01 0 点; bar 终点)
inline double axis_wall(AxisId x, base::Ymd d, int s) { return axis_zero(x, d) + axis_label(x, s) + (axis_seg(x, s).night ? axis_back(d) : 0); }
// 轴 x 交易日 d 的窗 (墙钟绝对分): 首槽起点 / 末槽标号
inline double axis_open(AxisId x, base::Ymd d) { return axis_wall(x, d, 0) - 1; }
inline double axis_close(AxisId x, base::Ymd d) { return axis_wall(x, d, axis_def(x).slots - 1); }

} // namespace market::quote
