// 行情的根: 槽代数 + 一根 (Cell / Candle) + 一日分钟根 (Bars) 及其紧凑形 (Slot 列 / A股轴日 Packed) + 分钟涨跌法的资金流 (各处同一份)
//
// 分钟槽 = 所挂时段轴 (Axis.hpp) 的槽: 一交易日 N 根, 标号 = bar 结束分钟; 个股 / 篮子 / 账户恒 A股轴 (kSlots = 240 根,
//   标号 09:31 … 11:30, 13:01 … 15:00, 新浪 / bar1m / L_1min 同一标号; 开盘集合竞价并入首根), 外盘挂本所的轴.
//   A 股的时间坐标 → 槽只经槽代数 (label_slot / sec_slot / row_slot); 各源按时间序 add ⇒ 竞价先于首根.
// 一根 = 开 高 低 收 额 + 量 (有无成交只看额; 量只个股当日的根有: 实盘特征的源, 篮子 / 账户 / 外盘 / 紧凑形恒 0); 历史 / 当日 / 篮子 / 账户 / 外盘同一形.
// 前收: 日根自带 ref (个股 = 交易所前收, 篮子 = 前日点位), 分钟根取同日日根的; 涨跌一律对 ref.
// 资金流 (分钟涨跌法): 一只逐个有成交的分钟, 收 > 上一分钟收 (首个对前收) → 该分钟额记入, < → 记出, 平 → 随上一分钟的方向
//   (之前无方向 = 不计; tick_dir). 篮子 = 成员之和 (不加权, 见 Fold.hpp). 首 / 末根 (开收盘集合竞价) 单列, 计不计由用处定 (DayFlow::of);
//   日摘要 DayFlow 随日根 (Candle::flow) 走, 历史 / 当日同一字段.
// 紧凑形 (价格库落盘 / 全史 Series 的分钟同一格式, 读时解码; 一轴一日 = 该轴槽数个 Slot): 一槽 = 开 高 低 收 (u16: 当日价基 lo + q × 步长 step) + log1p(额) × 2048 (u16)
//   + 净流入 / 额 × 32767 (i16); 收 = kNoBar 即无根. 步长: f16 口径 (个股) = 价基的 f16 步长, 容不下当日振幅则倍之 ⇒ f16 价逐位还原
//   (库段与特征 / 标签一致); 否则 = 振幅 / 65534 (篮子 / 账户)
#pragma once

#include "features/engine/schema/TimeIndex.hpp"
#include "lib/base/time/Date.hpp"
#include "market/engine/quote/base/Axis.hpp"

#include <algorithm>
#include <bitset>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace market::quote {

inline constexpr int kSlots = axis_def(AxisId::A).slots; // A股轴的槽数 (个股 / 篮子 / 账户)
inline constexpr int kSettle = 90;                       // 定稿延迟 [s]: 标号不晚于 "此刻 − kSettle" 的根不再变 (新浪 A 股 / 外盘两路同一个; 刚过去那根还会被修正)

// ---- 槽代数: 三种时间坐标 → 槽 ----
inline constexpr int kAmSlots = (rule::aclock::kAmClose - rule::aclock::kAmOpen) / 60; // 上午的槽数 (午休前末槽 = kAmSlots − 1)
// 槽 → 标号 (hh · 60 + mm)
constexpr int slot_label(int s) { return axis_label(AxisId::A, s); }
// 标号 → 槽; 不是交易分钟 → -1
constexpr int label_slot(int m) { return axis_slot(AxisId::A, m); }
// 快照时刻 (当日秒) → 所在根: 竞价并入首根, 午休并入 11:30, 收盘后并入 15:00
constexpr int sec_slot(int sec) {
  const int s = rule::aclock::fold(sec, rule::aclock::kAmOpen) / 60;
  return rule::aclock::phase_of(sec) == rule::aclock::kPhaseLunch ? kAmSlots - 1 : s < kSlots ? s
                                                                                              : kSlots - 1;
}
static_assert(slot_label(kAmSlots) == rule::aclock::kPmOpen / 60 + 1 && label_slot(rule::aclock::kAmClose / 60) == kAmSlots - 1 && sec_slot(rule::aclock::at(12, 0)) == kAmSlots - 1 &&
              sec_slot(rule::aclock::kOpenCall) == 0 && sec_slot(rule::aclock::kClose + 60) == kSlots - 1);
// L_1min 行 (= Bar1mDay 行) → 槽: 行 [0, 15) 竞价段与行 15 (09:30 那分钟) 同归首根
constexpr int row_slot(size_t t) { return t <= features::kOpenBinMinutes ? 0 : static_cast<int>(t - features::kOpenBinMinutes); }
static_assert(features::kTradeMinutesPerDay - features::kOpenBinMinutes == static_cast<size_t>(kSlots));

// ---- 多日横轴 (行情各图 / Lines / CTA / Clock24 同一编码): x = 日下标 k · kSlots + 槽; 日 k 占 [k · kSlots + kEdge, (k + 1) · kSlots + kEdge) ----
inline constexpr int kLastSlot = kSlots - 1; // 末根 (收盘集合竞价并入)
inline constexpr double kEdge = -0.5;        // 日界的槽坐标 (首槽前半格; 前收点 / 日界线 / 横轴两端同落于此)
constexpr double slot_x(size_t k, double s) { return static_cast<double>(k * static_cast<size_t>(kSlots)) + s; }
constexpr double day_edge(size_t k) { return slot_x(k, kEdge); }
// x 所在日 (轴外 = 越界的下标, 可负) / x 处就近的槽 (截到 [0, kSlots))
inline long day_at(double x) { return static_cast<long>(std::floor((x - kEdge) / kSlots)); }
inline int slot_at(double x) { return static_cast<int>(std::clamp(std::lround(x) - day_at(x) * kSlots, 0L, static_cast<long>(kLastSlot))); }

// 一根的值
struct Cell {
  float open = 0, high = 0, low = 0, close = 0;
  double amount = 0; // [元]
  double volume = 0; // [股] (只个股当日的根)
  bool operator==(const Cell &) const = default;
};

// 一根的规整: 开 / 高 / 低缺 (≤ 0 / NaN) → 收
constexpr Cell cell(float o, float h, float l, float c, double a, double v = 0) { return {o > 0 ? o : c, h > 0 ? h : c, l > 0 ? l : c, c, a, v}; }
// 有成交: 额与收皆正
constexpr bool traded(const Cell &c) { return c.amount > 0 && c.close > 0; }
// 价 × a (额不动)
constexpr Cell scaled(Cell c, double a) {
  c.open = static_cast<float>(c.open * a), c.high = static_cast<float>(c.high * a);
  c.low = static_cast<float>(c.low * a), c.close = static_cast<float>(c.close * a);
  return c;
}

// 一段的资金流 [元]: 净流入 / 成交额; amount 0 = 无根
struct Flow {
  double net = 0, amount = 0;
};
// 一日的资金流摘要 (大范围按日读, 不碰分钟根): 全日 + 其中首 / 末两根 (开收盘集合竞价); amount 0 = 当日无分钟根
struct DayFlow {
  float net = 0, amount = 0, edge_net = 0, edge_amount = 0;
  // ends = 计入首 / 末两根
  Flow of(bool ends) const { return ends ? Flow{net, amount} : Flow{static_cast<double>(net) - edge_net, static_cast<double>(amount) - edge_amount}; }
  bool operator==(const DayFlow &) const = default;
};

// 一根带日: 日根 / 绘图的分钟根; ref = 所在日前收 (0 = 无); flow = 日根的当日资金流摘要 (分钟根不用)
struct Candle : Cell {
  base::Ymd date = 0;
  float ref = 0;
  DayFlow flow;
  bool operator==(const Candle &) const = default;
};

// 槽位集 (各轴同一宽: 槽数的上界)
using SlotBits = std::bitset<kMaxSlots>;
// 一个标的一日的分钟根: 所挂轴的槽数格稠密, has = 有成交的根, hole = 缺口 (当日: 快照没盯住、分钟 K 尚未补到; 有无成交未知; 恒无 has);
//   guess ⊂ hole = 缺口里的估值 (cell = 估价, 无额; 只供画价格路径, 资金流 / K 线照当缺口)
struct Bars {
  AxisId axis = AxisId::A;
  SlotBits has, hole, guess;
  std::vector<Cell> cell = std::vector<Cell>(kSlots);
  std::vector<double> net = std::vector<double>(kSlots); // 各根净流入 [元]: 篮子 = 成员之和 (Fold), 个股 = 本只 (TickFlow)

  int slots() const { return static_cast<int>(cell.size()); }
  // 换挂轴 x (格按其槽数重开, 标记清空)
  void on(AxisId x) {
    axis = x;
    cell.assign(static_cast<size_t>(axis_def(x).slots), Cell{}), net.assign(cell.size(), 0.0);
    has.reset(), hole.reset(), guess.reset();
  }
  // 清空: 无根 / 无缺口 / 无估值, 净流入 0 (格不动)
  void clear() { has.reset(), hole.reset(), guess.reset(), std::ranges::fill(net, 0.0); }
  // 并入槽 s: 开取先, 高 / 低取极, 收取后, 额 / 量相加
  void add(int s, const Cell &c) {
    Cell &b = cell[static_cast<size_t>(s)];
    if (!has[static_cast<size_t>(s)]) {
      b = c;
      has.set(static_cast<size_t>(s));
      return;
    }
    b.high = std::max(b.high, c.high);
    b.low = std::min(b.low, c.low);
    b.close = c.close;
    b.amount += c.amount;
    b.volume += c.volume;
  }
};

// 一个标的一个交易日 (当日 / 合成的一日 / 账户的一日); candle.date 0 = 无
//   当日另带: prev = 所挂轴上的前一交易日 (接续判据: = 全史覆盖到的末日才接, 见 Quote.hpp Source) /
//   call = 开盘集合竞价撮合段 (尚无成交): 日根与首根 = 虚拟匹配价 (无额), 首笔成交起由真实的根取代 /
//   auction = 个股 9:25 撮合那一笔 (价 / 额 / 量; 已含在首根里, 实盘特征拆成 L_1min 行 10; 撮合时没有快照盯住 = 无额)
struct Day {
  Candle candle; // 日根 (ref = 前收; flow = bars 的摘要)
  Bars bars;     // 分钟根
  base::Ymd prev = 0;
  bool call = false;
  Cell auction;
  bool operator==(const Day &other) const;
};
// 各路当日逐键沿用上一份 (内容不变不换指针): was 与 now 同值 (无根的格不比) → was, 否则 now 另存一份
std::shared_ptr<const Day> keep_day(const std::shared_ptr<const Day> &was, const Day &now);

// ---- 紧凑形 (见文件头) ----
struct Slot {
  uint16_t o, h, l, c, a;
  int16_t n;
};
inline constexpr uint16_t kNoBar = 0xFFFF;
// A股轴一日的紧凑分钟根 (价格库落盘的定长格)
struct Packed {
  Slot s[kSlots];
};
// 一日的价基 / 步长
struct Scale {
  float lo = 0, step = 0;
  float price(uint16_t q, double a) const { return static_cast<float>((lo + static_cast<float>(q) * step) * a); }
  bool operator==(const Scale &) const = default;
};
// b (各根净流入 net) → m (b 的槽数个); half = f16 口径 (个股). 返回价基 / 步长
Scale pack(const Bars &b, std::span<const double> net, bool half, std::span<Slot> m);
inline Scale pack(const Bars &b, std::span<const double> net, bool half, Packed &m) {
  assert(b.axis == AxisId::A);
  return pack(b, net, half, std::span<Slot>(m.s));
}
// 一槽 (须有根) → 一根, 价 × a / 净流入 [元]
Cell unpack(const Slot &x, Scale k, double a);
double unpack_amount(const Slot &x);
double unpack_net(const Slot &x);

// 一日紧凑根的视图: p 指向本轴槽数个根, a 为存价到报价的倍数 (篮子 = 前日点位).
struct Mins {
  const Slot *p = nullptr;
  Scale k;
  double a = 1;
  AxisId axis = AxisId::A;
};
// 历史按槽解码, 当日直接读. 篮子合成、账户回放和绘图共用.
struct MinuteView {
  Mins packed;
  const Bars *live = nullptr;
  explicit operator bool() const { return live || packed.p; }
  int slots() const { return live ? live->slots() : axis_def(packed.axis).slots; }
  bool has(size_t s) const { return live ? live->has[s] : packed.p && packed.p[s].c != kNoBar; }
  bool hole(size_t s) const { return live && live->hole[s]; }
  bool guess(size_t s) const { return live && live->guess[s]; }
  Cell cell(size_t s) const { return live ? live->cell[s] : unpack(packed.p[s], packed.k, packed.a); }
  float close(size_t s) const { return live ? live->cell[s].close : packed.k.price(packed.p[s].c, packed.a); }
  double net(size_t s) const { return live ? live->net[s] : unpack_net(packed.p[s]); }
};

// 分钟涨跌法的方向: 收 > 上一价 → +1, < → −1, 平 → 随上一方向 dir (之前无方向 = 0, 不计)
constexpr int tick_dir(double close, double price, int dir) {
  return close > price ? 1 : close < price ? -1
                                           : dir;
}
// 个股当日缺口的估值 (按最可能的路径): 各段缺口 [l, h] 自段前末收 (首根前 = 今开 open, 无 → 前收 ref) 起,
//   段后有根 → 按槽线性走到段后首根收, 段后无根 → 持平; 起点价 ≤ 0 → 不估
void guess_holes(Bars &b, float open, float ref);
// 个股净流入: [0, at) 的接续。活动槽反复覆盖时不做浮点减法, 补改落在前缀里才重走。
struct TickFlow {
  int at = 0, dir = 0;
  int end = kSlots; // 已算的尾界 (补根可能超前于快照); 首次覆盖整列
  double price = 0, net = 0, amount = 0;
  // 生成逐槽净流入与日摘要, 留下 [0, split) 的接续。历史一次算完, 当日推进到活动槽前。
  DayFlow update(const Bars &b, float base, std::span<double> out, int split = kSlots, int changed_end = kSlots);
};
// 篮子已逐根合好净流入, 只取摘要
DayFlow day_flow(const Bars &b);

} // namespace market::quote
