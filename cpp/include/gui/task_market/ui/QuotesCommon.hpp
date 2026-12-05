// 行情图 (QuotesPanel.hpp) 的内部件 (QuotesStock / QuotesOverlay / QuotesSession / QuotesSpark 共用):
//   QuotesStock = 个股图 + 日内的根 / 来源注 / 状态行; QuotesOverlay = 叠加图两种 + 成交点; QuotesSession = 时段 / 横轴读数; QuotesSpark = 走势列
//   个股图与叠加图同一份日内的根 intra_bars, 叠加图与走势列同一核 overlay_path (一条的线)
#pragma once

#include "gui/task_market/ui/QuotesPanel.hpp"

#include <cmath>
#include <cstdint>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Market {

inline constexpr ImVec4 kRule(0.55f, 0.55f, 0.55f, 0.45f);                                       // 日界 / 前收 / 0 轴
inline constexpr ImVec4 kCross(0.85f, 0.85f, 0.85f, 1.f), kCrossLine(0.85f, 0.85f, 0.85f, 0.5f); // 十字光标: 标签底 / 线
inline constexpr float kTagScale = 0.8f;                                                         // 图内标小字字号 (× 字体)
inline constexpr double kBody = 0.35;                                                            // 蜡烛 / 额柱 / 净流入柱半宽 [槽]
// 图的档 (档位条): 名 + 日数 (日内 / 叠加图 = 日轴日数, K 线 = 窗口交易日)
struct ChartSpan {
  const char *name;
  int days;
};
inline constexpr ChartSpan kIntraSpans[] = {{"1日", 1}, {"2日", 2}, {"3日", 3}, {"4日", 4}, {"5日", 5}};

// 一张图的根: x = 第 k 日 · kSlots + 槽 (日内 = 日轴各日, K 线 = 全史各日; 无成交的槽留空; 并根 = 组中点, 每根 g 槽, g ≥ kSlots = 几日一根)
struct PlotBars {
  bool intraday = false;
  std::vector<Candle> bars;
  std::vector<double> x;
  std::vector<double> cut;     // 缺口槽的 x (升序; Bars::hole): 不画根, 线在此断开, 并根时含缺口的组整组不画
  std::vector<bool> est;       // [bars] 估值根 (缺口的估价, Bars::guess; 只 intraday 带估值时收, 否则空)
  std::vector<misc::Ymd> days; // [k]
  double ref = 0;              // 涨跌幅轴基准 (末日前收); 0 = 无
  int g = 1;
  int call = -1; // 竞价的日 (Day::call) 的 k: 该日只一根竞价根 (空心, 无额); −1 = 无
  void push(const Candle &b, double at) {
    bars.push_back(b);
    x.push_back(at);
  }
  // 第 i 根是竞价根 (并根不跨日 ⇒ 并后照判)
  bool called(size_t i) const { return call >= 0 && static_cast<long>(std::floor((x[i] + 0.5) / kSlots)) == call; }
  // 第 i 根实体起点 = 上一根收 (根根首尾相接); 首根 = 前收 (无 → 开)
  double from(size_t i) const { return i ? bars[i - 1].close : bars[0].ref > 0 ? bars[0].ref
                                                                               : bars[0].open; }
};

// 叠加的一条 (线): x = 日轴第 k 日 · kSlots + 槽, y = 本图口径的值 (涨跌幅 = 收对本条在日轴内首日前收的 [%], 各条同一零点, 跨日接续; 资金流 = 累计净流入);
//   缺口处一点 y = NaN, 线断开; est = 估值点 (缺口的估价, 与 x 逐点; 空 = 无), 挨着估值点的段淡色画. cross = 带现价十字 (只一条时): chg = 当日涨跌幅 [%] (定色), now = 末个有根的槽 x;
//   dots = 线上的成交点 (m 指进 OverlayPick::trades, 缓存键里的 picks 保活);
//   acct = 账户线的读数 (与 x / y 逐点对应, 窗 = 日轴; 非账户空)
struct Overlay {
  size_t pick = 0; // picks 下标
  std::string name;
  ImVec4 col;
  std::vector<double> x, y;
  std::vector<bool> est;
  bool cross = false;
  double chg = 0;
  double now = 0;
  std::vector<TradeDot> dots;
  std::vector<EquityPt> acct;
  std::vector<double> open;  // [日轴] 当日开盘处的值 (涨跌幅 = 开盘价, 资金流 = 前一日末累计; NaN = 该日无根): 走势格按日分红绿的基准
  std::vector<uint8_t> gray; // [x] 墙钟: 该点前一段本标的不交易 (Line24::gray, 灰画; A 股钟空)
  // 画法的段 (segs 一次定, 每帧只画): 有估值点时 ry = 实线 (估值点 NaN, 只连两个真点) / ey = 挨着估值点的段 (其余 NaN, 淡画); 无估值点两者空 (实线 = y)
  //   gx / gy = 不交易的段 (gray24; 淡灰, NaN 断开); cx / cy = 实线去掉不交易的段 (live24; 彩线不压在灰段下)
  std::vector<double> ry, ey, gx, gy, cx, cy;
};
// 一张叠加图 (或一格走势) 的公共输入: 本帧 (价格库已发布; 账户前复权净资产与回撤 / 外盘 24h 原始根) / 口径 (日轴: 各条按日落位, 某条缺的日留空, 当日未接上 → 当日空;
//   资金流单位 / 开收盘) / 只一条
struct OverlayCtx {
  const Frame &f;
  const OverlayAxis &ax;
  bool one;
};

// ---- 个股图 (QuotesStock.cpp) ----
// 日内的根 (个股日内图 / 涨跌幅线同一份): 日轴 days 各日的分钟; guess = 带估值的缺口收作估值根
void intra_bars(const Source &src, std::span<const misc::Ymd> days, PlotBars &s, bool guess);
// 来源注 (个股 / 篮子同一行) 写进 buf; 当日在日脊之后却接不上 → true
bool coverage(const PriceView &v, const Live *y, char *buf, size_t size);
// 状态行 (个股图 / 叠加图同一条); after = 接在上一项行尾
void status_line(const Frame &f, bool after);

// ---- 叠加图 (QuotesOverlay.cpp) ----
// 一条的线 (叠加图 / 走势格同一核); false = 不画
bool overlay_path(const OverlayCtx &cx, const OverlayPick &p, const Source &src, const Clock24 *ck, Overlay &l);

// ---- 时段 / 横轴读数 (QuotesSession.cpp) ----
// 时段横条一条的高
float lane_h();
// 时段横条 (日内栏 / 走势格悬停图的下方): 横轴 = 图的 [x0, x1] 经 ck 的显示轴, 自 p0 起宽 w; on = 画的市场
void session_lanes(const Clock24 &ck, double x0, double x1, ImVec2 p0, float w, const MktSet &on);
// 此刻在其时段的市场 (A 股 = 开盘竞价至收盘; 其余只算常规 / 竞价)
MktSet mkts_now();
// 横轴读数 → (日, 时刻 hh · 60 + mm): 墙钟绝对分 w / A 股钟 x (日轴 days 第 k 日的槽标号) / 按图的横轴 (ck = 墙钟, nullptr = A 股钟)
std::pair<misc::Ymd, int> wall_when(double w);
std::pair<misc::Ymd, int> slot_when(double x, const std::vector<misc::Ymd> &days);
std::pair<misc::Ymd, int> when_of(double x, const std::vector<misc::Ymd> &days, const Clock24 *ck);

} // namespace GUI::Market
