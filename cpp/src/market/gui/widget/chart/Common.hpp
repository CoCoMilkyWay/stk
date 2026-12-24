// 行情图 (Chart.hpp) 的内部件 (Stock / Overlay / Spark / Chart 共用):
//   Stock = 个股图 + 日内的根 / 来源注 / 状态行; Overlay = 叠加图两种; Spark = 走势列; Chart = 各图共用的画件 (+ 时段横条 / 横轴读数)
//   个股图与叠加图同一份日内窗 IntraWindow, 叠加图与走势列同一核 overlay_path (一条的线)
#pragma once

#include "market/gui/widget/Chart.hpp"

#include <array>
#include <cassert>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace market::gui::detail {

inline constexpr double kBody = 0.35; // 蜡烛 / 额柱 / 净流入柱半宽 [槽]
// 图的档 (档位条): 名 + 日数 (日内 / 叠加图 = 日轴日数, K 线 = 窗口交易日)
struct ChartSpan {
  const char *name;
  int days;
};
inline constexpr ChartSpan kIntraSpans[] = {{"1日", 1}, {"2日", 2}, {"3日", 3}, {"4日", 4}, {"5日", 5}};
inline constexpr const char *kHours[] = {"09:30", "10:30", "11:30/13:00", "14:00", "15:00"};
int amount_tick(double v, char *buf, int size, void *);

// 一张图的根: x = 第 k 日 · kSlots + 槽 (日内 = 日轴各日, K 线 = 全史各日; 无成交的槽留空; 并根 = 组中点, 每根 g 槽, g ≥ kSlots = 几日一根)
struct PlotBars {
  bool intraday = false;
  std::vector<Candle> bars;
  std::vector<double> x;
  std::vector<double> cut;     // 缺口槽的 x (升序; Bars::hole): 不画根, 线在此断开, 并根时含缺口的组整组不画
  std::vector<base::Ymd> days; // [k]
  double ref = 0;              // 涨跌幅轴基准 (末日前收); 0 = 无
  int g = 1;
  int call = -1; // 竞价的日 (Day::call) 的 k: 该日只一根竞价根 (空心, 无额); −1 = 无
  void clear() {
    bars.clear(), x.clear(), cut.clear();
    ref = 0, call = -1;
  }
  void push(const Candle &b, double at) {
    bars.push_back(b);
    x.push_back(at);
  }
  // 第 i 根是竞价根 (并根不跨日 ⇒ 并后照判)
  bool called(size_t i) const { return call >= 0 && day_at(x[i]) == call; }
  // 第 i 根实体起点 = 上一根收 (根根首尾相接); 首根 = 前收 (无 → 开)
  double from(size_t i) const { return i ? bars[i - 1].close : bars[0].ref > 0 ? bars[0].ref
                                                                               : bars[0].open; }
};

// 叠加的一条 (线): x = 日轴第 k 日 · kSlots + 槽, y = 本图口径的值 (涨跌幅 = 收对本条在日轴内首日前收的 [%], 各条同一零点, 跨日接续; 资金流 = 累计净流入);
//   缺口处一点 y = NaN, 线断开; est = 估值点 (缺口的估价, 与 x 逐点; 空 = 无), 挨着估值点的段灰画 (并进 gray). cross = 带现价十字 (只一条时): chg = 当日涨跌幅 [%] (定色), now = 末个有根的槽 x;
//   dots = 线上的成交点 (m 指进 OverlayPick::trades, 缓存键里的 picks 保活);
//   account = 账户线的读数 (与 x / y 逐点对应, 窗 = 日轴; 非账户空)
struct Overlay {
  size_t pick = 0; // 本帧 picks 下标 (不进线的键: 取线后写)
  std::string name;
  ImVec4 col;
  std::vector<double> x, y;
  std::vector<bool> est;
  bool cross = false;
  double peak = 0; // 最大绝对值 (对称纵轴)
  double chg = 0;
  double now = 0;
  std::vector<TradeDot> dots;
  std::vector<EquityPt> account;
  std::vector<double> open;  // [日轴] 当日开盘处的值 (涨跌幅 = 开盘价, 资金流 = 前一日末累计; NaN = 该日无根): 走势格按日分红绿的基准
  std::vector<uint8_t> gray; // [x] 该点前一段灰画 (Line24::gray): 墙钟上本标的不交易 / 挨着估值点 (kGrayHold); 都没有 = 空
  Path24 path;               // 画法的段 (建线时一次定, 每帧只画): 彩 ⇄ 灰 (split24)
};
// 一条叠加线的公共输入: 口径 / 只一条
struct OverlayCtx {
  const OverlayAxis &ax;
  bool one;
};

// 各日挂到同一日轴, 价与前收前复权到末个有根日. K 线取整根, 涨跌幅线取收, 排序只取首日前收与末价.
struct IntraWindow {
  struct Row {
    size_t k;
    MinuteView bars;
    double adj;
    float ref;
    float price(float p) const { return static_cast<float>(p * adj); }
  };
  std::array<Row, kTailDays> rows;
  size_t n = 0;

  IntraWindow(const Source &src, std::span<const base::Ymd> days) {
    assert(days.size() <= rows.size());
    src.each_minute_day(days, [&](size_t k, size_t i, MinuteView b) {
      assert(b.slots() == kSlots);
      rows[n++] = {k, b, src.adj(i), src.candle(i).ref};
    });
    if (n) {
      const double end = rows[n - 1].adj;
      for (Row &r : std::span(rows).first(n))
        r.adj /= end, r.ref = r.price(r.ref);
    }
  }
  std::span<const Row> days() const { return std::span(rows).first(n); }
  double base() const { return n ? rows[0].ref : 0; }
};

// ---- 个股图 (chart/Stock.cpp) ----
// 来源注 (个股 / 篮子同一行) 写进 buf; 当日在日脊之后却接不上 → true
bool coverage(const PriceView &v, const StockLive *y, char *buf, size_t size);
// 状态行 (个股图 / 叠加图同一条; 点开常驻, 可手动刷新快照 = mk.kick); after = 接在上一项行尾
void status_line(app::MarketHub &mk, bool after);

// ---- 叠加图 (chart/Overlay.cpp) ----
// 一条的线 (叠加图 / 走势格同一核); false = 不画
bool overlay_path(const OverlayCtx &cx, const OverlayPick &p, const Source &src, const Clock24 *ck, Overlay &l);
double overlay_last(const OverlayAxis &ax, const Source &src, const Clock24 *ck);

// ---- 时段横条 (chart/Draw.cpp) ----
// 时段横条一条的高
float lane_h();
// 时段横条 (日内栏 / 走势格悬停图的下方): 横轴 = 图的 [x0, x1] 经 ck 的显示轴, 自 p0 起宽 w; on = 画的时段
void session_lanes(const Clock24 &ck, double x0, double x1, ImVec2 p0, float w, const SessionSet &on);
// 此刻在其时段内的时段 (竞价 / 连续 / 休都算, 盘前盘后不算)
SessionSet sessions_now();

} // namespace market::gui::detail
