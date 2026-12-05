// 行情图 (个股图 + 叠加图; 两者同一套根 / 日内日轴 / 来源注 / 新浪补分钟条), 数据 = 全史 Series + 当日 Day (见 Quote.hpp);
//   一个标的的源 Source 只经本帧 Frame::of 取 (QuoteHub::now; 叠加图 / Lines 右表 / ASSET 表同一查法); 状态行 = QuoteHub::wait
//   个股 = ASSET 右栏 (Live 持仓页右栏同一面板): 选中标的 (Want), 日内 (右挂盘口: 当日最新快照五档) + K 线;
//   叠加图 (OverlayState; 两种 OverlayKind 同一入口 RenderOverlay, 同一份选中 / 首行工具): 条 = 篮子线 / 个股 (右表点中的成分股: 个股历史 + 新浪当日);
//     y 以 0 轴居中 (上下对称); 刻度区全空: 横网格 (含 0 轴) y 值小字内标在右壁, 线名小字贴线尾; 不画量, 读数看十字光标;
//     涨跌幅 (NAV 日内栏) = 对首日前收的涨跌幅; 恒画收盘线, 单条另带现价十字 (虚线, 标涨跌幅 / 时刻);
//       0 轴上叠每分钟净流入 (Bars::net) 半透明红绿柱 (日轴各日, 柱高自成比例), 当日此刻所在根随快照动, 标的 = 只一条时它, 否则全A.等;
//       横轴 = 套 (OverlayState::clock, 与 NAV 主图同一份): A股 / 内商 / 亚股 / 欧股 / 美股 = 墙钟只铺该套的交易时段, 24h = 不折叠 (横轴按墙钟变换;
//         外盘 = 原始根, A 股各侧 = 休市 / 隔夜 / 午休处持平; 净流入柱只 A股横轴画); 图下方时段横条 = 选中各条所属的市场 (另可勾开);
//     累计净流入 (FLOW 页) = 自日轴首日首根起逐槽累计的净流入 (Bars::net; 占近 5 日日均成交额 % / 金额 亿元);
//   以下为个股图:
//   日内多日 (个股 / 篮子同一份) 按 Source::adj 前复权到末日 (末日真价; 篮子点位本已接续);
//   价 = 实心蜡烛 (实体 = 上一根收 → 本根收, 首根起于前收, 根根首尾相接; 额柱同色; 两侧同只画额: 库里不存量), 两图同按视野宽并根;
//     K 线 = 全史分钟 K (原价, x = 日 · kSlots + 槽), 视野宽到一根不足一日 → 日根, 再宽几日一根; 另叠均线 (按并后的根), 默认 10 年档; 悬停提示只在额图
//     十字光标随鼠标: 竖线吸附最近一根 (底轴标时刻), 横线在鼠标所在格 (价图左价 / 右涨跌幅, 额图标额)
//   注行 = 来源 (同一行: 库段 all.bar 末日 · 补段末日 · 新浪时刻 / 未接当日); 个股在库轴外 = 只画当日
//   两图各一份视野: 换标的 / 换档 / 日数变 / 双击 → 复位到该档窗口; 左键拖动 = 框选 x 段放大; y 恒随视野内的根贴合 (日内以前收居中: 0% 在 y 中间)
//     K 线滚轮 = 只缩放 x, 右端恒锚在最新一根; 日内不滚. 现价线左标价 / 右标当日涨跌幅, 日内另有前收线 (左价 / 右 0%)
//   版面恒定: 标题 / 注恒两行, 各轴刻度区按最大标签框定尺 (右轴无基准也留, 标签随出随没不撑), 图框只随窗口变; 换标的 = 新历史到齐才整体换上, 其间照画旧的
// 图的根 / 叠加图的线按源缓存 (键 = 所读各源 (持着所读的存储) + 选中 / 日轴 / 口径, 变才重建; 本标的的源不动 = 别的标的跳动不重建;
//   K 线视野的根另随视野 / 图宽), 每帧只画
// 实现按件分: QuotesStock.cpp (个股图) / QuotesOverlay.cpp (叠加图) / QuotesSession.cpp (时段 / 读数) / QuotesSpark.cpp (走势列), 内部件见 QuotesCommon.hpp
#pragma once

#include "gui/quote/QuoteHub.hpp"
#include "gui/util/Chart.hpp"     // XZoom
#include "gui/util/HoverSync.hpp" // line_at (成交点落线)
#include "gui/util/Stage.hpp"     // SparkCol

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace GUI::Market {

using namespace Quote;

// 一张图的 x 视野 (唯一真相: 每帧以 Always 设给 ImPlot, 其自带的拖动 / 滚轮 / 双击全失效, 交互只改这里)
struct QuotesView {
  double lo = 0, hi = 0;      // x 视野
  uint64_t key = 0;           // 复位键 (代 / 档 / 根数)
  float rows[2] = {3.f, 1.f}; // 价 / 量 两格的高比
  XZoom zoom;                 // 左键横向框选 (两格同画)
  bool cross = false;         // 上帧鼠标在价 / 量任一格 (十字竖线两格同画)
};

// 一个标的的两张图: 档位 + 视野
struct ChartState {
  int intraday = 0;  // 日内档 (日内 / 2日 … 5日)
  int kline = 3;     // K 线档 (周 / 月 / 年 / 10年)
  QuotesView iv, kv; // 日内 / K 线 视野
};

struct StockSeries; // 图的根 (QuotesStock.cpp)
struct StockState {
  uint32_t want = Ref::kNone;  // 要画的标的 (全局 id)
  uint32_t shown = Ref::kNone; // 在画的: want 的全历史到齐 (价格库用不了 = 只画当日) 才换上
  ChartState chart;
  std::shared_ptr<StockSeries> series; // 在画的根
};
// 每帧: 要画 id (Ref::kNone = 无) → 登记连分钟全史 (QuoteHub::want, 当场答到没到), 换了即告诉新浪 (选中标的优先补分钟); 到齐才换上, 其间照画旧的
void Want(QuoteHub &mk, StockState &st, uint32_t id);

// 叠加图两种
enum OverlayKind : int { kOverlayNone = -1,
                         kOverlayIntra, // 涨跌幅 (NAV 日内栏)
                         kOverlayFlow,  // 累计净流入 (FLOW 页)
                         kOverlays };

// 墙钟轴标时段的各市场 (一市场一张时段表, 时刻按其本地钟, 见 PlotSessions24): A 股 / 内商 (国内商品) / 亚股 (港股为代表) / 欧股 (法兰克福) / 美股 (现货) / 美期 (CME Globex)
enum SessionMkt : int { kMktA,
                        kMktInner,
                        kMktAsia,
                        kMktEu,
                        kMktUS,
                        kMktFut,
                        kMkts };
// 市场表 [SessionMkt]: 名 / 时段表的本地钟
struct MktDef {
  const char *name;
  Tz tz;
};
inline constexpr MktDef kMktDefs[kMkts] = {{"A股", Tz::Beijing}, {"内商", Tz::Beijing}, {"亚股", Tz::Beijing}, {"欧股", Tz::Frankfurt}, {"美股", Tz::NewYork}, {"美期", Tz::NewYork}};
using MktSet = std::array<bool, kMkts>; // [SessionMkt] 市场集

// 日内横轴 = 套 (非交易时段折叠; 套见 foreign.md 交易时段): A 股 = A 股钟 (一交易日 240 分钟) / 内商 / 亚股 / 欧股 / 美股 = 各 24h 天只铺该套时段 / 24h = 北京时间全天
enum ClockMode : int { kClockA,
                       kClockInner,
                       kClockAsia,
                       kClockEu,
                       kClockUS,
                       kClock24,
                       kClocks };
// 横轴表 [ClockMode]: 按钮名 / 显示轴折叠 (只铺该套的交易时段, 含竞价 / 盘前盘后; 24h = 不折叠; NAV 主图 / 日内栏 / 走势列同一份) / 所铺的市场 (SessionMkt 位集; 走势格的时段横条)
struct ClockDef {
  const char *name;
  Clock24::Fold fold;
  uint32_t mkts;
};
inline constexpr ClockDef kClockDefs[kClocks] = {
    {"A股", Clock24::Fold::A, 1u << kMktA},
    {"内商", Clock24::Fold::Inner, 1u << kMktInner},
    {"亚股", Clock24::Fold::Asia, 1u << kMktAsia},
    {"欧股", Clock24::Fold::Eu, 1u << kMktEu},
    {"美股", Clock24::Fold::US, 1u << kMktUS | 1u << kMktFut},
    {"24h", Clock24::Fold::None, (1u << kMkts) - 1},
};

struct OverlayCache; // 在画的线 (QuotesOverlay.cpp)
// 叠加图两种的档位 (Lines 右表的资金流段同一份)
struct OverlayState {
  int span[kOverlays] = {}; // [OverlayKind] 日轴档 (日内 / 2日 … 5日)
  int flow_unit = 0;        // 资金流 y: 0 = 占近 5 日日均成交额 [%], 1 = 金额 [亿元]
  bool flow_ends = false;   // 资金流计入首根 (开盘集合竞价并入) / 末根 (收盘集合竞价)
  int clock = kClockA;      // [ClockMode] 日内横轴 (NAV 主图 / 日内栏 / 右表走势列同一份; 首行横轴按钮单选): 美股 / 24h 数据仍在 A 股钟上, 横轴按墙钟变换 (Foreign.hpp Clock24)
  bool clock_set = false;   // 已按此刻所在时段定过默认横轴 (首次用到时定: A 股时段 → A 股, 美股常规 → 美股, 都不在 → 24h)
  MktSet shade{};           // 墙钟横轴下该市场的时段竖条底色 (时段下拉里勾, 默认关; 色同时段横条; 日内栏 / NAV 主图同一份)
  MktSet lane{};            // 另开的时段横条 (横条恒有选中各条所属的市场; 时段下拉里勾)
  MktSet picked{};          // 上帧涨跌幅图选中各条所属的市场 (RenderOverlay 定)
  bool foreign = false;     // 上帧涨跌幅图的选中含外盘 (由无到有 → 自动开 24h + 按此刻所在时段开竖条底色)
  std::shared_ptr<OverlayCache> cache[kOverlays];
};

// 线上的一个成交点 (日内栏 / NAV 主图的账户线同一核): 线上的位置 + 所在的档 (调用方保活)
struct TradeDot {
  double x = 0, y = 0;
  const TradeMark *m = nullptr;
};
// t 的各档落到线上 (日内栏 / NAV 主图同一核): 档的日在日轴 days (升序) 第 k 日 → x = k · kSlots + 档中间;
//   y = 线 (n 点, x 升序, pt(i) = 第 i 点; 横轴同 x) 在该处的值 (相邻点插值; 越过末点而同日 = 末点值); 首点前 / 落空 / 不可算 = 不画
template <class Pt>
std::vector<TradeDot> TradeDots(const Trades &t, std::span<const misc::Ymd> days, size_t n, const Pt &pt) {
  std::vector<TradeDot> out;
  if (n == 0)
    return out;
  const ImPlotPoint last = pt(n - 1);
  for (const TradeMark &m : t.marks) {
    const auto k = std::ranges::lower_bound(days, m.date);
    if (k == days.end() || *k != m.date)
      continue;
    const size_t di = static_cast<size_t>(k - days.begin());
    const double x = static_cast<double>(di * kSlots) + m.mid();
    const double y = x > last.x && std::floor(last.x / kSlots) == static_cast<double>(di) ? last.y : line_at(n, x, pt);
    if (std::isfinite(y))
      out.push_back({x, y, &m});
  }
  return out;
}
// 当前图里画成交点: 日内栏 = 小三角, 净买红 ▲ / 净卖绿 ▼, 大小随买卖总额 (0 → dots 里最大, 按平方根);
//   tiny (NAV 主图, 点密) = 定大的小圆点, 净买红 / 净卖绿; 返回鼠标近的一点 (图悬停且 kNearPx 内; 无 = nullptr)
const TradeDot *PlotTradeDots(std::span<const TradeDot> dots, bool tiny);
// 悬停提示里一档成交: 日 时段 · 买 / 卖合计, 再逐只
void TradeTip(const TradeMark &m);
// 悬停提示里账户线一点的读数 (NAV 主图 / 日内栏同一份): 复权净资产 / 复权回撤 (比 + 金额) / 真正回撤
void EquityTip(const EquityPt &p);

// 叠加的一条: 标的 + 线色 (ImU32) + 线名 + 线上叠的成交点 (日内栏一档) / 持仓 (只日内栏的账户线有, 其余空)
struct OverlayPick {
  Ref ref;
  uint32_t col;
  std::string name;
  std::shared_ptr<const Trades> trades;
  std::shared_ptr<const Holdings> hold;
  bool operator==(const OverlayPick &) const = default;
};

// title = 在画标的的标题 (简称 + 代码)
void RenderStockPanel(const QuoteHub &mk, StockState &st, const std::string &title);
// 日内档 span (0 = 日内 … 4 = 5日) 的日轴: 行情日及其前 span 个交易日 (升序); 当日未到 (首份 Live 前) → 空 (个股日内图 / 叠加图 / 各表走势列同一份)
std::vector<misc::Ymd> IntraDays(const QuoteHub &mk, int span);
// 时刻读数 (各图 / 提示同一写法; mn = 时刻 hh · 60 + mm, 跨日取模): "hh:mm" / "MM-DD hh:mm" (日内各图) / "YYYY-MM-DD hh:mm" (全史各图)
std::string hm(int mn);
std::string md_hm(misc::Ymd d, int mn);
std::string ymd_hm(misc::Ymd d, int mn);
// 叠加图 / 走势列的口径 (两者同一份; 变了线即重算, 与种类不相干的档位恒归零, 不白重算):
//   涨跌幅 = 横轴按墙钟变换 (Clock24; 三种横轴 = 三种折叠, 随 OverlayState::clock) ⇄ 资金流 = A 股槽 (随资金流单位 / 开收盘);
//   日轴 = 档的 IntraDays, 美股 / 24h = 同档日数的自然日 (一周 7 天; 过了今天 15:00 末日 = 明天)
struct OverlayAxis {
  OverlayKind kind = kOverlayIntra;
  std::vector<misc::Ymd> days;
  int clock = kClockA; // ClockMode (资金流恒 A 股)
  int unit = 0;        // 资金流 y 单位 (OverlayState::flow_unit; 涨跌幅恒 0)
  bool ends = false;   // 资金流计入开收盘 (涨跌幅恒否)
  bool wall() const { return kind == kOverlayIntra; }
  Clock24::Fold fold() const { return kClockDefs[clock].fold; }
  const char *suffix() const { return kind == kOverlayFlow && unit == 1 ? "亿" : "%"; } // y 单位
  bool operator==(const OverlayAxis &) const = default;
};
// kind 叠加图的口径 (st 的档位; 日轴取 mk 本帧的行情日 / 此刻)
OverlayAxis OverlayAxisOf(OverlayKind kind, const QuoteHub &mk, const OverlayState &st);
// picks 各条的 kind 叠加图, 占满当前区域 (口径 = OverlayAxisOf, 当日未接上 → 当日空 + 提示; 首行 = 日数 / 横轴按钮 + 时段下拉 + 状态行, 小一号字单列一行不压图); 篮子源未就绪 / 读取中 → 提示; 无历史又无当日的条不画;
//   各条 (与 0 轴净流入柱的标的) 登记连分钟全史, 到了才有历史日.
// hot = 白粗线画在最上的条 (picks 下标, −1 = 无; gui/util/HoverSync.hpp). 返回图上悬停的条 (鼠标 x 处纵向最近; −1 = 无)
int RenderOverlay(OverlayKind kind, QuoteHub &mk, OverlayState &st, const std::vector<OverlayPick> &picks, int hot);

inline constexpr ImVec4 kShut(0.55f, 0.55f, 0.55f, 0.3f); // 标的不交易的段 (补的持平 / 合成分钟的插值跨休市 / 末点到此刻) 的淡灰 (日内栏 / NAV 主图 / 走势格同一色)

// ---- 24h 轴的时段 (日内栏 / NAV 主图同一份; 北京时间): 两市场 [SessionMkt] 各一张时段表 —
//      A 股 开盘集合竞价 / 连续竞价 / 午休 / 收盘集合竞价, 美股 盘前 / 开盘竞价 / 常规 / 收盘竞价 / 盘后 / 期货日休 (CME 每日 17:00–18:00 停盘) (夏令时自动早 1 小时); 一周 7 天两市场都当开市 (同 24h 自然日轴).
//      两种画法: 竖条底色 (只涂色, 无边框, 色同横条; 竞价 / 午休 / 日休 / 美股常规, 各市场一钮开关, 默认关) / 日内栏下方各市场一条时段横条 (同 OrderFlow 的事件横条) ----
inline constexpr int kSessionDays = 10; // 视野超此天数不涂竖条 (太密)
// 当前图 (横轴已按 ck 变换) 视野内开着的市场 (on) 的竖条底色; 在线之前画 (压在线下)
void PlotSessions24(const Clock24 &ck, const MktSet &on);
// 横轴 clock 所铺的市场 (ClockDef::mkts; 走势列的横条)
MktSet ClockLanes(int clock);
// 日内栏的时段横条 = 选中各条所属的市场 ∪ 另开的; 竖条底色 = 其中勾了底色的
MktSet OverlayLanes(const OverlayState &st);
MktSet OverlayShade(const OverlayState &st);
// 标的所属的市场 (SessionMkt; 无时段表的外盘轴 = −1): 个股 / 篮子 / 账户 = A 股, 外盘按所挂的轴
int MktOf(Ref r);

// ---- 走势列 (Lines 右表 / ASSET 表同一件): 一行一格迷你图 = 该行在叠加图里的线 (与叠加图同一核 path; 涨跌幅 / 累计净流入), 口径 = OverlayAxis (与叠加图同一份),
//      0 轴居中, 各日按当天开盘处分红绿 (高于开盘红 / 低于绿), 日界淡竖线; 悬停 = 竖线 + 提示 (该处时刻 + 读数, 同叠加图口径).
//      一列一份 SparkCol: 口径变 → 列的横轴 (墙钟变换 / 域 / 日界) 重建、各行的线清空; 各行的线按所读源的身份留 (源没换不重算), 画到 / 排序到才算 ----
inline constexpr float kSparkCellW = 64.0f; // 列宽 [px] (高 = 行高)
// 一行的线: 键 = 所读的源 (持着所读的存储; 只持本行的, 不持整帧; 未算 = 空源, 与任何行的源都不等)
struct Spark {
  Source src;
  std::vector<double> x, y;  // x = 列的横轴 (A 股钟 = 第 k 日 · kSlots + 槽; 墙钟 = Clock24 显示轴, 各 24h 天等宽); 空 = 无线
  std::vector<double> t;     // [x] 墙钟: 该点的墙钟绝对分 (读数用); A 股钟空
  std::vector<uint8_t> gray; // [x] 墙钟: 该点前一段 = 本标的未开市 (休市持平, 灰色画); A 股钟空
  std::vector<double> open;  // [日轴] 各日红绿的基准 (当日开盘处的值; NaN = 该日无根)
};
// 列的横轴 (各行同一条, 只随口径) + 各行的线 (价格库换戳即清: 不跨戳持旧的日脊末段)
struct SparkData {
  std::optional<Clock24> ck; // 墙钟横轴变换 (涨跌幅); 空 = A 股钟
  double x0 = 0, x1 = 0;     // 横轴域
  std::vector<double> seps;  // 日界
  PriceStamp stamp;          // 各行的线所读的价格库戳
  std::map<Ref, Spark> rows; // [行情键]
};
struct SparkCol : Stage<OverlayAxis, SparkData> {
  const QuoteHub *mk = nullptr; // 本帧的行情 (空 = 未起: 各行留白)
};
// 每帧画列前: 口径 ax 变 → 横轴重建、各行清空
void SparkBegin(SparkCol &c, const QuoteHub *mk, const OverlayAxis &ax);
// 行 ref 的走势排序键 = 线末个可算点的值 (涨跌幅 = 日轴内累计涨跌; 资金流 = 累计净流入); 无线 = NaN (排序恒末)
double SparkLast(SparkCol &c, Ref ref);
// 行 ref 的线画进当前格 (无行情键 / 无线 = 留白)
void SparkCell(SparkCol &c, Ref ref);
} // namespace GUI::Market