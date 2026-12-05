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
#include "gui/util/Chart.hpp"     // XView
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

// 行情各图 (个股图 / 叠加图 / 走势格 / Lines 主图 / CTA) 同一套: 日界 / 前收 / 0 轴线色, 十字光标 (标签底 / 线), 图内小字字号 (× 字体; 线尾 / 刻度 / 时段横条)
inline constexpr ImVec4 kRule(0.55f, 0.55f, 0.55f, 0.45f);
inline constexpr ImVec4 kCross(0.85f, 0.85f, 0.85f, 1.f), kCrossLine(0.85f, 0.85f, 0.85f, 0.5f);
inline constexpr float kTagScale = 0.8f;

// 一张图的复位键: 标的 / 档 / 根数 (变 → 视野回档窗口)
struct ViewKey {
  uint32_t id = Ref::kNone;
  int span = -1;
  size_t n = 0;
  bool operator==(const ViewKey &) const = default;
};
// 个股的一张图 (价 / 额两格同一 x): 视野 (键 = 复位键) + 两格的高比 + 上帧鼠标在任一格 (十字竖线两格同画)
struct QuotesView {
  KeyedView<ViewKey> x;
  float rows[2] = {3.f, 1.f};
  bool cross = false;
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

// 墙钟轴标的时段 = 交易时段表 (Quote::kSessions, 一组交易时间相同的品种一行, 时刻按其本地钟); 时段集 [SessionId]
using SessSet = std::array<bool, kSessionCount>;

// 日内横轴 = 套 (非交易时段折叠; 各套所铺时段见 Clock24::Fold): A 股 = A 股钟 (一交易日 240 分钟) / 内商 / 亚股 / 欧股 / 美股 = 各 24h 天只铺该套时段 / 24h = 北京时间全天
enum ClockMode : int { kClockA,
                       kClockInner,
                       kClockAsia,
                       kClockEu,
                       kClockUS,
                       kClock24,
                       kClocks };
// 横轴表 [ClockMode]: 按钮名 / 显示轴折叠 (只铺该套各时段之并, 含竞价 / 盘前盘后; 24h = 不折叠; NAV 主图 / 日内栏 / 走势列同一份)
struct ClockDef {
  const char *name;
  Clock24::Fold fold;
};
inline constexpr ClockDef kClockDefs[kClocks] = {
    {"A股", Clock24::Fold::A},
    {"内商", Clock24::Fold::Inner},
    {"亚股", Clock24::Fold::Asia},
    {"欧股", Clock24::Fold::Eu},
    {"美股", Clock24::Fold::US},
    {"24h", Clock24::Fold::None},
};
// 墙钟横轴的变换 (NAV 主图 / 叠加图 / 走势列同一件, 各持一份): 日轴 / 折叠变才重建; 日轴空 → 无
struct ClockCache {
  const Clock24 *of(std::span<const misc::Ymd> days, Clock24::Fold fold) {
    if (!built_ || fold != fold_ || !std::ranges::equal(days, days_)) {
      built_ = true, fold_ = fold, days_.assign(days.begin(), days.end());
      ck_.reset();
      if (!days_.empty())
        ck_.emplace(days_, fold_);
    }
    return get();
  }
  const Clock24 *get() const { return ck_ ? &*ck_ : nullptr; } // 末次 of 的

private:
  bool built_ = false;
  Clock24::Fold fold_ = Clock24::Fold::None;
  std::vector<misc::Ymd> days_;
  std::optional<Clock24> ck_;
};

struct OverlayCache; // 在画的线 (QuotesOverlay.cpp)
// 叠加图两种的档位 (Lines 右表的资金流段同一份)
struct OverlayState {
  int span[kOverlays] = {}; // [OverlayKind] 日轴档 (日内 / 2日 … 5日)
  int flow_unit = 0;        // 资金流 y: 0 = 占近 5 日日均成交额 [%], 1 = 金额 [亿元]
  bool flow_ends = false;   // 资金流计入首根 (开盘集合竞价并入) / 末根 (收盘集合竞价)
  int clock = kClockA;      // [ClockMode] 日内横轴 (NAV 主图 / 日内栏 / 右表走势列同一份; 首行横轴按钮单选): 美股 / 24h 数据仍在 A 股钟上, 横轴按墙钟变换 (Foreign.hpp Clock24)
  bool clock_set = false;   // 已按此刻所在时段定过默认横轴 (首次用到时定: A 股时段 → A 股, 美股常规 → 美股, 都不在 → 24h)
  SessSet shade{};          // 墙钟横轴下该时段的竖条底色 (时段下拉里勾, 默认关; 色同时段横条; 日内栏 / NAV 主图同一份)
  SessSet lane{};           // 另开的时段横条 (横条恒有选中各条所属的时段; 时段下拉里勾)
  SessSet picked{};         // 上帧涨跌幅图选中各条所属的时段 (RenderOverlay 定)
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
    const double x = slot_x(di, m.mid());
    const double y = x > last.x && day_at(last.x) == static_cast<long>(di) ? last.y : line_at(n, x, pt);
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
// 日 / 时刻读数 (各图 / 提示 / 表头同一写法; mn = 时刻 hh · 60 + mm, 跨日取模): "MM-DD" / "hh:mm" / "MM-DD hh:mm" (日内各图) / "YYYY-MM-DD hh:mm" (全史各图)
std::string md(misc::Ymd d);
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
// 一条线画出的两种段 (日内栏 / NAV 主图 / 走势格同一形同一画法): 彩 (cx, cy) = 交易段 (live24, 段间 NaN 断开) ⇄ 灰 (gx, gy) = 本标的不交易的段
//   (gray24; kShut 淡画, 彩线让开); A 股钟 (无灰) = 只有彩
struct Path24 {
  std::vector<double> cx, cy, gx, gy;
};
// 点列 (x, y; gray = Line24::gray, 空 = 全交易) 的两种段; live = 彩段取的 y (估值点断开; 空 = y)
Path24 split24(std::span<const double> x, std::span<const double> y, std::span<const uint8_t> gray, std::span<const double> live = {});
// 当前图画一条: 彩 = item label (col, 宽 w, flags) + 灰 = kShut (不进图例 / fit)
void PlotPath24(const char *label, const Path24 &p, const ImVec4 &col, float w, ImPlotItemFlags flags = 0);

// ---- 24h 轴的时段 (日内栏 / NAV 主图 / 走势格同一份; 北京时间): 交易时段表 (Session.hpp) 各行的段 (竞价 / 连续 / 盘前盘后 / 休; 夏令自动换算; 按星期, 周末休市)
//      两种画法: 竖条底色 (只涂色, 无边框, 色同横条; 竞价 / 休 + 标常规时段的行的连续段, 各时段一钮开关, 默认关) / 图下方各时段一条时段横条 (同 OrderFlow 的事件横条) ----
inline constexpr int kSessionDays = 10; // 视野超此天数不涂竖条 (太密)
// 当前图 (横轴已按 ck 变换) 视野内开着的时段 (on) 的竖条底色; 在线之前画 (压在线下)
void PlotSessions24(const Clock24 &ck, const SessSet &on);
// 日内栏的时段横条 = 选中各条所属的时段 ∪ 另开的; 竖条底色 = 其中勾了底色的
SessSet OverlayLanes(const OverlayState &st);
SessSet OverlayShade(const OverlayState &st);
// 标的所属的时段: 个股 / 篮子 / 账户 = A 股, 外盘 = 品种表的 ForeignDef::sess
SessionId SessionOf(Ref r);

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
  double x0 = 0, x1 = 0;     // 横轴域
  std::vector<double> seps;  // 日界
  PriceStamp stamp;          // 各行的线所读的价格库戳
  std::map<Ref, Spark> rows; // [行情键]
};
struct SparkCol : Stage<OverlayAxis, SparkData> {
  const QuoteHub *mk = nullptr; // 本帧的行情 (空 = 未起: 各行留白)
  ClockCache clock;             // 墙钟横轴 (涨跌幅)
  const Clock24 *ck() const { return key.wall() ? clock.get() : nullptr; } // 口径的横轴变换; 空 = A 股钟
};
// 每帧画列前: 口径 ax 变 → 横轴重建、各行清空
void SparkBegin(SparkCol &c, const QuoteHub *mk, const OverlayAxis &ax);
// 行的走势排序键 (src = 该行本帧的源, Frame::of; 无行情键 = 空源) = 线末个可算点的值 (涨跌幅 = 日轴内累计涨跌; 资金流 = 累计净流入); 无线 = NaN (排序恒末)
double SparkLast(SparkCol &c, const Source &src);
// 行的线画进当前格 (src 同上; 无行情键 / 无线 = 留白)
void SparkCell(SparkCol &c, const Source &src);
} // namespace GUI::Market