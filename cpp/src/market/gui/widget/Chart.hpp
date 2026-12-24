// 行情图 (个股图 + 叠加图; 两者同一套根 / 日内日轴 / 来源注 / 新浪补分钟条), 数据 = 全史 Series + 当日 Day (见 Quote.hpp);
//   一个标的的源 Source 只经本帧 Frame::of 取 (app::MarketHub::now; 叠加图 / Lines 右表 / ASSET 表同一查法); 状态行 = app::MarketHub::wait
//   个股 = ASSET 右栏 (Live 持仓页右栏同一面板): 选中标的 (want), 日内 (右挂盘口: 当日最新快照五档, 其下余高 = 公告小栏 market/gui/widget/Notice.hpp) + K 线;
//   叠加图 (OverlayState; 两种 OverlayKind 同一入口 render_overlay, 同一份选中 / 首行工具): 条 = 篮子线 / 个股 (右表点中的成分股: 个股历史 + 新浪当日);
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
//   版面恒定: 标题 / 注恒两行, 各轴刻度区按样板定宽 (右轴无基准也留, 额图也留右轴位 → 两图图区对齐; 标签写法都不超样板, 十字移动 / 随出随没不撑),
//     图框只随窗口变; 刻度 / 标签 / 五档小一号字, 五档定宽 (样板一行), 图占其余; 换标的 = 新历史到齐才整体换上, 其间照画旧的
// 图的根 / 线一律按键缓存 (键 = 所读各源 (持着所读的存储) + 日轴 / 口径 / 墙钟分钟, 变才重建; 本标的的源不动 = 别的标的跳动不重建):
//   个股图两张 StockSeries (K 线另随视野 / 图宽; 视野不含当日 = 当日跳动不重建) ⇄ 叠加图各条 / 走势列各行同一件 LineCol; 每帧只画
// 个股图 / 叠加图 / 走势列 / 量能列见 chart/{Stock,Overlay,Spark,Amount}.cpp; 共用画件见 chart/Draw.hpp, 内部件见 chart/Common.hpp
#pragma once

#include "lib/base/thread/Stage.hpp" // LineCol
#include "market/gui/widget/Notice.hpp"
#include "market/gui/widget/chart/Draw.hpp"
#include "shared/gui/chart/DayAxis.hpp" // XView
#include "shared/gui/chart/Sparkline.hpp"

#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace data::asset {
struct Info;
}
namespace market::app {
struct MarketHub;
}
namespace market::gui {

// 一张图的复位键: 标的 / 档 / 根数 (变 → 视野回档窗口)
struct ViewKey {
  uint32_t id = Ref::kNone;
  int span = -1;
  size_t n = 0;
  bool operator==(const ViewKey &) const = default;
};
// 个股的一张图 (价 / 额两格同一 x): 视野 (键 = 复位键) + 两格的高比 + 上帧鼠标在任一格 (十字竖线两格同画)
struct QuotesView {
  kit::KeyedView<ViewKey> x;
  float rows[2] = {3.f, 1.f};
  bool cross = false;
};

// 一个标的的两张图: 档位 + 视野
struct ChartState {
  int intraday = 0;        // 日内档 (日内 / 2日 … 5日)
  int kline = kSpanDecade; // K 线的家档 (SpanId: 档位条点了即换, 双击回它)
  QuotesView iv, kv;       // 日内 / K 线 视野
};

struct StockSeries; // 图的根 (chart/Stock.cpp)
struct StockState {
  uint32_t want = Ref::kNone;  // 要画的标的 (全局 id)
  uint32_t shown = Ref::kNone; // 在画的: want 的全历史到齐 (价格库用不了 = 只画当日) 才换上
  ChartState chart;
  std::shared_ptr<StockSeries> series; // 在画的根
  Notices notices;                     // 在画标的的公告
  NoticeSel notice_sel;                // 公告小栏 / 图上标记: 开着的类 + 点中的一条
};
// 每帧: 要画 id (Ref::kNone = 无) → 登记连分钟全史 (app::MarketHub::want, 当场答到没到), 换了即告诉新浪 (选中标的优先补分钟); 到齐才换上, 其间照画旧的
void want(app::MarketHub &mk, StockState &st, uint32_t id);

// 叠加图两种
enum OverlayKind : int { kOverlayNone = -1,
                         kOverlayIntra, // 涨跌幅 (NAV 日内栏)
                         kOverlayFlow,  // 累计净流入 (FLOW 页)
                         kOverlays };

struct OverlayCache; // 在画的线 (chart/Overlay.cpp)
// 叠加图两种的档位 (Lines 右表的资金流段同一份)
struct OverlayState {
  int span[kOverlays] = {}; // [OverlayKind] 日轴档 (日内 / 2日 … 5日)
  int flow_unit = 0;        // 资金流 y: 0 = 占近 5 日日均成交额 [%], 1 = 金额 [亿元]
  bool flow_ends = false;   // 资金流计入首根 (开盘集合竞价并入) / 末根 (收盘集合竞价)
  int clock = kClockA;      // [ClockMode] 日内横轴 (NAV 主图 / 日内栏 / 右表走势列同一份; 首行横轴按钮单选): 美股 / 24h 数据仍在 A 股钟上, 横轴按墙钟变换 (Foreign.hpp Clock24)
  bool clock_set = false;   // 已按此刻所在时段定过默认横轴 (首次用到时定: A 股时段 → A 股, 美股常规 → 美股, 都不在 → 24h)
  SessionSet shade{};       // 墙钟横轴下该时段的竖条底色 (时段下拉里勾, 默认关; 色同时段横条; 日内栏 / NAV 主图同一份)
  SessionSet lane{};        // 另开的时段横条 (横条恒有选中各条所属的时段; 时段下拉里勾)
  SessionSet picked{};      // 上帧涨跌幅图选中各条所属的时段 (render_overlay 定)
  bool foreign = false;     // 上帧涨跌幅图的选中含外盘 (由无到有 → 自动开 24h + 按此刻所在时段开竖条底色)
  std::shared_ptr<OverlayCache> cache[kOverlays];
};

// 叠加的一条: 标的 + 线色 (ImU32) + 线名; 日内栏的账户线另带成交点与净值读数源
struct OverlayPick {
  Ref ref;
  uint32_t col;
  std::string name;
  std::shared_ptr<const Trades> trades;
  EquitySource equity;
  bool operator==(const OverlayPick &) const = default;
};

// title = 在画标的的标题 (简称 + 代码); info = 公告小栏的源 (轴码 / 构建代; nullptr = 不画小栏, 如隐私态)
void render_stock_panel(app::MarketHub &mk, StockState &st, const std::string &title, const data::asset::Info *info);
// 日内档 span (0 = 日内 … 4 = 5日) 的日轴: 行情日及其前 span 个交易日 (升序); 当日未到 → 空 (个股日内图 / 叠加图 / 各表走势列同一份)
std::vector<base::Ymd> intra_days(const app::MarketHub &mk, int span);
// 叠加图 / 走势列的口径 (两者同一份; 变了线即重算, 与种类不相干的档位恒归零, 不白重算):
//   涨跌幅 = 横轴按墙钟变换 (Clock24; 三种横轴 = 三种折叠, 随 OverlayState::clock) ⇄ 资金流 = A 股槽 (随资金流单位 / 开收盘);
//   日轴 = 档的 intra_days, 美股 / 24h = 同档日数的自然日 (一周 7 天; 过了今天 15:00 末日 = 明天)
struct OverlayAxis {
  OverlayKind kind = kOverlayIntra;
  std::vector<base::Ymd> days;
  int clock = kClockA; // ClockMode (资金流恒 A 股)
  int unit = 0;        // 资金流 y 单位 (OverlayState::flow_unit; 涨跌幅恒 0)
  bool ends = false;   // 资金流计入开收盘 (涨跌幅恒否)
  bool wall() const { return kind == kOverlayIntra; }
  Clock24::Fold fold() const { return kClockDefs[clock].fold; }
  const char *suffix() const { return kind == kOverlayFlow && unit == 1 ? "亿" : "%"; } // y 单位
  bool operator==(const OverlayAxis &) const = default;
};
// 叠加图 / 走势列 / 量能列按行情键留线。每帧清掉上帧没取的行, 只持在画的行的源。
template <class K, class V>
struct LineRows {
  struct Row {
    base::Stage<K, V> s;
    bool used = false;
  };
  std::map<Ref, Row> rows;
  void begin_rows(bool fresh) {
    if (fresh)
      rows.clear();
    std::erase_if(rows, [](const auto &r) { return !r.second.used; });
    for (auto &[r, w] : rows)
      w.used = false;
  }
  // 行 r 的线: 键 k 变才 f(V &) 重算
  template <class F>
  V &row(Ref r, const K &k, F &&f) {
    Row &w = rows[r];
    w.used = true;
    w.s.update(k, std::forward<F>(f));
    return w.s.val;
  }
};
// 叠加图 / 走势列: 口径变 → 墙钟横轴重建、排序键失效。行键 = 源 + 墙钟分钟 [+ 叠加的一条]。
template <class K, class V>
struct LineCol : LineRows<K, V>, base::Stage<OverlayAxis, std::optional<Clock24>> {
  double minute = 0;
  const Clock24 *ck() const { return val ? &*val : nullptr; }
  bool begin(const OverlayAxis &ax) {
    const bool fresh = update(ax, [&](std::optional<Clock24> &c) {
      c.reset();
      if (ax.wall() && !ax.days.empty())
        c.emplace(ax.days, ax.fold());
    });
    this->begin_rows(fresh);
    minute = ck() ? std::floor(wall_live()) : 0;
    return fresh;
  }
};
// kind 叠加图的口径 (st 的档位; 日轴取 mk 本帧的行情日 / 此刻)
OverlayAxis overlay_axis_of(OverlayKind kind, const app::MarketHub &mk, const OverlayState &st);
// picks 各条的 kind 叠加图, 占满当前区域 (口径 = overlay_axis_of, 当日未接上 → 当日空 + 提示; 首行 = 日数 / 横轴按钮 + 时段下拉 + 状态行, 小一号字单列一行不压图); 篮子源未就绪 / 读取中 → 提示; 无历史又无当日的条不画;
//   各条与 0 轴净流入柱只用常驻的末段分钟.
// hot = 原宽白线画在最上的条 (picks 下标, −1 = 无; shared/gui/chart/HoverSync.hpp). 返回图上悬停的条 (鼠标 x 处纵向最近; −1 = 无)
int render_overlay(OverlayKind kind, app::MarketHub &mk, OverlayState &st, const std::vector<OverlayPick> &picks, int hot);
// 日内栏的时段横条 = 选中各条所属的时段 ∪ 另开的; 竖条底色 = 其中勾了底色的
SessionSet overlay_lanes(const OverlayState &st);
SessionSet overlay_shade(const OverlayState &st);

// ---- 走势列 (Lines 右表 / ASSET 表同一件): 一行一格迷你图 = 该行在叠加图里的线 (与叠加图同一核 path; 涨跌幅 / 累计净流入), 口径 = OverlayAxis (与叠加图同一份),
//      0 轴居中, 各日按当天开盘处分红绿 (高于开盘红 / 低于绿), 日界淡竖线; 悬停 = 竖线 + 提示 (该处时刻 + 读数, 同叠加图口径).
//      一列一份 SparkCol (LineCol, 同叠加图): 口径变 → 列的横轴 (墙钟变换 / 域 / 日界) 重建、各行的线清空; 各行的线按键留 (源 + 墙钟分钟), 画到 / 排序到才算 ----
inline constexpr float kSparkCellW = 64.0f; // 列宽 [px] (高 = 行高)
inline constexpr float kAmountCellW = kSparkCellW * 0.5f;
inline ImVec2 spark_size(float width = kSparkCellW) { return {width, ImGui::GetTextLineHeight()}; }
// 迷你图列定宽, 格可见才画, 列宽不随画没画变。
inline void spark_column(const char *name, float width = kSparkCellW) { ImGui::TableSetupColumn(name, ImGuiTableColumnFlags_WidthFixed, width); }
// 一行的线
struct Spark {
  kit::SparkBins bins;
  std::vector<double> x, y;  // x = 列的横轴 (A 股钟 = 第 k 日 · kSlots + 槽; 墙钟 = Clock24 显示轴, 各 24h 天等宽); 空 = 无线
  std::vector<double> t;     // [x] 墙钟: 该点的墙钟绝对分 (读数用); A 股钟空
  std::vector<uint8_t> gray; // [x] 墙钟: 该点前一段 = 本标的未开市 (休市持平, 灰色画); A 股钟空
  std::vector<double> open;  // [日轴] 各日红绿的基准 (当日开盘处的值; NaN = 该日无根)
};
// 按显示轴只取一条序列。外盘不读本所日根, 其余标的不读按需分钟全史。
using PathSource = std::variant<Source, Source24>;
inline PathSource path_source(const Frame &f, Ref r) {
  if (r.is(kForeign))
    return f.live.wall(r);
  return f.of(r, Depth::Tail);
}
struct SparkKey {
  PathSource src;
  double minute = 0;
  bool operator==(const SparkKey &) const = default;
};
// 列的横轴 (各行同一条, 只随口径) + 各行的线
struct SparkCol : LineCol<SparkKey, Spark> {
  double x0 = 0, x1 = 0;    // 横轴域
  std::vector<double> seps; // 日界
};
// 每帧画列前: 口径 ax 变 → 横轴重建、各行清空
void spark_begin(SparkCol &c, const OverlayAxis &ax);
// 排序只留末个可算点的值。随表行行情失效, 同一行再按走势轴判。
using SparkLast = base::Stage<uint64_t, double>;
double spark_last(const SparkCol &c, const Frame &f, Ref r, SparkLast &last);
// 行的线画进当前格 (无行情键 / 无线 = 留白)
void spark_draw(SparkCol &c, const Frame &f, Ref r);

// NAV 量能列: A 股单日累计成交额, 历史线由行情源保活。排序只算实时末点相对 5 日同期均值的倍数。
struct AmountSpark {
  AmountCurve today;
  size_t count = 0; // 自开盘连续可知的槽数; 末槽另有快照累计额
};
struct AmountCol : LineRows<Source, AmountSpark> {
  base::Ymd day = 0;
  size_t slots = 0;
  uint64_t gen = 0;
};
void amount_begin(AmountCol &c, const app::MarketHub &mk);
double amount_last(const AmountCol &c, const Source &src);
void amount_draw(AmountCol &c, const Source &src);
} // namespace market::gui