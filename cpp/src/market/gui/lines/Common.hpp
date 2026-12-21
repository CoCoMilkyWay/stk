// Market 行情页 (NAV / VAL / MARGIN / FLOW / CTA) 的内部件 (TabLines / lines/*.cpp 共用):
//   页表 (页的一切差异: 右表段 / 页件 / 布局 / 区间档; 估值口集 / 叠加图 / 头 / 状态 / 选中说明 由它推出) / 行色 / 估值口表 / 选中 + 一帧的上下文 LinesCtx + 各入口
//   TabLines = 头 / 布局 / 各级缓存; Plot = 主图 (NAV ↔ VAL / MARGIN) + 区间条; Sheet = 右表 (各页同一骨架); Cta = CTA 页的图 + 中栏
//   各入口同收 LinesCtx: 只读缓存末级 (d / v), 写 ui 的交互态 (选中 / 展开 / 区间 / 显隐)
#pragma once

#include "features/gui/PoolTip.hpp"
#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "lib/kit/chart/Palette.hpp" // band_col / oklch / kStratCol
#include "lib/kit/widget/Tip.hpp"
#include "market/gui/TabLines.hpp"

#include <cassert>
#include <cmath>
#include <cstdint>
#include <string>
#include <vector>

namespace market::gui {

// 右表段 (各页由段拼成, 同一段各页同一份; 段表 kSegOps 见 lines/Sheet.cpp): 走势 (各页恒首段, 不进页表) | 近况 | 当日四列的前 arg 列 | NAV 数值列里位集 arg 的列
// | 估值口集 arg (kValSets) 各口分位 | MARGIN 区间末数 (总市值 / 两融余额 / 占比) | 资金流 (FLOW 日轴各日 + 合计)
enum SegKind : int { kSegNone = -1,
                     kSegSpark,
                     kSegRecent,
                     kSegToday,
                     kSegNum,
                     kSegVal,
                     kSegMargin,
                     kSegFlow,
                     kSegKinds };
struct SegDef {
  SegKind kind = kSegNone;
  int arg = 0;
};
inline constexpr int kSegsMax = 3, kNumAll = (1 << kNavNums) - 1;
// 页的左栏布局: 主图 + 区间条 (上方可叠日内栏) / 只一张叠加图 / CTA 两图 + 区间条 + 中栏
enum PageLayout : int { kLayoutPlot,
                        kLayoutOverlay,
                        kLayoutCta };
inline constexpr float kRangeH = 14.0f; // 区间条高 (NAV / VAL / CTA 同; 同滚动条高: 只留选段, 不画底线)
// 类别条旁的页件: 无 / 日内栏开关 / Band 滚动窗滑条
enum PageTool : int { kToolNone,
                      kToolIntraday,
                      kToolBandYears };
// 页的 worker (Tab 状态; 由布局推出, 见 PageDef::work)
enum PageWork : int { kWorkPortfolio,
                      kWorkPrice, // 价格库 (合成 / 读分钟价)
                      kWorkCta };
// 区间档位 (主图左上角; lines/Plot.cpp): 区间 = 日并集轴末日往前推一档 (days 日 + months 月, 月末不足取当月末日) 之后的交易日 ~ 末日 (区间条同一份)
enum SpanId : int { kSpanAll = -1, // 全段
                    kSpanWeek,
                    kSpanMonth,
                    kSpanYear,
                    kSpanDecade,
                    kSpanIds };
// 档 = 一个日历单位: 名 / 长度 (日 + 月) / 钮上份数的写法 (区间按各档分解的份数, 见 span_bar)
struct SpanDef {
  const char *name;
  int days, months;
  int step;         // 钮上的数 = 份数 × step (10 年档写成年数: 2 份 = 20年)
  const char *unit; // 钮上写 "<份数 × step><unit>"; 份数 0 照写 0, 淡
};
inline constexpr SpanDef kSpanDefs[kSpanIds] = {{"1周", 7, 0, 1, "周"}, {"1月", 0, 1, 1, "月"}, {"1年", 0, 12, 1, "年"}, {"10年", 0, 120, 10, "年"}};
// 估值口集 (页表 PageDef::vals; VAL / MARGIN 主图 band + 右表分位段): 口段 [lo, hi) (PoolVal) / 首次默认开 Band 的口;
// 两融口集 (margin()): 主图例 余额 列替 倍数 列, 无等值线; 主图 band 在占比空间 (左轴, 与右轴价格分轴), 两口单选
struct ValSet {
  int lo, hi, show;
  constexpr bool margin() const { return margin_val(lo); }
};
enum ValSetId : int { kSetNone = -1,
                      kSetVal,
                      kSetMargin };
inline constexpr ValSet kValSets[] = {{kValEp, kValRz, kValBp}, {kValRz, kPoolVals, kValRz}};

// 右表类别条的组集 (RowGroup 位集, 按组序列出): 全组 (NAV) / 篮子三组 + 自选 (其余页)
inline constexpr uint32_t kBarAll = (1u << kGroupKid) - 1, kBarBasket = (1u << features::pool::kBasketGroups) - 1 | 1u << kGroupWatch;
// 页表 [LinesPage]: 页的一切差异只在这里
struct PageDef {
  const char *name, *tip; // 页名 / 页说明 (头行 (?) 悬停)
  uint32_t groups;        // 右表类别条的组集 (RowGroup 位集)
  PickMode pick;          // 行选中方式
  SegDef segs[kSegsMax];  // 右表走势段之后的段
  PageTool tool;          // 类别条旁的页件
  PageLayout layout;      // 左栏布局
  SpanId span;            // 区间默认档 (日轴变 / Clear 回它; 不看页区间的页 = 全段)
  // 以下由上面推出 (页的差异只记一次):
  // Tab 状态: work 在忙 → 它, 否则 rest. 主图页 = 价格库 (合成 / 读分钟价) ⇄ 组合, 叠加图页 = 组合, CTA 页 = CTA
  constexpr PageWork work() const { return layout == kLayoutPlot ? kWorkPrice : layout == kLayoutCta ? kWorkCta
                                                                                                     : kWorkPortfolio; }
  constexpr PageWork rest() const { return layout == kLayoutCta ? kWorkCta : kWorkPortfolio; }
  // 选中方式 m 的有行情键的行要连分钟: 主图页 = 两种选中 (NAV 多选 ∪ VAL / MARGIN 标的, 各页同一份), CTA 页 = 本页的标的
  constexpr bool minutes(int m) const { return layout == kLayoutPlot || (layout == kLayoutCta && m == pick); }
  // 估值口集 = 右表估值分位段的口集: kLayoutPlot 页有 = 主图画标的 + 该集 band, 无 = NAV 资金曲线 (nav)
  constexpr ValSetId vals() const {
    for (const SegDef &s : segs)
      if (s.kind == kSegVal)
        return static_cast<ValSetId>(s.arg);
    return kSetNone;
  }
  // 主图画选中各行的资金曲线 (区间条 = 策略线) = 主图页里无估值口集的
  constexpr bool nav() const { return layout == kLayoutPlot && vals() == kSetNone; }
  // 叠加图: 叠加图布局 = 整张资金流, 日内栏页件 = 主图上方的日内栏, 其余无
  constexpr OverlayKind overlay() const { return layout == kLayoutOverlay ? kOverlayFlow : tool == kToolIntraday ? kOverlayIntra
                                                                                                                 : kOverlayNone; }
  // 右表走势列 (名后) 画的线 = 本页叠加图的 (FLOW = 累计净流入, 随 FLOW 图档), 无叠加图的页 = 日内栏的涨跌幅 (随日内栏档)
  constexpr OverlayKind spark() const { return overlay() == kOverlayNone ? kOverlayIntra : overlay(); }
  // 头: 组合 (名 + 失效 / 失败条目) = 类别条含因子 / 策略组的页
  constexpr bool folio() const { return has(kGroupFactor); }
  // 类别条有组 g
  constexpr bool has(int g) const { return groups >> g & 1u; }
  // 头的 log 开关 = 有主图的页
  constexpr bool log() const { return layout == kLayoutPlot; }
  // 右表名列后一列权重钮 = 有估值口集的页 (篮子行 等 / 加, 默认 = 篮子自己的; 点 = 该行估值 / 两融换另一种权重, ui.flip)
  constexpr bool weigh() const { return vals() != kSetNone; }
};
// 页表口径 (悬停只给读图要点):
//   NAV: 橙线 = 各因子独立回测 (分批 1/h̄, 全日平均满仓; 能成交才成交) 的逐行增量等权聚合; 池指数线按池参数的权重, 行业 (申万一级) / 概念 (东财题材) 线全A 内切、总市值加权.
//     每条成对: 可成交 (篮子 = 标签指数: 收盘封板不建仓 / 平仓顺延, 与因子回测同口径; 因子 = 成本金额段的模型冲击) / 理想 (篮子 = 价格指数:
//     成员 / 权重取前一日收盘, 点位按前收合成, 同中证 / 万得口径; 因子 / 策略 = 无冲击); 两者之差 = 可成交拖累. 成分股两条同一条 (后复权收盘).
//     选中的篮子 / 成分画到分钟 (全史 1 分钟价, 与 CTA 同一份库; 各日以收盘对齐日线, 年化 / 夏普照日末算).
//     各线在区间起点归一 = 1, 年化按区间复利; 日内栏净流入柱只选一行看它, 否则看全A.等. 外盘 = 本所轴的日根 (不在日脊上的日并进其后首个轴日, 见 market/quote/core/Foreign.hpp); 账户 = 时间加权净值 (分钟频), 当日 = 持仓 × 新浪分钟收 (持仓 = 券商实时, 未连券商 = 回放末日收后持仓).
//     日内栏 0 轴净流入柱 = 分钟涨跌法 (同 FLOW, 篮子 = 成分金额之和); 历史日 = 分钟 K, 当日 = 快照合成; 柱高自成比例, 首末两根 (集合竞价) 截短.
//     主图滚轮缩放: 右端钉在区间末日, 只挪左端.
//   VAL: 价格 = 行业 / 概念 总市值加权 (全A 内切), 子池按池参数的权重, 成分股后复权; 画到分钟, Band 落在各日收盘点上.
//     行业成员 = 当日适用 (盘前已知) 的 SW2021 一级; 概念成员 = 全A ∩ 最近一份东财概念快照 (全史同一份).
//     估值与价格同权重: 个股收益率 = 分子 / 总市值; .加 = 整体法 Σ分子 / Σ总市值, .等 = 成分个股收益率的算术平均 (= 等权组合每元的分子).
//     分子: EP = 归母净利TTM, BP = 归母普通股权益MRQ (扣永续债 / 优先股), SP = 营业总收入TTM, CP = 经营现金流TTM, DY = 税前分红 TTM (data::fund::div_ttm);
//     亏损 / 负权益 / 负现金流照计为负 (过 0 连续). 成分 = 当日持仓 (上一交易日收盘建仓的池); 市值 = 收盘 × 当日适用总股本, 财务取当日适用 (无前视).
//     分位 = 当日收益率在过去 N 年 (含当日) 窗内的加权分位 (窗尾降权), 越低越贵, ≤ 0 排最贵端, 逐日滚动; 估值史不满 1 年不画.
//     Band = 价格 × 当日收益率 / q, q = 窗内 5/10/25/50/75/90/95% 贵度分位的收益率 (与倍数口径同一条线); 当日 ≤ 0 或窗内收益率 > 0 的日子不足 80% 整段不画,
//     某档 q ≤ 0 该档断开 (价格无解). 线尾刻度 = 末点 +10% / -5% / -10% / -20% / -30%. 等值线档 = 该标的全史倍数区间 (两头各剔 2%) 20 档等分, 不撑图; y 贴合指数 + 开着的 Band (上下各留跨度的 20%).
//   MARGIN: 市值 / 余额 = 成分之和 (.等 / .加 同值), 占比 / 分位按权重; log 只作用于右轴价格. 余额 = T 日盘后两融明细 (T+1 盘前可知); 占比的权重法同 VAL (.加 = Σ余额 / Σ总市值, .等 = 个股占比算术平均, 非两融标的计 0);
//     分位 / Band 的窗同 VAL (Band 中位线加粗); 融资 / 融券量级差得远, 一次看一口.
//   FLOW: 净流入 = Σ 成分 Σ 分钟 ± 该分钟额 (分钟涨跌法: 收 > 上一分钟收记 +, < 记 −, 平随上一分钟; 首分钟对昨收), 成分之和不加权, 分不出大单;
//     左图自日轴首日开盘起逐分钟累计, 跨日接续; .等 / .加 资金流同值. 占比的分母 = 近 5 日日均成交额 (不含当日, 盘前已定: 开盘即稳, 跨篮子可比).
//     开收盘两根 (09:31 含开盘集合竞价, 与 09:30 那分钟分不开 / 15:00 收盘集合竞价) 额大、方向只看对前一价的涨跌, 易带偏全日累计, 默认不计 (关 = 曲线自开盘贴 0 轴起步).
//     历史日 = all.bar 库 L_1min (其后至基本面末日 = bar1m) 合成, 当日 = 新浪快照合成; 未选中的成分只有日脊末段 (各自末 5 个有成交日) + 当日.
//   CTA: band 宽随估值: 价在 PB Band 最贵档 × 高估宽, 最便宜档 × 低估宽, 之间按价线性. 右表毛 / 夏普 = NAV 同名列 (随 NAV 区间).
//     减仓 = 快线 (5 日) 往下挪一个 band 为中线, 其下每隔一个 band 一条预期卖出线; 跟随 = 跟随线朝价漂的模型, 参数滚动选出 (见 lines/Cta.cpp panel).
//     篮子价格 = all.bar 库逐日合成 (成员 / 权重 / 基准取前一日收盘, 同 Market 篮子历史); 成分股 = 库存原价 × 后复权因子; 与行情各图同一份价格库.
//   各页右表: 列宽按内容最紧, 超出栏宽横滚 (名列不动); 拖子池 = 改池表序 pools.json (即进程内重启; 全A 两行钉首).
inline constexpr PageDef kPageDefs[kPages] = {
    {"NAV",
     "NAV = 净值曲线\n"
     "• 实线 = 净 (可成交, 扣成本), 淡线 = 毛 (理想)\n"
     "• 橙线 = 本组合, 自选首行 = 账户\n"
     "• 日内栏 0 轴柱 = 每分钟净流入",
     kBarAll,
     kPickMany,
     {{kSegRecent}, {kSegToday, kTodays}, {kSegNum, kNumAll}},
     kToolIntraday,
     kLayoutPlot,
     kSpanMonth},
    {"VAL",
     "VAL = 估值\n"
     "• Band: 绿 = 便宜, 红 = 贵\n"
     "• 等值线 = 固定倍数的价格线\n"
     "• 左键横向框选 = 放大, 双击 = 回全段",
     kBarBasket,
     kPickOne,
     {{kSegToday, kTodayTurn}, {kSegNum, kNumAll}, {kSegVal, kSetVal}},
     kToolBandYears,
     kLayoutPlot,
     kSpanDecade},
    {"MARGIN",
     "MARGIN = 两融\n"
     "• 左轴 = 余额占总市值 + 分位 Band (低绿 → 高红), 右轴 = 价格\n"
     "• 左键横向框选 = 放大, 双击 = 回全段",
     kBarBasket,
     kPickOne,
     {{kSegToday, kTodayCap}, {kSegMargin}, {kSegVal, kSetMargin}},
     kToolBandYears,
     kLayoutPlot,
     kSpanDecade},
    {"FLOW",
     "FLOW = 资金流\n"
     "• 左图 = 选中行的累计净流入\n"
     "• 占比 = 净流入 / 近 5 日日均成交额",
     kBarBasket,
     kPickMany,
     {{kSegToday, kTodays}, {kSegFlow}},
     kToolNone,
     kLayoutOverlay,
     kSpanAll},
    {"CTA",
     "CTA = 单标的分层择时\n"
     "• 每份一条线: 跌破减仓线即卖, 涨过跟随线即买回\n"
     "• 左键框选 / 右键平移 / 双击回全段; 橙竖线 = 光标",
     kBarBasket,
     kPickOne,
     {{kSegNum, (1 << kNumIdeal) | (1 << kNumSharpe)}},
     kToolBandYears,
     kLayoutCta,
     kSpanAll},
};

// 成对线表 [PairLine]: 线 ID 后缀 (线的 ImGui ID = 行 id + 后缀; 主图例显隐 / 行刚选中回默认显隐同一份) / 口径名 (主图例) / 线尾小字后缀;
//   无行情键的行 (因子 / 策略) 两位同一条可成交账: 口径名恒可成交, 线尾无后缀
struct PairDef {
  const char *id, *name, *tag;
};
inline constexpr PairDef kPairDefs[kPairLines] = {{"", "净", " 净"}, {"_ideal", "毛", " 毛"}};
inline std::string line_id(const LinesRow &r, int l) { return r.id + kPairDefs[l].id; }
// 行 id 的两条线待在主图例里回默认显隐 (行刚选中 / 读回的选中)
inline void reveal(TabLinesState &ui, const std::string &id) {
  for (const PairDef &p : kPairDefs)
    ui.reveal.insert(id + p.id);
}
inline const char *pair_name(const LinesRow &r, int l) { return kPairDefs[r.ref.ok() ? l : kTrade].name; }
inline const char *pair_tag(const LinesRow &r, int l) { return r.ref.ok() ? kPairDefs[l].tag : ""; }

// 估值口表 [PoolVal]: 名 / 倍数名 (1 / 收益率, 等值线; 两融口无) / 百分比小数位 (七口同为占市值之比, 显示 %)
struct ValMeta {
  const char *name, *inv;
  int prec;
};
inline constexpr ValMeta kVal[kPoolVals] = {{"EP", "PE", 2}, {"BP", "PB", 1}, {"SP", "PS", 1}, {"CP", "PCF", 2}, {"DY", "P/D", 2}, {"融资", nullptr, 2}, {"融券", nullptr, 3}};
// 估值 band (VAL / MARGIN 主图 / CTA 价格图同一画法): 填色 / 线的 alpha (色 = band_col, 便宜绿 → 贵红; MARGIN 占比低绿 → 高红)
inline constexpr float kBandFillA = 0.12f, kBandLineA = 0.35f;
// 行 i 线 l 的色 (主图 / 右表 / 日内栏 / FLOW 图同一份): 强调组 (kGroupDefs::accent) = kStratCol, 其余 = 行色相 (LinesRow::hue) 的定亮定艳色, 未定色 = 同亮度灰; 理想列 = 同色淡
inline constexpr float kIdealAlpha = 0.5f;
inline ImVec4 row_color(const LinesDerived &d, int i, int l) {
  const LinesRow &r = d.row(i);
  ImVec4 c = kGroupDefs[r.g].accent ? kit::kStratCol : std::isnan(r.hue) ? kit::oklch(kit::kRowL, 0.0f, 0.0f)
                                                                         : kit::oklch(kit::kRowL, kit::kRowC, r.hue);
  c.w = l == kIdeal ? kIdealAlpha : 1.0f;
  return c;
}

// 金额 y [亿元] 的显示 (右表 / MARGIN 主图例: 篮子账 / 普查 / 当日的金额以亿元计): 同 base::money
inline std::string yi_text(double y, bool sign = false) { return base::money(1e8 * y, sign); }

// 页 page 的行选中 (按页表的选中方式; NAV / FLOW 同一份)
inline bool picked(const TabLinesState &ui, int page, const LinesRow &r) { return ui.pick.rows[kPageDefs[page].pick].contains(r.id); }
// 页 page 选中的行号, 按画层 (for_each_layer; 主图 / 日内栏 / FLOW 图同一序; 自选组只引别组的行, 不重)
inline std::vector<int> picks(const TabLinesState &ui, int page, const LinesDerived &d) {
  std::vector<int> o;
  for_each_layer([&](int g) {
    for (const int i : d.group[g])
      if (picked(ui, page, d.row(i)))
        o.push_back(i);
  });
  return o;
}

// 行的悬停 (右表名格 / 主图例同一份): 子池篮子 = hover 起头 + 逐维拆解, 其余 = hover
inline void row_tip(const LinesRow &r) {
  if (r.pool != features::kAllPool)
    features::gui::pool_tip(features::store::pool_def(r.pool).spec, r.hover);
  else
    kit::tip("%s", r.hover.c_str());
}

// ---- 一帧的上下文 (TabLines 每帧建一份; 主图 / 区间条 / CTA / 右表各入口同收它) ----
struct LinesCtx {
  TabLinesState &ui;
  int page;                             // LinesPage
  const PageDef &pd;                    // = kPageDefs[page]
  const LinesDerived &d;                // = ui.der.val
  const LinesView &v;                   // = ui.view.val
  const std::vector<Source> &src;       // [行] 本帧的行情源 (当日尾 / 右表 / 走势列同读这一份; 无行情键 = 空)
  int pin;                              // kPickOne 那一行的行号 (VAL / MARGIN / CTA 标的; −1 = 无)
  const BandSrc &pb;                    // 标的估值腿的 BP band 源 (= ui.roll 那一份; CTA 价格图 PB Band / 估值线)
  const OverlayAxis &ax;                // 右表走势列 (+ 资金流段) 的口径 = 本页 PageDef::spark 叠加图的 (新浪未到 = 日轴空)
  app::MarketHub &mk;                   // 行情 (本帧已 frame)
  app::CtaService &cta;                 // CTA 页的服务
  const data::asset::StockInfos &infos; // 基本面档案 (成分行名 / 近况 / 当日)
  const rule::Fee &fee;                 // 费率 (账的可成交线 / CTA 成本同一份)
  const quote::AccountView *account;    // 账户的当日专属件 (本帧 Today::extra.account; 成交点两档「交易」开时叠在日内栏 / 主图; nullptr = 无)
};

// ---- 图 (lines/Plot.cpp) ----
// 页 page 的默认区间 = 页表的默认档 (PageDef::span); 日轴空 → 空段
LinesRange default_lines_range(int page, const std::vector<base::Ymd> &dates);
// 主图的视野交互落定 (XView::settle; 日轴 dates): 每帧在切视图之前调, 本帧的视图 / 主图即按新视野
void settle_lines_range(LinesRange &range, const std::vector<base::Ymd> &dates);
// 主图 (size 贴边占满): NAV → 资金曲线 (选中行; 账户线上叠成交点), VAL / MARGIN → 标的的理想线 + 页的估值口集 band;
//   y 恒贴合显示的线, x = 区间; 线尾小字 / 刻度 / 现价十字; 有线在等日内形 → 图中提示 (+ 价格库在做);
//   NAV 横轴为美股 / 24h (ui.overlay.clock, 与日内栏同一份) → 横轴按墙钟变换 (交易日历 / 外盘原始根取 mk)
void render_lines_plot(const LinesCtx &c, const ImVec2 &size);
// 区间条 (size): 全段策略线 (NAV) / VAL · MARGIN 标的理想线上拖选 ui.range[page]
void render_lines_range(const LinesCtx &c, const ImVec2 &size);
// 一口 band 进 item lb (当前图当前 y 轴; x = 各点横坐标, 同 bd 点数): 色块 c ∈ [0, valroll::kBandQ]: 0 = 最下档以下 (到图底), valroll::kBandQ = 最上档以上 (到图顶),
// 其余 = 相邻两档之间 (下绿 → 上红; 填色不进 fit) + valroll::kBandQ 条档线 (中位档加粗; 线宽 × hw). VAL / MARGIN 主图 / CTA 价格图同一画法
void plot_band_lines(const char *lb, const BandLines &bd, const double *x, float hw = 1.0f);

// ---- CTA 页 (lines/Cta.cpp) ----
// 标的 (pin) / 设定 / 费率变 → 发请求; 画三图 + 区间条 (plots) + 其右中栏 (panel, 同高: 设定 + 光标处参数 + 指标)
void render_lines_cta(const LinesCtx &c, const ImVec2 &plots, const ImVec2 &panel);

// ---- 右表 (lines/Sheet.cpp) ----
// 右图例 (各页同一条, 按页表; 占满当前区域): 类别条 + 页件 + 表 (名 + 页的段)
void render_lines_sheet(const LinesCtx &c);

} // namespace market::gui