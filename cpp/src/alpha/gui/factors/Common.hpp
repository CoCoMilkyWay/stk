// Alpha → Factors 页 (TabFactors) 的内部件 (TabFactors / factors/*.cpp 共用): 列模型 kCols / 过滤字段 / 截面渐变 / 数值格 + 编辑器与表格各件的入口
//   TabFactors = 顶条 / 编辑器窗口 / 表循环 / 弹窗; Editor = 源串的插入捷径; Cells = 列提示 / 过滤 / 显示序 / 各格的画法
#pragma once

#include "alpha/gui/PortfolioBoxes.hpp" // IWYU pragma: export (render_portfolio_boxes)
#include "alpha/gui/TabFactors.hpp"
#include "base/text/Format.hpp"    // IWYU pragma: export
#include "factor/eval/GpuRun.hpp"  // IWYU pragma: export (available / device_name)
#include "factor/stat/Roll.hpp"    // IWYU pragma: export (score_of: 父行代表权重)
#include "kit/Task.hpp"            // status_color / text_progress
#include "kit/chart/Sparkline.hpp" // IWYU pragma: export (ic~ / tod~ / alpha~ / layer~ / buf~ 列迷你图)
#include "kit/chart/TodAxis.hpp"   // IWYU pragma: export

#include "imgui.h"
#include "imgui_internal.h"   // IWYU pragma: export (ImGuiTable: 名字格列起点)
#include "implot.h"           // IWYU pragma: export
#include "kit/widget/Kit.hpp" // IWYU pragma: export

#include <algorithm>
#include <array> // IWYU pragma: export
#include <cassert>
#include <cmath>    // IWYU pragma: export
#include <cstdio>   // IWYU pragma: export
#include <cstring>  // IWYU pragma: export
#include <iterator> // IWYU pragma: export
#include <limits>
#include <mutex> // IWYU pragma: export
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::gui::detail {

namespace fx = factor::expr;
using M = MetricId;

template <class T>
bool contains(const std::vector<T> &v, const T &x) { return std::find(v.begin(), v.end(), x) != v.end(); }

// 该行选定持有期的汇总; 没有 → nullptr
inline const HS *hold_of(const FactorRow &r, rule::HoldId hold) { return r.has_stat ? r.find_hold(hold) : nullptr; }
// live 档只列当前 Hold 下搜出的权重 (过线判据同在该持有期, File.hpp scan_levels)
inline bool live_shown(const FactorRow &r, rule::HoldId hold) { return r.hold_src == hold; }
// stat 是否当前池算的 (不是 → 整行标灰); 评估年数不同只在 period 列标红提醒, 不挡任何东西 (评估期首末随库落盘日走, 不比)
inline bool scope_matches(const FactorRow &r, const FactorsUIContext &ctx) { return r.scope.pool == ctx.pool; }
inline bool years_match(const FactorRow &r, const FactorsUIContext &ctx) { return r.scope.years == ctx.years; }
// 评估年数的说法: 0 = 全期
inline std::string years_text(int years) { return years ? "近 " + std::to_string(years) + " 年" : std::string("全期"); }

// 评估期长度 "X年Y月" (整月 = base::months_full); 不足一月 "<1月"
inline std::string period_text(base::Ymd lo, base::Ymd hi) {
  assert(lo > 0 && hi >= lo);
  const int m = base::months_full(lo, hi);
  if (m < 1)
    return "<1月";
  if (m < 12)
    return std::to_string(m) + "月";
  return std::to_string(m / 12) + "年" + (m % 12 ? std::to_string(m % 12) + "月" : "");
}

struct ColInfo {
  Col id;           // 须 = 下标 (下方 static_assert)
  const char *name; // 列头
  const char *tip;  // 列提示 (只写用户要知道的); Stat 列 nullptr = 由指标拼
  bool sortable;
  MetricId metric = MetricId::Count; // Stat 列的指标; Count = 固定列
  const char *fmt = nullptr;         // 数值列的表内格式 (定位小数, 不带 +); nullptr = 非数值列
  constexpr bool stat() const { return metric != MetricId::Count; }
};
// 列提示的细节:
//   name_en = 文件名主干 <因子目录>/<name_en>.json; name_cn 缺 / 不合 → BROKEN; 两列整格悬停 = 表达式卡片 (父行 / 未搜索行 = 模板, 自由参数留空;
//     子行 = 该档权重的具体串; 模板解析不过 = 文件原串 (红)) + note
//   *h: 父行 = 其代表权重的 (各权重在自身 *h 下 score 最高者, 不随 Hold 变); 文件级行 = -; 与当前 Hold 同 → 绿, 否则红; live 档 = 提频前的原层
//   frm (frame): 标签取超额 (减截面均值); 只做多, 一组满仓 cap 只, 不足按只数/cap 建仓, 超出均分, 空组记 0; CS 根 = CsRank / CsNormRank / CsZ, TS 根 = TsRankRoll 5 日 (组可空 → long / flat)
//   period: 结束 = 所用库最近落盘日; 用了 lob.* 的只有 Lob 库建库以来的几个月
//   sts (status) BROKEN 原因: 文件 / type / name_cn / 表达式不合, 根非归一, 权重不是模板的实例, 组 id 不合; 文件不动, 手动处理
//   time = 子树全部算子节点之和 (共享节点算给每个用它的因子); CPU 全核 wall / GPU 纯 kernel
//   cover% = 覆盖组四项 (kMetrics 同序) 取整, 各自按 grade 着色; 每项右对齐到 3 位数字宽 (比例字体下逐行对齐)
//   layer~ = HoldStat::group (组每期超额均值, 已定向), 按本行 max|·| 缩放 (看形状, 行间不比幅度); 排序键 = mono
//   buf~ = 调仓缓冲 (EvalStat::buf): 持仓率 (秩前 M) × 缓冲率各本的满仓年化净多头 (Config 口径段与费率), 按值上色 (0 中性, ±30% 饱和, 同 Inspect); 排序键 = 有效本的最优净多头
//   ic~ / alpha~: KLL PDF 峰值归一; ic~ x 域 ±max|rIC| 0 居中; alpha~ 池内有效格截尾 ≈ [P0.4, P99.6], 与持有期无关; Run 时算, 落文件 stat
//   tod~ = EvalStat::tod (全部开仓行, 与调仓时刻无关); 择时口径 (CS × 日内层) 的 Stat 列 / 小图都取 peak (只在调仓时刻 HoldStat::row 调仓), tod~ 悬停标出该时刻
//   slots: 内存 / 显存 = slots × T·A × 5B
constexpr ColInfo kCols[kColN] = {
    {kColType, "type",
     "收益口径 (人定)\n"
     "• 超额: 组收益减截面均值, 评选股 (默认)\n"
     "• 绝对: 不减, 评能否赚绝对收益 (择时; CS 因子两口径近乎相同, 差别在 TS)\n"
     "• 点按钮切换: 确认后清空该因子在各池的权重 / 搜索 / 统计, 本池按新口径重新 Search (本层全部持有期) + Run",
     true},
    {kColNameEn, "name_en", "英文名 (= 文件名); 悬停看表达式 (父行 = 模板, 参数留空; ▸ 展开后各档子行 = 该档权重) + 备注", true},
    {kColNameCn, "name_cn", "中文名; 悬停看表达式 (父行 = 模板, 参数留空; ▸ 展开后各档子行 = 该档权重) + 备注", true},
    {kColHoldSrc, "*h", "该权重是在哪个持有期下搜出来的 (绿 = 与当前 Hold 同, 红 = 不同)\n• live 页: 该因子提频前的原层 (行恒是当前 Hold 下搜出的权重)", true},
    {kColFrame, "frm",
     "口径 (frame)\n"
     "• CS: 每期截面排序分 20 组, 多空对冲; 日内层按日内 rIC 最高的时刻调仓 (择时, 见 tod~)\n"
     "• TS: 按自身时序分位分 20 组",
     true},
    {kColPeriod, "period", "评估期长度 (= 所用特征库落盘日交集的最近 N 年, N 见页顶评估期); 红 = 按别的年数算的 (照常可用, 重跑即换)", true},
    {kColStatus, "sts",
     "状态 (status)\n"
     "• BROKEN: 因子基有错, 悬停看原因\n"
     "• 缺库: 本池没有该基所用的特征库 (如 lob 叶而池无 Lob 库), 不评不搜\n"
     "• 未搜索: 模板含自由参数, 本池还没有权重, 先 Search (可搜时直接显示 n/n 未搜)\n"
     "• 无权重: Search 过, 没有一个参数点算得出滚动窗\n"
     "• ok: 有 stat\n"
     "• ≠scope: stat 是别的池算的 (整行标灰, 需重跑; 评估年数不同只在 period 列标红)\n"
     "• no stat: 还没评估\n"
     "• dup: 与另一文件同一模板 (不看参数 / 方向 / 持有期)\n"
     "• k/n 未搜: 本层能评的 n 个持有期里该基在本池还有 k 个没搜过 (悬停列出)",
     false},
    {kColTime, "time", "评估耗时 (ms)", true, M::Count, "%.0f"},
    {kColCover, "cover%",
     "覆盖 % {val, rank, trig, util} (当前 Hold; 红 = 差 → 绿 = 好)\n"
     "• val: 有效率, 池内格中因子有值的占比\n"
     "• rank: 可秩率, 并列不过多的格占比\n"
     "• trig: 触发率, 有持仓的行占比\n"
     "• util: 利用率, 每端平均只数 / 满仓只数 (≈ 100 最好)",
     false},
    {kColHoldCmp, "##holds", "点按钮: 全部持有期的 Stat 对比卡片", false}, // 表头留空 (列只有按钮宽)
    {kColMono, "mono", nullptr, true, M::Mono, "%.2f"},
    {kColLsAnn, "LS%", nullptr, true, M::LsAnn, "%.0f"},
    {kColLsSr, "SR", nullptr, true, M::LsSr, "%.1f"},
    {kColRic, "rIC", nullptr, true, M::RicMean, "%.3f"},
    {kColRicIr, "rICIR", nullptr, true, M::RicIr, "%.2f"},
    {kColRicPos, "rIC>0", nullptr, true, M::RicPos, "%.2f"},
    {kColRac, "rAC", nullptr, true, M::RacMean, "%.2f"},
    {kColTurn, "turn", nullptr, true, M::Turn, "%.0f"},
    {kColTod, "tod~",
     "日内 rIC (当前 Hold): 全部开仓行的逐行 rIC 按时刻沿交易日取均值 (L_1min 5 分钟一点; 红 > 0, 绿 < 0; 黄 = 最好的一点); 悬停放大\n"
     "• CS 因子在日内层 = 择时口径: 取均值最高的那行作调仓时刻, 本表其余 Stat 列与 Inspect 都只在该时刻调仓 (每日一批)\n"
     "• TS / 日层照每行一批\n"
     "• 排序 = 最好一点的 rIC",
     true},
    {kColLayers, "layer~", "终期分层: G1 → G20 各组每期超额均值 (当前 Hold; 红 > 0, 绿 < 0; 按本行最大幅度缩放); 悬停放大\n• 排序 = mono", true},
    {kColBuffer, "buf~",
     "调仓缓冲热力图 (当前 Hold; 锚点型 close / T+1O 不交接, 各列同一份; 版式同 Inspect): 横 = 缓冲率 N (左 0 → 右 1), 纵 = 持仓率 (持秩前 1 / 2 / 5 / 10 / 20 / 40 / 60 / 80%, 自上而下)\n"
     "• 色 = 净多头 (扣 Config 费率与成本口径段) 的值: 年化 ≥ +30% 全红, ≤ −30% 全绿, 0 灰; 日均持仓不足 5 只暗灰; 涨跌停都不交易\n"
     "• 悬停放大 (带数值, 框 = 最优本); 排序 = 最优本的净多头",
     true},
    {kColIcPdf, "ic~", "rIC 分布 (当前 Hold; 红 > 0, 绿 < 0); 悬停放大", false},
    {kColAlphaPdf, "alpha~", "因子值分布 (归一前; 红 > 0, 绿 < 0); 悬停放大", false},
    {kColOps, "ops", "算子节点数", true, M::Count, "%.0f"},
    {kColFeats, "feats", "用到的特征数", true, M::Count, "%.0f"},
    {kColSlots, "slots", "峰值同时存活的中间量个数 (决定内存 / 显存)", true, M::Count, "%.0f"},
};
constexpr bool cols_ok() {
  for (int c = 0; c < kColN; ++c)
    if (kCols[c].id != c || (kCols[c].tip == nullptr) != kCols[c].stat() || (kCols[c].stat() && !kCols[c].fmt))
      return false;
  return true;
}
static_assert(cols_ok(), "kCols 顺序须与 Col 枚举一致; 固定列有提示, Stat 列由指标拼且有表内格式");
constexpr float kNameEm = 6.f;                                                                        // 名字两列同宽 (字号倍数; 父行的展开箭头算在内): 长名截断补 …, 全名看悬停
constexpr ImVec4 kEditColor(1.0f, 0.75f, 0.3f, 1.0f);                                                 // 编辑中的行
constexpr ImVec4 kFolioColor(0.85f, 0.55f, 1.0f, 1.0f);                                               // 当前组合里的权重 (父行 = 其任一权重在组合里)
constexpr const char *kPopupTitles[] = {nullptr, "保存改动", "删除因子", "不能添加", "切换收益口径"}; // [Popup]

// 过滤字段: Stat 列 / Search 目标 med / cover% 四项 = 指标值 (与表里显示同单位); buf~ = 最优本净多头 (%/年); 规模 ops / features / slots
struct FilterField {
  const char *name;
  MetricId m;    // ≠ kCount: 该指标的值
  Col c = kColN; // 否则: 该列
};
constexpr FilterField kFilterFields[] = {
    {"mono", M::Mono},
    {"med", M::Med},
    {"LS%", M::LsAnn},
    {"SR", M::LsSr},
    {"rIC", M::RicMean},
    {"rICIR", M::RicIr},
    {"rIC>0", M::RicPos},
    {"rAC", M::RacMean},
    {"turn", M::Turn},
    {"val%", M::Val},
    {"rank%", M::Rank},
    {"trig%", M::Trig},
    {"util%", M::Util},
    {"buf~", M::Count, kColBuffer},
    {"ops", M::Count, kColOps},
    {"feats", M::Count, kColFeats},
    {"slots", M::Count, kColSlots},
};

// 本页截面渐变 (Stat 列): [lo, hi] = 本页各行的值域, 好坏方向取 grade (Line); 值域退化 → 不着色
struct Spread {
  double lo = std::numeric_limits<double>::infinity(), hi = -std::numeric_limits<double>::infinity();
  void add(double v) { lo = std::min(lo, v), hi = std::max(hi, v); }
  std::optional<ImVec4> color(const Metric &m, const HS *h, const EvalStat &e) const {
    if (!h || !has_value(*h, m) || !(lo < hi))
      return std::nullopt;
    const double t = (m.get(*h, e) - lo) / (hi - lo);
    return bad_good(static_cast<float>(m.grade.b > m.grade.a ? t : 1.0 - t));
  }
};

// 数值列 (kCols::fmt) 一格的文本: h = 选定持有期的汇总; 无值 → kNa (has = false)
struct NumText {
  char s[24];
  bool has;
};

// ---- 编辑器 (factors/Editor.cpp) ----
int expr_input_cb(ImGuiInputTextCallbackData *d);
void insert_op(TabFactorsState &ui, const fx::OpInfo &o);
void insert_picker(TabFactorsState &ui, const FeatureTable &ft);
// ---- 表 (factors/Cells.cpp) ----
const std::string &col_tip(Col c);
const FilterField *filter_field(std::string_view name);
const char *filter_desc(const FilterField &f);
void build_order(FactorView &v, const TabFactorsState &ui, const FactorsUIContext &ctx);
void clipped_text(const std::string &s, float max_w, const ImVec4 &c);
NumText num_text(Col c, const FactorRow &r, const HS *h);
void num_cell(const NumText &t, float w, std::optional<ImVec4> color);
void fixed_cell(Col c, const FactorRow &r, const FactorsUIContext &ctx, bool editing, bool folio, RowKind kind, rule::HoldId hold);

} // namespace alpha::gui::detail
