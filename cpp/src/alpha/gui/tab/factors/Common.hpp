// Alpha → Factors 页 (TabFactors) 的内部件 (TabFactors / factors/*.cpp 共用): 列模型 kCols / 过滤字段 / 截面渐变 / 数值格 + 一帧的批量对象 / 源串解析 + 各件的入口
//   TabFactors = sync_factors + 骨架 (批量对象 / 源串解析 → 各件的序); Head = 1. 区 (作用域 / 后端 / Hold / 停止 · 重扫 / 状态 / 三组批量 + 组合小框);
//   Editor = 2. 因子编辑器 (浮动窗口 + 插入捷径); Table = 3. 表 (计数 / 编辑器开关 / 过滤气泡 + 行循环); Popups = 弹窗; Cells = 列提示 / 过滤 / 显示序 / 各格的画法
#pragma once

#include "alpha/gui/tab/TabFactors.hpp"
#include "lib/factor/expr/Expr.hpp"
#include "shared/gui/task/Task.hpp" // status_color / text_progress

#include "imgui.h"

#include <algorithm>
#include <cassert>
#include <limits>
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
// stat 是否当前池算的 (不是 → 整行标灰); 评估年数不同只在 period 列标红提醒, 不挡任何东西 (评估期首末随库落盘日走, 不比)
inline bool scope_matches(const FactorRow &r, const FactorViewContext &ctx) { return r.scope.pool == ctx.pool; }
inline bool years_match(const FactorRow &r, const FactorViewContext &ctx) { return r.scope.years == ctx.years; }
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
//   *h: 父行 = 其代表权重的 (各权重在自身 *h 下 score 最高者, 不随 Hold 变); 文件级行 = -; 与当前 Hold 同 → 绿, 否则红
//   frm (frame): 标签取超额 (减截面均值); 只做多, 一组满仓 cap 只, 不足按只数/cap 建仓, 超出均分, 空组记 0; CS 根 = CsRank / CsNormRank / CsZ, TS 根 = TsRankRoll 5 日 (组可空 → long / flat)
//   period: 结束 = 所用库最近落盘日; 用了 lob.* 的只有 Lob 库建库以来的几个月
//   sts (status) BROKEN 原因: 文件 / type / name_cn / 表达式不合, 根非归一, 权重不是模板的实例, 组 id 不合; 文件不动, 手动处理
//   time = 子树全部算子节点之和 (共享节点算给每个用它的因子); CPU 全核 wall / GPU 纯 kernel
//   cover% = 覆盖组四项 (kMetrics 同序) 取整, 各自按 grade 着色; 每项右对齐到 3 位数字宽 (比例字体下逐行对齐)
//   layer~ = HoldStat::group (组每期超额均值, 已定向), 按本行 max|·| 缩放 (看形状, 行间不比幅度); 排序键 = mono
//   buf~ = 调仓缓冲 (HoldEval::buf): 持仓率 (秩前 M) × 缓冲率各本的满仓年化净多头 (Config 口径段与费率), 按值上色 (0 中性, ±30% 饱和, 同 Inspect); 排序键 = 有效本的最优净多头
//   ic~ / alpha~: KLL PDF 峰值归一; ic~ x 域 ±max|rIC| 0 居中; alpha~ 池内有效格截尾 ≈ [P0.4, P99.6], 与持有期无关; Run 时算, 落文件 stat
//   tod~ = HoldEval::tod (全部开仓行, 与调仓时刻无关); 择时口径 (CS × 日内层) 的 Stat 列 / 小图都取 peak (只在调仓时刻 HoldStat::row 调仓), tod~ 悬停标出该时刻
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
    {kColHoldSrc, "*h", "该权重是在哪个持有期下搜出来的 (绿 = 与当前 Hold 同, 红 = 不同)", true},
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
    {kColTime, "time", "本权重 DAG 耗时 (ms)；悬停看整因子作业耗时占比", true, M::Count, "%.0f"},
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
    {kColBuffer, "内buf~",
     "调仓缓冲热力图 (当前 Hold; 锚点型 close / T+1开 不交接, 各列同一份; 版式同 Inspect): 横 = 缓冲率 N (左 0 → 右 1), 纵 = 持仓率 (持秩前 1 / 2 / 5 / 10 / 20 / 40 / 60 / 80%, 自上而下)\n"
     "• 色 = 净多头 (扣 Config 费率与成本口径段) 的值: 年化 ≥ +30% 全红, ≤ −30% 全绿, 0 灰; 日均持仓不足 5 只暗灰; 涨跌停都不交易\n"
     "• 悬停放大 (带数值, 框 = 最优本); 排序 = 最优本的净多头",
     true},
    {kColOos, "外buf~", "样本外调仓缓冲热力图 (与内buf~ 同色标和布局)\n• 悬停放大 (带数值, 框 = 最优本); 不参与排序或过滤", false},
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

// 一帧的批量对象 (骨架算一次, 各件同读): 都是因子级 (整个文件的全部档, 与当前 Hold 无关), 按文件去重, 恒按表的显示序;
//   <动作>选中 = 选中行所在文件 ⇄ <动作>全部 = 过了过滤的全部文件 (暗灰段不算), 一对只差对象
struct Batch {
  bool busy = false;                                                   // 有请求在跑: 它要写因子文件, 改文件 / 发新请求都让路
  rule::HoldId hold{};                                                 // 当前 Hold
  bool can_eval = false;                                               // 可发评估作业 (不忙 + 资产轴就绪 + 本层有标签)
  int broken = 0, n_files = 0;                                         // BROKEN 行数 / 全部因子数
  std::vector<std::string> picked_files, pick_files, all_files;        // 选中行所在文件 (选中序) / 其按显示序 / 过了过滤的全部文件
  std::vector<std::string> run_pick, run_all, search_pick, search_all; // 其中可 Run (有有效权重) / 可 Search (模板解析过) 的
  std::string holds_desc;                                              // Search 所搜的档 = 本层全部标签档 (标签组序)
};
Batch batch_of(const FactorView &v, const FactorViewContext &ctx, bool busy);
// 文件 → 作业表 (search = 按力度 pts Search 本层全部档后 Run ⇄ 只 Run)
app::FactorsSpec jobs_of(const std::vector<std::string> &fs, bool search, int pts);
// 批量对象的说法: 一个 → 文件名, 多个 → 个数
inline std::string picked_text(const std::vector<std::string> &fs) { return fs.size() == 1 ? fs.front() : "选中的 " + std::to_string(fs.size()) + " 个因子"; }

// 编辑器源串的每帧解析 (编辑器窗口 / 保存弹窗同读)
struct Parsed {
  bool blank = true;
  std::string err;
  factor::expr::Expr expr;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
};

// ---- 1. 区 (factors/Head.cpp): act = 本帧要发的作业表 (件里置) ----
void head(app::FactorsService &service, FactorView &v, TabFactorsState &ui, int &backend, app::PortfolioState &pui, const FactorViewContext &ctx, const Batch &b,
          std::optional<app::FactorsSpec> &act);
// ---- 2. 编辑器 (factors/Editor.cpp) ----
Parsed parse_expr(const TabFactorsState &ui, const FeatureTable &ft);
// 载入一个因子基 (edit = 进编辑模式, 否则 = 复制为新因子): 模板解析过 → 多行缩进, 否则文件原串
void load_factor(TabFactorsState &ui, const FactorRow &r, bool edit);
void clear_inputs(TabFactorsState &ui);
void editor(TabFactorsState &ui, const std::vector<FactorRow> &rows, const FactorViewContext &ctx, const Batch &b, const Parsed &ps, std::optional<app::FactorsSpec> &act);
int expr_input_cb(ImGuiInputTextCallbackData *d);
void insert_op(TabFactorsState &ui, const fx::OpInfo &o);
void insert_picker(TabFactorsState &ui, const FeatureTable &ft);
// ---- 3. 表 (factors/Table.cpp) ----
void table(FactorView &v, TabFactorsState &ui, const app::PortfolioState &pui, const FactorViewContext &ctx, const Batch &b);
// ---- 弹窗 (factors/Popups.cpp): 保存确认 / 删除确认 / 不能加 / 换收益口径确认; 成功 → 重扫 ----
void popups(TabFactorsState &ui, const FactorViewContext &ctx, const Batch &b, const Parsed &ps, std::optional<app::FactorsSpec> &act);
// ---- 格 (factors/Cells.cpp) ----
const std::string &col_tip(Col c);
const FilterField *filter_field(std::string_view name);
const char *filter_desc(const FilterField &f);
void build_order(FactorView &v, const TabFactorsState &ui, const FactorViewContext &ctx);
void clipped_text(const std::string &s, float max_w, const ImVec4 &c);
NumText num_text(Col c, const FactorRow &r, const HS *h);
void num_cell(const NumText &t, float w, std::optional<ImVec4> color);
void time_tip(const FactorRow &r);
void oos_cell(const app::OosBatch::Entry *entry, const app::OosBatch &batch);
void fixed_cell(Col c, const FactorRow &r, const FactorViewContext &ctx, bool editing, bool folio, RowKind kind, rule::HoldId hold);

} // namespace alpha::gui::detail
