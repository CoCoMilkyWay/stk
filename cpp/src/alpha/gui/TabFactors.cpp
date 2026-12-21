// Tab Factors — 见头文件
#include "alpha/gui/TabFactors.hpp"
#include "alpha/gui/PortfolioBoxes.hpp" // render_portfolio_boxes
#include "base/Format.hpp"
#include "factor/GpuRun.hpp"    // available / device_name
#include "factor/stat/Roll.hpp" // score_of: 父行代表权重
#include "kit/Sparkline.hpp"    // ic~ / tod~ / alpha~ / layer~ / buf~ 列迷你图
#include "kit/Task.hpp"         // status_color / text_progress
#include "kit/TodAxis.hpp"

#include "imgui.h"
#include "imgui_internal.h" // ImGuiTable: 名字格列起点
#include "implot.h"
#include "kit/Kit.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <iterator>
#include <limits>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::gui {

namespace {

namespace fx = factor::expr;
using M = MetricId;

template <class T>
bool contains(const std::vector<T> &v, const T &x) { return std::find(v.begin(), v.end(), x) != v.end(); }

// ============================================================================
// 编辑器: 源串手写, 插入 ▾ 只是打字的捷径 (算子带齐元位与裸键参数, 有选区则包住选区); 合法性全交给每帧 parse
// ============================================================================

bool contains_ci(std::string_view hay, std::string_view needle) {
  if (needle.empty())
    return true;
  const auto lower = [](char c) { return static_cast<char>((c >= 'A' && c <= 'Z') ? c + 32 : c); };
  for (size_t i = 0; i + needle.size() <= hay.size(); ++i) {
    bool ok = true;
    for (size_t j = 0; j < needle.size() && ok; ++j)
      ok = lower(hay[i + j]) == lower(needle[j]);
    if (ok)
      return true;
  }
  return false;
}

// 文本框活动时每帧: 记选区; 插入后的那次聚焦把光标放到 set_cursor
int expr_input_cb(ImGuiInputTextCallbackData *d) {
  TabFactorsState &ui = *static_cast<TabFactorsState *>(d->UserData);
  if (ui.set_cursor >= 0) {
    d->CursorPos = d->SelectionStart = d->SelectionEnd = std::min(ui.set_cursor, d->BufTextLen);
    ui.set_cursor = -1;
  }
  ui.sel_a = std::min(d->SelectionStart, d->SelectionEnd);
  ui.sel_b = std::max(d->SelectionStart, d->SelectionEnd);
  return 0;
}

// 源串的选区 [sel_a, sel_b) 换成 head + 选区原文 + tail, 光标落在选区原文之后
void splice(TabFactorsState &ui, std::string_view head, std::string_view tail, bool keep_sel) {
  std::string s = ui.expr_buf;
  const size_t b = std::min(static_cast<size_t>(ui.sel_b), s.size()), a = std::min(static_cast<size_t>(ui.sel_a), b);
  const std::string sel = keep_sel ? s.substr(a, b - a) : std::string();
  s.replace(a, b - a, std::string(head) + sel + std::string(tail));
  assert(s.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
  std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", s.c_str());
  ui.sel_a = ui.sel_b = ui.set_cursor = static_cast<int>(a + head.size() + sel.size());
}

// 插入算子: "名(" + [选区] + 余下元位 + 声明的参数 (裸键 = 自由参数, 由 Search 搜; TsConst 的 k 要改成 k=值) + ")". 0 元算子不包选区
void insert_op(TabFactorsState &ui, const fx::OpInfo &o) {
  std::string tail;
  for (int a = 1; a < (fx::nary(o) ? 2 : o.arity); ++a)
    tail += ", ";
  for (std::string_view ps = o.params; !ps.empty();) {
    const size_t e = std::min(ps.find(','), ps.size());
    tail.append(o.arity || !tail.empty() ? ", " : "").append(ps.substr(0, e));
    ps.remove_prefix(std::min(e + 1, ps.size()));
  }
  if (o.arity == 0)
    ui.sel_a = ui.sel_b;
  splice(ui, std::string(o.name) + "(", tail + ")", o.arity > 0);
}

// 插入 ▾ 的弹出列表: 过滤框 + 算子 (本层退化的不列) + 特征
void insert_picker(TabFactorsState &ui, const FeatureTable &ft) {
  if (ImGui::IsWindowAppearing()) {
    ui.pick_buf[0] = '\0';
    ImGui::SetKeyboardFocusHere();
  }
  ImGui::SetNextItemWidth(-FLT_MIN);
  ImGui::InputTextWithHint("##pick", "过滤: 算子名 / 中文名 / 特征 code", ui.pick_buf, sizeof(ui.pick_buf));
  const std::string_view f(ui.pick_buf);
  ImGui::Separator();
  ImGui::TextDisabled("算子");
  for (int i = 0; i < fx::kOpCount; ++i) {
    const fx::OpInfo &o = fx::kOps[i];
    if (fx::layer_ok(o, ft.seg) || (!contains_ci(o.name, f) && !contains_ci(o.c_name, f)))
      continue;
    char label[96];
    std::snprintf(label, sizeof(label), "%s  %s", o.name, o.c_name);
    if (ImGui::Selectable(label)) {
      insert_op(ui, o);
      ImGui::CloseCurrentPopup();
    }
    if (ImGui::IsItemHovered())
      kit::tip("%s\n• 参数 %s", o.note, o.params[0] ? o.params : "无");
  }
  ImGui::TextDisabled("特征");
  for (const FeatureCol &c : ft.x.leaves) {
    if (!c.allowed || !contains_ci(c.code, f))
      continue;
    if (ImGui::Selectable(c.code.c_str())) {
      splice(ui, c.code, {}, false);
      ImGui::CloseCurrentPopup();
    }
  }
}

// ============================================================================
// 表: 列模型 = 一张 kCols (显示序 = Col 枚举序), Stat 列指向指标表 kMetrics 的一项 (定义 / 着色同一份);
//     数值列 (Stat 列 + time / ops / feats / slots) 表内一律按 kCols::fmt 紧凑定位小数 (卡片仍按指标的全精度), 右对齐到该列本帧最宽 (含表头) → 小数点逐行对齐, 列名同右缘;
//     其余左对齐: 文本 / 标签 (type / 名字 / *h / frm / period / sts; period 左齐 = 年数对齐) / 自身已对齐的复合格 (cover%) / 按钮 / 定宽小图
// ============================================================================

// 该行选定持有期的汇总; 没有 → nullptr
const HS *hold_of(const FactorRow &r, rule::HoldId hold) { return r.has_stat ? r.find_hold(hold) : nullptr; }
// stat 是否当前池算的 (不是 → 整行标灰); 评估年数不同只在 period 列标红提醒, 不挡任何东西 (评估期首末随库落盘日走, 不比)
bool scope_matches(const FactorRow &r, const FactorsUIContext &ctx) { return r.scope.pool == ctx.pool; }
bool years_match(const FactorRow &r, const FactorsUIContext &ctx) { return r.scope.years == ctx.years; }
// 评估年数的说法: 0 = 全期
std::string years_text(int years) { return years ? "近 " + std::to_string(years) + " 年" : std::string("全期"); }

// 评估期长度 "X年Y月" (整月 = base::months_full); 不足一月 "<1月"
std::string period_text(base::Ymd lo, base::Ymd hi) {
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

// 列提示 (只拼一次): Stat 列 = 指标说明 + 范围 / 最优; 显示的是选定持有期的值, 样本 < 3 为空; 字色 = 本页截面渐变 (最差红 → 最好绿)
const std::string &col_tip(Col c) {
  static const std::array<std::string, kColN> tips = [] {
    std::array<std::string, kColN> a;
    for (int i = 0; i < kColN; ++i) {
      if (!kCols[i].stat()) {
        a[static_cast<size_t>(i)] = kCols[i].tip;
        continue;
      }
      const Metric &m = metric(kCols[i].metric);
      assert(m.grade.kind == Grade::kLine && "Stat 列须是 Line (截面渐变取它的好坏方向)");
      a[static_cast<size_t>(i)] = std::string(m.desc) + "\n• 范围 " + m.range + ", 最优 " + m.best + "\n• 字色 = 本页截面: 最差红 → 最好绿\n• cover% 后的 … 按钮看全部持有期";
    }
    return a;
  }();
  return tips[static_cast<size_t>(c)];
}

// tod~ 最好的一点: 择时口径 (row ≥ 0) = 调仓时刻所在点 (w = tod_bin), 否则 = 均值最高的点; 无样本 → −1
int tod_best(const MiniTod &t, int row, int w) {
  if (row >= 0)
    return row / w;
  int b = -1;
  for (int i = 0; i < t.n; ++i)
    if (!std::isnan(t.y[i]) && (b < 0 || t.y[i] > t.y[b]))
      b = i;
  return b;
}

// 排序键 (sheet_order): 文本列 (name_en / name_cn) 按串, 其余按数值 (无值 = kNoKey, 恒末)
kit::SheetKey col_key(Col c, const FactorRow &r, rule::HoldId hold, const FactorsUIContext &ctx) {
  const HS *h = hold_of(r, hold);
  if (kCols[c].stat())
    return h ? metric(kCols[c].metric).get(*h, r) : kit::kNoKey;
  switch (c) {
  case kColType:
    return r.ret;
  case kColNameEn:
    return r.name_en;
  case kColNameCn:
    return r.name_cn;
  case kColHoldSrc:
    return r.hold_src;
  case kColFrame:
    return r.error.empty() ? static_cast<double>(r.frame) : kit::kNoKey;
  case kColPeriod:
    return r.has_stat ? static_cast<double>(r.scope.days) : kit::kNoKey;
  case kColTime:
    return r.has_stat ? r.eval_ms : kit::kNoKey;
  case kColTod: {
    const MiniTod *t = r.has_stat ? r.find_tod(hold) : nullptr;
    const int b = t ? tod_best(*t, h ? h->row : -1, tod_bin(ctx.ft->seg)) : -1;
    return b >= 0 ? t->y[b] : kit::kNoKey;
  }
  case kColLayers:
    return h ? metric(M::Mono).get(*h, r) : kit::kNoKey;
  case kColBuffer: {
    BufGrid g;
    if (!h || !buf_grid(r, *h, ctx.fee, ctx.amount, g))
      return kit::kNoKey;
    const BufAt b = buf_best(g);
    return b.r >= 0 ? g.at(b).net : kit::kNoKey;
  }
  case kColOps:
    return r.n_ops;
  case kColFeats:
    return r.n_features;
  case kColSlots:
    return r.n_slots;
  default:
    assert(false && "不可排序的列");
    return 0.0;
  }
}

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
const FilterField *filter_field(std::string_view name) {
  const auto it = std::find_if(std::begin(kFilterFields), std::end(kFilterFields), [&](const FilterField &f) { return name == f.name; });
  return it == std::end(kFilterFields) ? nullptr : it;
}
const char *filter_desc(const FilterField &f) {
  return f.m != M::Count ? metric(f.m).desc : f.c == kColBuffer ? "调仓缓冲: 有效本里最优的满仓年化净多头 (%/年)"
                                                                : kCols[f.c].tip;
}
// 该行在持有期 hold 下的字段值; 无值 → nullopt
std::optional<double> filter_value(const FilterField &f, const FactorRow &r, rule::HoldId hold, const FactorsUIContext &ctx) {
  if (f.m != M::Count) {
    const HS *h = hold_of(r, hold);
    return h && has_value(*h, metric(f.m)) ? std::optional<double>(metric(f.m).get(*h, r)) : std::nullopt;
  }
  if (f.c == kColBuffer) {
    const double k = col_key(kColBuffer, r, hold, ctx).x;
    return std::isfinite(k) ? std::optional<double>(100.0 * k) : std::nullopt;
  }
  return r.error.empty() && !r.expr.empty() ? std::optional<double>(col_key(f.c, r, hold, ctx).x) : std::nullopt;
}
// 全部条件都过 (无条件 = 过; 无值 = 不过)
bool filter_pass(const std::vector<FactorFilter> &fs, const FactorRow &r, rule::HoldId hold, const FactorsUIContext &ctx) {
  for (const FactorFilter &x : fs) {
    const FilterField *f = filter_field(x.field);
    assert(f && "过滤字段须认得 (载入时已校验)");
    const std::optional<double> v = filter_value(*f, r, hold, ctx);
    if (!v || (x.ge ? *v < x.v : *v > x.v))
      return false;
  }
  return true;
}

// 显示序 (sync_factors / 表头点排序当帧同用): 先按过滤分两段 (过的在前 ⇄ 过滤掉的在后, 暗灰), 段内各按排序键排 (不排 = 文件序).
// 一个文件在一段里 = 它落在该段的行 (多权重因子可两段各一份): 代表行 = 其中在自身 *h 下 score (中位窗目标, 同 Search) 最高的有效权重 (与当前 Hold 无关)
// (无分 → 首个有效 → 首行); 有权重的文件可展开 (文件级行 hold_src −1 不可), 展开的子行紧随, 只列本段的, 按同一键排
void build_order(FactorView &v, const TabFactorsState &ui, const FactorsUIContext &ctx) {
  const std::vector<FactorRow> &rows = v.rows;
  const rule::HoldId hold = v.hold(*ctx.ft);
  struct FileRows {
    int b, e, rep; // 文件的行 rows [b, e) / 本段代表行
    bool out;      // 本段 = 过滤掉的行
  };
  std::vector<uint8_t> pass(rows.size());
  for (size_t i = 0; i < rows.size(); ++i)
    pass[i] = filter_pass(ui.filters, rows[i], hold, ctx);
  const auto in = [&](const FileRows &f, int i) { return static_cast<bool>(pass[static_cast<size_t>(i)]) != f.out; };
  std::vector<FileRows> files;
  for (int b = 0, e = 0; b < static_cast<int>(rows.size()); b = e) {
    for (e = b + 1; e < static_cast<int>(rows.size()) && rows[static_cast<size_t>(e)].file == rows[static_cast<size_t>(b)].file; ++e)
      ;
    for (const bool out : {false, true}) {
      FileRows f{b, e, -1, out};
      int first = -1, first_ok = -1;
      double best = 0.0;
      for (int i = b; i < e; ++i) {
        const FactorRow &r = rows[static_cast<size_t>(i)];
        if (!in(f, i))
          continue;
        if (first < 0)
          first = i;
        if (!inspectable(r))
          continue;
        if (first_ok < 0)
          first_ok = i;
        if (const factor::stat::Roll *rl = row_roll(r, static_cast<rule::HoldId>(r.hold_src)))
          if (const double sc = factor::stat::score_of(*rl); std::isfinite(sc) && (f.rep < 0 || sc > best))
            f.rep = i, best = sc;
      }
      if (f.rep < 0)
        f.rep = first_ok >= 0 ? first_ok : first;
      if (f.rep >= 0)
        files.push_back(f);
    }
  }
  const auto key = [&](int i) { return col_key(static_cast<Col>(ui.sort.col), rows[static_cast<size_t>(i)], hold, ctx); }; // 每行只取一次 (buf~ 要建一张 BufGrid)
  sheet_order(files, ui.sort, [&](const FileRows &f) { return key(f.rep); }, [](const FileRows &f) { return f.out; });
  v.order.clear();
  for (const FileRows &f : files) {
    const FactorRow &head = rows[static_cast<size_t>(f.b)];
    const bool expandable = head.hold_src >= 0;
    v.order.push_back({f.rep, expandable ? RowKind::Parent : RowKind::Flat, f.out});
    if (!expandable || !contains(ui.expanded, head.file))
      continue;
    std::vector<int> kids;
    for (int i = f.b; i < f.e; ++i)
      if (in(f, i))
        kids.push_back(i);
    sheet_order(kids, ui.sort, key);
    for (const int k : kids)
      v.order.push_back({k, RowKind::Child, f.out});
  }
}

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

// 持有期对比卡片: 精简头部 + 转置表 (行 = kMetrics 按组, 列 = 持有期), 有区间的指标按固定区间着色
void stat_card(const FactorRow &r, const FactorsUIContext &ctx) {
  ImGui::TextDisabled("%s%s | %s %s%s %s..%s | 满仓 %.1f | %.3f ms", factor::stat::frame_name(r.frame),
                      !scope_matches(r, ctx) ? " (池≠当前, 需重跑)" : "", r.scope.pool.c_str(),
                      years_text(r.scope.years).c_str(), years_match(r, ctx) ? "" : " (≠当前年数)", base::dash(r.scope.start_date).c_str(), base::dash(r.scope.end_date).c_str(), r.n_hold ? static_cast<double>(r.hold[0].cap) : 0.0,
                      r.eval_ms);
  if (!ImGui::BeginTable("HoldStatTip", 2 + r.n_hold, ImGuiTableFlags_SizingFixedFit))
    return;
  ImGui::TableSetupColumn("指标");
  ImGui::TableSetupColumn("说明");
  std::string names[rule::kHoldCount];
  for (int k = 0; k < r.n_hold; ++k) {
    names[k] = hold_name(r.hold[k].hold);
    ImGui::TableSetupColumn(names[k].c_str());
  }
  kit::head_row();
  Group cur = Group::Count;
  for (const Metric &m : kMetrics) {
    if (!group_info(m.group).card)
      continue;
    if (m.group != cur) { // 组标题行
      cur = m.group;
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, group_bg(cur));
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", group_info(cur).name);
      ImGui::TableNextColumn();
      ImGui::TextDisabled("%s", group_info(cur).desc);
    }
    ImGui::TableNextRow();
    ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, group_bg(cur));
    ImGui::TableNextColumn();
    ImGui::Text("  %s", m.name);
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(m.desc);
    for (int k = 0; k < r.n_hold; ++k) {
      ImGui::TableNextColumn();
      metric_cell(&r.hold[k], m, r, grade_color(m, &r.hold[k], r));
    }
  }
  ImGui::EndTable();
}

ImVec2 spark_size() { return ImVec2(kit::spark_width() * 2.f / 3.f, ImGui::GetTextLineHeight()); } // 因子表迷你图收窄 (列多)

// 分布小图一格 (ic~ / alpha~ 列): 点列两端补到含 0 (全表同口径; center = 补到 ±max|x|, 0 居中), 以 0 为界红绿; 悬停 ImPlot 放大 (同 Features Dist 列)
void mini_pdf_cell(const MiniPdf *p, const char *title, bool center) {
  if (!p || !p->has()) {
    ImGui::TextDisabled("%s", base::kNa);
    return;
  }
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return;
  static std::vector<float> xs, ys; // GUI 单线程, 帧内复用
  xs.clear();
  ys.clear();
  const float m = std::max(-p->lo, p->hi);
  const float lo = center ? -m : std::min(p->lo, 0.f);
  const float hi = center ? m : std::max(p->hi, 0.f);
  if (p->lo > lo)
    xs.push_back(lo), ys.push_back(0.f);
  for (int i = 0; i < kMiniPdfPts; ++i)
    xs.push_back(p->lo + (p->hi - p->lo) * static_cast<float>(i) / (kMiniPdfPts - 1)), ys.push_back(p->y[i]);
  if (p->hi < hi)
    xs.push_back(hi), ys.push_back(0.f);
  const int n = static_cast<int>(xs.size());
  if (!kit::sparkline(xs.data(), ys.data(), n, size, kit::kUp, &kit::kDn))
    return;
  ImGui::BeginTooltip();
  ImGui::TextUnformatted(title);
  if (ImPlot::BeginPlot("##mini_pdf", kit::spark_tip_size(), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(nullptr, "pdf / 峰", 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, xs.front(), xs.back(), ImPlotCond_Always);
    const int k = static_cast<int>(std::lower_bound(xs.begin(), xs.end(), 0.f) - xs.begin());
    if (k > 0) {
      ImPlot::SetNextLineStyle(kit::kDn, 2.0f);
      ImPlot::PlotLine("##neg", xs.data(), ys.data(), std::min(k + 1, n));
    }
    if (k < n) {
      ImPlot::SetNextLineStyle(kit::kUp, 2.0f);
      ImPlot::PlotLine("##pos", xs.data() + k, ys.data() + k, n - k);
    }
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// tod~ 一格: 选定持有期的日内 rIC 柱, 横轴 = 日内轴 kTodMin (同 Inspect: 09:15–15:00 全天, 午休压成一点; 柱右缘 = 点末时刻, 宽封顶轴宽 1 / kTodBars, 日层只末尾一柱),
//   0 为界红绿, 最好的一点黄 (择时口径 = 调仓时刻所在点, 否则均值最高点); 悬停 ImPlot 放大
void tod_cell(const FactorRow &r, const HS *h, rule::HoldId hold, const FactorsUIContext &ctx) {
  static const ImVec4 kBest(1.f, 0.85f, 0.2f, 1.f);
  const MiniTod *t = r.has_stat ? r.find_tod(hold) : nullptr;
  if (!t || !t->has()) {
    ImGui::TextDisabled("%s", base::kNa);
    return;
  }
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return;
  const int S = ctx.ft->seg, w = tod_bin(S), row = h ? h->row : -1, best = tod_best(*t, row, w);
  const factor::Geo g = factor::geo_of(S);
  const double lo = 0.0, hi = kit::kTodMin.hi(), cap = (hi - lo) / kTodBars;
  double x0[kMiniTodPts], x1[kMiniTodPts];
  for (int i = 0; i < t->n; ++i) {
    const kit::TodSpan sp = kit::kTodMin.span(g, i * w, std::min(S, (i + 1) * w) - 1);
    x1[i] = sp.b, x0[i] = sp.b - std::min(sp.b - sp.a, cap);
  }
  if (!kit::sparkspans(x0, x1, t->y, t->n, lo, hi, size, kit::kUp, kit::kDn, best, kBest))
    return;
  const std::vector<std::string> clk = row_clocks(ctx.ft->lv);
  ImGui::BeginTooltip();
  ImGui::Text("日内 rIC · %s", hold_name(hold).c_str());
  if (best >= 0)
    ImGui::TextColored(kBest, "%s %s  rIC %+.4f", row >= 0 ? "调仓" : "最好", clk[static_cast<size_t>(row >= 0 ? row : std::min(S, (best + 1) * w) - 1)].c_str(),
                       static_cast<double>(t->y[best]));
  if (ImPlot::BeginPlot("##tod", kit::spark_tip_size(), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(nullptr, nullptr, 0, ImPlotAxisFlags_AutoFit);
    ImPlot::SetupAxisLimits(ImAxis_X1, lo - 5.0, hi + 5.0, ImPlotCond_Always);
    kit::kTodMin.marks(ImAxis_X1);
    for (int i = 0; i < t->n; ++i) {
      if (std::isnan(t->y[i]))
        continue;
      const double bw = x1[i] - x0[i], xc = x1[i] - 0.5 * bw, v = t->y[i];
      ImGui::PushID(i);
      ImPlot::SetNextFillStyle(i == best ? kBest : v > 0.0 ? kit::kUp
                                                           : kit::kDn);
      ImPlot::PlotBars("##b", &xc, &v, 1, bw);
      ImGui::PopID();
    }
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// cover% 一格: {val,rank,trig,util} 取整, 各按 grade 着色, 每项右对齐到 3 位数字宽 (行间对齐); 无该持有期 → "-"
void cover_cell(const HS *h, const FactorRow &r) {
  if (!h) {
    ImGui::TextDisabled("%s", base::kNa);
    return;
  }
  const float slot = ImGui::CalcTextSize("000").x;
  ImGui::TextUnformatted("{");
  for (const MetricId id : {M::Val, M::Rank, M::Trig, M::Util}) {
    const Metric &m = metric(id);
    ImGui::SameLine(0, 0);
    if (id != M::Val) {
      ImGui::TextUnformatted(",");
      ImGui::SameLine(0, 0);
    }
    char buf[16] = "-";
    if (has_value(*h, m))
      std::snprintf(buf, sizeof(buf), "%.0f", m.get(*h, r));
    const ImVec2 p = ImGui::GetCursorScreenPos();
    ImGui::SetCursorScreenPos(ImVec2(p.x + std::max(0.f, slot - ImGui::CalcTextSize(buf).x), p.y));
    if (const std::optional<ImVec4> c = grade_color(m, h, r))
      ImGui::TextColored(*c, "%s", buf);
    else
      ImGui::TextDisabled("%s", buf);
  }
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted("}");
}

// layer~ 一格: 选定持有期 G1 → G20 每期超额均值 (HoldStat::group) 的上下柱, 0 为界红绿; 悬停 ImPlot 放大 (bp/期)
void layers_cell(const HS *h, rule::HoldId hold) {
  if (!h || !has_value(*h, metric(M::Mono))) {
    ImGui::TextDisabled("%s", base::kNa);
    return;
  }
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size) || !kit::sparkbars(h->group, factor::stat::kGroups, size, kit::kUp, kit::kDn))
    return;
  constexpr int K = factor::stat::kGroups;
  double xs[K], up[K], down[K];
  for (int k = 0; k < K; ++k) {
    const double v = 1e4 * h->group[k];
    xs[k] = k + 1, up[k] = std::max(v, 0.0), down[k] = std::min(v, 0.0);
  }
  ImGui::BeginTooltip();
  ImGui::Text("终期分层 (%s, G1 → G20 每期超额均值; mono %+.3f)", hold_name(hold).c_str(), h->mono);
  if (ImPlot::BeginPlot("##layers", kit::spark_tip_size(), ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes("组", "bp / 期", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
    ImPlot::SetNextFillStyle(kit::kUp);
    ImPlot::PlotBars("##up", xs, up, K, 0.7);
    ImPlot::SetNextFillStyle(kit::kDn);
    ImPlot::PlotBars("##down", xs, down, K, 0.7);
    ImPlot::EndPlot();
  }
  ImGui::EndTooltip();
}

// buf~ 一格: 选定持有期的迷你热力图 (版式同 Inspect: 横 = 缓冲率, 纵 = 持仓率; 净多头按值上色, ±30% 饱和); 悬停放大 (带数值) + 最优格
void buf_cell(const FactorRow &r, const HS *h, rule::HoldId hold, const FactorsUIContext &ctx) {
  BufGrid g;
  if (!h || !buf_grid(r, *h, ctx.fee, ctx.amount, g)) {
    ImGui::TextDisabled("%s", base::kNa);
    return;
  }
  const ImVec2 size = spark_size();
  if (!kit::spark_visible(size))
    return;
  if (buf_heat(g, BufMetric::Net, size, false).r < 0)
    return;
  ImGui::BeginTooltip();
  ImGui::Text("调仓缓冲 (%s, 净多头 %%/年; 成本 %s)", hold_name(hold).c_str(), amount_name(g.amount).c_str());
  if (const BufAt b = buf_best(g); b.r >= 0)
    ImGui::Text("最优: %s  N=%g  →  %+.1f%%/年 (年换手 %.0f, 日均 %.1f 只)", buf_row_name(b.r).c_str(), factor::stat::buf_n(b.n), 100.0 * g.at(b).net, g.at(b).turn, g.at(b).hold);
  else
    ImGui::TextDisabled("无日均持仓 ≥ %.0f 只的本", kBufMinHold);
  buf_heat(g, BufMetric::Net, ImVec2(ImGui::GetFontSize() * 20, ImGui::GetFontSize() * 14), true);
  ImGui::EndTooltip();
}

// holds 列一格: 小按钮, 点开对比卡片 (弹窗, 头行首 ✕ 关); 无 stat → "-"
void hold_cmp_cell(const FactorRow &r, const FactorsUIContext &ctx) {
  if (!r.has_stat) {
    ImGui::TextDisabled("%s", base::kNa);
    return;
  }
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
  if (ImGui::SmallButton("…"))
    ImGui::OpenPopup("holds");
  ImGui::PopStyleVar();
  if (ImGui::BeginPopup("holds")) {
    if (ImGui::SmallButton("✕"))
      ImGui::CloseCurrentPopup();
    ImGui::SameLine();
    stat_card(r, ctx);
    ImGui::EndPopup();
  }
}

// 本层标签档里该基在本池还没搜过的持有期 (空 = 都搜过 / 不可搜 / live 档 (不搜)): status 列 "k/n 未搜", 悬停列出档; 返回是否画了
bool unsearched_tag(const FactorRow &r, const FactorsUIContext &ctx, bool same_line) {
  const rule::Holds miss = ctx.live() ? rule::Holds{} : unsearched(r, ctx.ft->y.holds);
  if (miss.n == 0)
    return false;
  if (same_line)
    ImGui::SameLine();
  ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%d/%d 未搜", miss.n, ctx.ft->y.holds.n);
  if (ImGui::IsItemHovered()) {
    std::string s;
    for (int i = 0; i < miss.n; ++i)
      s += " " + hold_name(miss.k[i]);
    kit::tip("未搜:%s\n本层能评的持有期 (Hold (?) 卡片) 里这些还没 Search 过 (如 agent 只写了会话那一档): Search 选中补齐", s.c_str());
  }
  return true;
}

// status 列: BROKEN / 缺库 / k/n 未搜 (没搜过, 不可搜时 = 未搜索) / 无权重 / no stat / ok / ≠scope (+ dup) (+ k/n 未搜)
void status_cell(const FactorRow &r, const FactorsUIContext &ctx) {
  const auto say = [](state::TaskStatus::Kind k, const char *s) { ImGui::TextColored(kit::status_color(k), "%s", s); };
  const auto dup = [&] {
    if (r.dup_of.empty())
      return;
    ImGui::SameLine();
    say(state::TaskStatus::Kind::Warn, "dup");
    if (ImGui::IsItemHovered())
      kit::tip("与 %s 同一模板", r.dup_of.c_str());
  };
  if (!r.error.empty()) {
    say(state::TaskStatus::Kind::Error, "BROKEN");
    if (ImGui::IsItemHovered())
      kit::tip("%s", r.error.c_str());
    return;
  }
  if (!r.lack.empty()) {
    say(state::TaskStatus::Kind::Muted, "缺库");
    if (ImGui::IsItemHovered())
      kit::tip("本池%s: 用不了这个因子基 (不评不搜)", r.lack.c_str());
    return;
  }
  if (r.hold_src < 0) { // 无可评权重: 没搜过 (只出 n/n 未搜) / 搜过无权重
    const bool fresh = r.searched.empty();
    if (!(fresh && unsearched_tag(r, ctx, false)))
      say(state::TaskStatus::Kind::Muted, fresh ? "未搜索" : "无权重");
    dup();
    if (!fresh)
      unsearched_tag(r, ctx, true);
    return;
  }
  if (!r.has_stat) {
    say(state::TaskStatus::Kind::Muted, "no stat");
  } else if (scope_matches(r, ctx)) {
    say(state::TaskStatus::Kind::Ready, "ok");
  } else {
    say(state::TaskStatus::Kind::Warn, "≠scope");
    if (ImGui::IsItemHovered())
      kit::tip("统计算在池 %s 上, 当前是 %s: 整行标灰, 重跑才换成当前池的", r.scope.pool.c_str(), ctx.pool.c_str());
  }
  dup();
  unsearched_tag(r, ctx, true);
}

// 一行字截到 max_w 宽 (超出按 UTF-8 字切, 补 …): 列宽不随长名撑开
void clipped_text(const std::string &s, float max_w, const ImVec4 &c) {
  if (ImGui::CalcTextSize(s.c_str()).x <= max_w) {
    ImGui::TextColored(c, "%s", s.c_str());
    return;
  }
  const float room = max_w - ImGui::CalcTextSize("…").x;
  size_t n = 0;
  for (size_t j = 1; n < s.size(); n = j++) {
    while (j < s.size() && (static_cast<unsigned char>(s[j]) & 0xC0) == 0x80)
      ++j;
    if (ImGui::CalcTextSize(s.data(), s.data() + j).x > room)
      break;
  }
  ImGui::TextColored(c, "%.*s…", static_cast<int>(n), s.data());
}

// 名字格的悬停: 表达式卡片 (父 / 文件级行 = 模板, 自由参数裸键名 (留空); 子 = 该档权重的具体串, 反向前导 '-') + 备注.
// 只有规范串进卡片 (模板解析过 / 权重无错); 解析不过的原串标红
void expr_tip(const FactorRow &r, RowKind kind) {
  const bool weight = kind != RowKind::Parent && !r.expr.empty();
  const std::string &raw = weight ? r.expr : r.expr_raw;
  const auto wrapped = [](const ImVec4 &c, const std::string &s) {
    ImGui::PushTextWrapPos(ImGui::GetCursorPosX() + ImGui::GetFontSize() * kit::kTipWrapEm);
    ImGui::TextColored(c, "%s", s.c_str());
    ImGui::PopTextWrapPos();
  };
  ImGui::BeginTooltip();
  ImGui::Text("%s  %s", r.name_en.c_str(), r.name_cn.c_str());
  ImGui::SameLine();
  if (weight)
    ImGui::TextDisabled("权重 (搜自 h %s)", hold_name(static_cast<rule::HoldId>(r.hold_src)).c_str());
  else
    ImGui::TextDisabled("模板 (裸键 = 自由参数, 全部交给 Search; 各档的值见 ▸ 子行)");
  if (weight ? r.error.empty() : !r.tmpl.empty())
    expr_card(weight ? r.expr : r.tmpl, false);
  else if (!raw.empty())
    wrapped(kit::status_color(state::TaskStatus::Kind::Error), raw);
  else
    ImGui::TextDisabled("%s", base::kNa);
  if (!r.note.empty()) {
    ImGui::Separator();
    wrapped(ImGui::GetStyleColorVec4(ImGuiCol_Text), r.note);
  }
  ImGui::EndTooltip();
}

// 数值列 (kCols::fmt) 一格的文本: h = 选定持有期的汇总; 无值 → kNa (has = false)
struct NumText {
  char s[24];
  bool has;
};
NumText num_text(Col c, const FactorRow &r, const HS *h) {
  const bool sized = r.error.empty() && !r.expr.empty();
  std::optional<double> v;
  if (kCols[c].stat()) {
    if (const Metric &m = metric(kCols[c].metric); h && has_value(*h, m))
      v = m.get(*h, r);
  } else if (c == kColTime) {
    if (r.has_stat)
      v = r.eval_ms;
  } else if (sized) {
    v = c == kColOps ? r.n_ops : c == kColFeats ? r.n_features
                                                : r.n_slots;
  }
  NumText t{{}, v.has_value()};
  if (v)
    std::snprintf(t.s, sizeof(t.s), kCols[c].fmt, *v);
  else
    std::snprintf(t.s, sizeof(t.s), "%s", base::kNa);
  return t;
}
// 数值格: 右对齐到 w (该列本帧最宽); color 空 = 原色
void num_cell(const NumText &t, float w, std::optional<ImVec4> color) {
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.f, w - ImGui::CalcTextSize(t.s).x));
  if (!t.has)
    ImGui::TextDisabled("%s", t.s);
  else if (color)
    ImGui::TextColored(*color, "%s", t.s);
  else
    ImGui::TextUnformatted(t.s);
}

// 固定列一格 (edit 列是勾选框 / type 列可切时是按钮 / 父行 name_en 前的展开箭头, 都在表循环里画); hold = 选定持有期 (cover% / layer~ / buf~ / ic~ 列);
// folio = 该行在当前组合里 (名字换色)
void fixed_cell(Col c, const FactorRow &r, const FactorsUIContext &ctx, bool editing, bool folio, RowKind kind, rule::HoldId hold) {
  const bool ok = r.error.empty();
  // 名字一格: 从格首起恰占 kNameEm (截断补 …, 余下补空 → 两列自适应宽相同), 编辑中 / 在组合里高亮, 其余子行暗; 整格悬停 = 全名与表达式卡片 (子行 = 该档权重)
  const auto named = [&](const std::string &s) {
    const ImGuiTable *tb = ImGui::GetCurrentTable();
    const float x1 = tb->Columns[tb->CurrentColumn].WorkMinX + ImGui::GetFontSize() * kNameEm;
    const bool child = kind == RowKind::Child;
    ImGui::BeginGroup();
    if (!s.empty() || !child) {
      if (s.empty())
        ImGui::TextDisabled("%s", base::kNa);
      else
        clipped_text(s, std::max(0.f, x1 - ImGui::GetCursorScreenPos().x),
                     editing ? kEditColor : folio ? kFolioColor
                                                  : ImGui::GetStyleColorVec4(child ? ImGuiCol_TextDisabled : ImGuiCol_Text));
      ImGui::SameLine(0.f, 0.f);
    }
    ImGui::Dummy(ImVec2(std::max(0.f, x1 - ImGui::GetCursorScreenPos().x), ImGui::GetTextLineHeight()));
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      expr_tip(r, kind);
  };
  const HS *h = hold_of(r, hold);
  switch (c) {
  case kColType: // 子行 / 文件解析前就坏了的行只显示
    return r.tmpl.empty() ? ImGui::TextDisabled("%s", base::kNa) : ImGui::TextDisabled("%s", factor::stat::ret_name(r.ret));
  case kColNameEn: // 子行: 权重的档
    return named(kind == RowKind::Child ? "  #" + hold_name(static_cast<rule::HoldId>(r.hold_src)) : r.name_en);
  case kColNameCn:
    return named(kind == RowKind::Child ? std::string() : r.name_cn);
  case kColHoldSrc:
    if (r.hold_src < 0)
      return ImGui::TextDisabled("%s", base::kNa);
    return ImGui::TextColored(kit::status_color(r.hold_src == hold ? state::TaskStatus::Kind::Ready : state::TaskStatus::Kind::Error), "%s", hold_name(static_cast<rule::HoldId>(r.hold_src)).c_str());
  case kColFrame:
    return ok ? ImGui::TextUnformatted(factor::stat::frame_name(r.frame)) : ImGui::TextDisabled("%s", base::kNa);
  case kColPeriod: {
    if (!r.has_stat)
      return ImGui::TextDisabled("%s", base::kNa);
    const std::string s = period_text(r.scope.start_date, r.scope.end_date);
    if (years_match(r, ctx))
      return ImGui::TextUnformatted(s.c_str());
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "%s", s.c_str());
    if (ImGui::IsItemHovered())
      kit::tip("统计按%s算, 当前评估期是%s: 照常可用, 重跑即换成当前年数", years_text(r.scope.years).c_str(), years_text(ctx.years).c_str());
    return;
  }
  case kColStatus:
    return status_cell(r, ctx);
  case kColCover:
    return cover_cell(h, r);
  case kColHoldCmp:
    return hold_cmp_cell(r, ctx);
  case kColLayers:
    return layers_cell(h, hold);
  case kColBuffer:
    return buf_cell(r, h, hold, ctx);
  case kColIcPdf:
    return mini_pdf_cell(r.has_stat ? r.find_ic_pdf(hold) : nullptr, ("rIC 分布 (" + hold_name(hold) + ", 峰值归一)").c_str(), true);
  case kColTod:
    return tod_cell(r, h, hold, ctx);
  case kColAlphaPdf:
    return mini_pdf_cell(r.has_stat ? &r.alpha_pdf : nullptr, "alpha 分布 (截尾, 峰值归一)", false);
  default:
    assert(false && "数值列不在这里画");
  }
}

} // namespace

bool filter_field_ok(std::string_view field) { return filter_field(field) != nullptr; }

void sync_factors(app::FactorsService &service, FactorView &v, const TabFactorsState &ui, const FactorsUIContext &ctx) {
  const rule::Holds &hl = ctx.ft->y.holds;
  const bool busy = service.busy();
  if (!(v.scope == ctx.dir)) {
    v.scope = ctx.dir;
    v.epoch = ~0ull;
    v.defaulted = false;
    v.anchor.clear();
    v.picked.clear();
    v.hold_idx = hl.n ? hl.at(rule::kHoldT1) : 0;
    assert(v.hold_idx >= 0 && "T+1 各层皆落");
  }
  if (const uint64_t ep = service.epoch.load(std::memory_order_acquire); ep != v.epoch) {
    std::lock_guard<std::mutex> lock(service.mutex);
    v.epoch = ep;
    v.rows = service.rows;
    v.dir = service.cur.scope.dir;
  }
  v.hold_idx = std::clamp(v.hold_idx, 0, std::max(0, hl.n - 1));
  if (!v.defaulted && !busy && v.dir == ctx.dir) {
    const rule::HoldId hold = v.hold(*ctx.ft);
    const FactorRow *first = nullptr, *top = nullptr;
    for (const FactorRow &r : v.rows) {
      if (!inspectable(r))
        continue;
      first = first ? first : &r;
      if (const HS *h = hold_of(r, hold); h && h->n >= 3 && (!top || h->ric.mean > hold_of(*top, hold)->ric.mean))
        top = &r;
    }
    if (const FactorRow *p = top ? top : first; p && v.anchor.empty())
      v.anchor = p->key;
    v.defaulted = true;
  }
  if (!busy) {
    const auto gone = [&](const std::string &k) { return !v.find(k); };
    std::erase_if(v.picked, gone);
    if (!v.anchor.empty() && gone(v.anchor))
      v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
  }
  if (v.anchor.empty())
    v.picked.clear();
  else if (!contains(v.picked, v.anchor))
    v.picked = {v.anchor};
  build_order(v, ui, ctx);
}

std::optional<app::FactorsSpec> render_tab_factors(app::FactorsService &service, FactorView &v, TabFactorsState &ui, int &backend, app::PortfolioState &pui, const FactorsUIContext &ctx) {
  std::optional<app::FactorsSpec> act;
  const bool busy = service.busy(); // 有请求在跑: 它要写因子文件, 改文件 / 发新请求都让路
  const FeatureTable &ft = *ctx.ft;
  const std::vector<FactorRow> &rows = v.rows;
  const bool gpu_ok = factor::gpu::available();
  if (!gpu_ok)
    backend = 0;
  else if (backend < 0)
    backend = 1; // 有 GPU 默认 GPU
  const rule::HoldId cur_hold = v.hold(ft);

  // ==========================================================================
  // 1. 作用域 + 后端 / Hold + 停止 / 重扫 + 状态 / 开清仓规则 / 三组批量 (Run / Search / 删除); 右侧 组合两小框 (TabLines)
  // ==========================================================================
  ImGui::BeginGroup();
  ImGui::TextColored(kit::theme::kAcc, "1. 范围");
  ImGui::SameLine();
  ImGui::Text("%s  级别 %s", ctx.pool.c_str(), factor_level(ctx.lv).name);
  // 作用域 = 池 × 因子层 (所用特征的最细层; 叶写全名 档.层.列); 评估期按因子定 = 所用特征库落盘日交集; 门控 / 标签在因子池的 Bar 库 (截面 = 该库 cs_valid)
  if (ImGui::IsItemHovered()) {
    if (ctx.live())
      kit::tip("本池各组合 (策略) 用到的权重 (名字 = <层>/<基>), 各按其层提频到 1 分钟网格逐分钟评:\n"
               "• 因子行末全部叶取该行原值 (与原层同值), 其间本层 K 线 / 量额叶取末一根因子行的滑窗, 其余叶持有前值\n"
               "• 门控 / 标签 / 成本按分钟 (逐分钟建仓; 日内 rIC = 逐分钟, 择时可落到任一分钟)\n"
               "• 可提频: min / 15min / day (行等长); 重扫按组合现建, Run 的结果只在本页 (不落盘)");
    else
      kit::tip("因子目录 %s", ctx.dir.dir().c_str());
  }
  ImGui::SameLine();
  ImGui::TextDisabled("|");
  ImGui::SameLine();
  ImGui::TextDisabled("Backend");
  ImGui::SameLine(0.f, 4.f);
  ImGui::SetNextItemWidth(kit::em(4.5f));
  {
    const char *items[] = {"CPU", "GPU"};
    if (ImGui::BeginCombo("##backend", items[backend])) {
      if (ImGui::Selectable("CPU", backend == 0))
        backend = 0;
      ImGui::BeginDisabled(!gpu_ok);
      if (ImGui::Selectable("GPU", backend == 1))
        backend = 1;
      ImGui::EndDisabled();
      ImGui::EndCombo();
    }
  }
  // 两端同走一张共享 DAG (跨因子公共子式只算一次). CPU: 每节点切满所有核 (CS / Point / Expand 按 t, Roll / Ema 按资产列块), 与单线程逐位一致;
  // GPU: 输入上传一次, 中间量常驻显存, Stat 走常驻会话
  if (ImGui::IsItemHovered()) {
    const char *g = factor::gpu::device_name();
    kit::tip("评估后端 (结果一致, 只差速度)\n"
             "• GPU: %s",
             g ? g : "不可用 (无 CUDA 设备或未用 -DGPU_BACKEND=CUDA 编译)");
  }
  hold_help(ft, cur_hold);
  ImGui::SameLine(0.f, 4.f);
  hold_cycler(v.hold_idx, ft); // Hold .. Status 单独一行, 开 / 清仓写在其下一行
  ImGui::SameLine();

  std::string msg, step, step_file;
  size_t step_i = 0, step_n = 0;
  {
    std::lock_guard<std::mutex> lock(service.mutex);
    msg = service.msg;
    step = service.step, step_file = service.step_file, step_i = service.step_i, step_n = service.step_n;
  }
  const int broken = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return !r.error.empty(); }));
  // 批量对象 (按文件去重, 恒按表的显示序): 选中行所在文件 (两段都算) / 过了过滤的全部文件 → 可 Run (有有效权重) / 可 Search (模板解析过) 的
  std::vector<std::string> picked_files, pick_files, all_files;
  for (const std::string &k : v.picked)
    if (const FactorRow *r = v.find(k))
      picked_files.push_back(r->file);
  for (const Shown &s : v.order) { // 多权重因子可两段各一份: 按首次出现
    const std::string &f = rows[static_cast<size_t>(s.idx)].file;
    if (contains(picked_files, f) && !contains(pick_files, f))
      pick_files.push_back(f);
    if (!s.out && !contains(all_files, f))
      all_files.push_back(f);
  }
  int n_files = 0; // 全部因子数 (rows 同文件连续); all_files = 过了过滤的
  for (size_t i = 0; i < rows.size(); ++i)
    n_files += i == 0 || rows[i].file != rows[i - 1].file;
  const auto files_with = [&](const std::vector<std::string> &fs, bool (*pred)(const FactorRow &)) {
    std::vector<std::string> out;
    for (const std::string &f : fs)
      if (std::any_of(rows.begin(), rows.end(), [&](const FactorRow &r) { return r.file == f && pred(r); }))
        out.push_back(f);
    return out;
  };
  const std::vector<std::string> run_pick = files_with(pick_files, inspectable), run_all = files_with(all_files, inspectable);
  const std::vector<std::string> search_pick = files_with(pick_files, searchable), search_all = files_with(all_files, searchable);
  // Search 所搜的档 = 本层全部标签档 (标签组序; 同 Hold (?) 卡片矩阵的本层行)
  std::string holds_desc;
  for (int li = 0; li < ft.y.holds.n; ++li)
    holds_desc += (holds_desc.empty() ? "" : " ") + hold_name(ft.y.holds.k[li]);
  // 文件 → 作业表 (search = 按拖动条的力度 Search 本层全部档后 Run ⇄ 只 Run)
  const auto jobs = [&](const std::vector<std::string> &fs, bool search) {
    app::FactorsSpec s;
    for (const std::string &f : fs)
      s.jobs.push_back({.file = f, .pts = search ? ui.search_pts : 0});
    return s;
  };
  // 批量对象的说法: 一个 → 文件名, 多个 → 个数
  const auto picked_text = [](const std::vector<std::string> &fs) { return fs.size() == 1 ? fs.front() : "选中的 " + std::to_string(fs.size()) + " 个因子"; };
  const bool can_eval = !busy && ctx.axis_ready && ft.y.holds.n > 0; // 可发评估作业

  ImGui::BeginDisabled(!busy);
  if (kit::tone("停止", kit::theme::kBad, kit::btn_size()))
    service.request_cancel();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("取消整个请求 (已写回的文件保留)");
  ImGui::SameLine();
  ImGui::BeginDisabled(busy);
  if (ImGui::Button("重扫", kit::btn_size()))
    act = app::FactorsSpec{};
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered())
    kit::tip(ctx.live() ? "按各组合的条目重建 (不评估)" : "重新读取目录 (不评估)");

  // 状态 (接在重扫后) = 一排定宽格 (字截到格宽补 …, 余下补空; 悬停看全文): 整排恒宽, 右侧组合框不被顶动.
  // 不常变的在前 (BROKEN 数 / 有消息的 !), 常变的在后 (阶段或在做的一步 / 哪个因子), 进度最末 (第 i / 共 n 个 + 本单位块进度 %)
  {
    const auto slot = [](float em, const ImVec4 &c, const std::string &text) {
      ImGui::SameLine();
      const float w = ImGui::GetFontSize() * em, x0 = ImGui::GetCursorPosX();
      clipped_text(text, w, c);
      const bool hover = ImGui::IsItemHovered();
      ImGui::SameLine(0.f, 0.f);
      ImGui::Dummy(ImVec2(std::max(0.f, x0 + w - ImGui::GetCursorPosX()), 0.f));
      return hover;
    };
    const base::Phase ph = service.phase.load(std::memory_order_acquire);
    const bool doing = service.busy() && !step.empty();
    // 进度 (紧凑, 层名在悬停): 文件 i/n · [组] · 定参 | 趟 · 块 · [读盘 / 森林] · 装 / 评 %; 没有的层不出, 组 / 读盘 / 森林只一个时不出 (每个 % 转完前恒有一层进位)
    struct ProgressLine { // 悬停一行: 层名 · 值 · 含义
      const char *name;
      std::string val;
      const char *desc;
    };
    std::string progress;
    std::vector<ProgressLine> progress_tip;
    if (doing && step_n) {
      const auto level = [&](const char *name, size_t i, size_t n, const char *desc) {
        progress += (progress.empty() ? "" : " ") + std::to_string(i) + "/" + std::to_string(n);
        progress_tip.push_back({name, std::to_string(i) + " / " + std::to_string(n), desc});
      };
      level("文件", step_i, step_n, "第几个文件作业");
      struct Lv {
        base::ProgressLevel l;
        const char *name, *desc;
        uint32_t min; // 计数 > min 才出 (组 / 读盘 / 森林只一个时不出)
      };
      for (const Lv &x : {Lv{base::ProgressLevel::Group, "组", "落持有期后模板相同的一组持有期", 1}, Lv{base::ProgressLevel::Prep, "定参", "首块上定自由参数区间 (有效数 + 各阈值槽分位表)", 0},
                          Lv{base::ProgressLevel::Pass, "趟", "一批候选走完评估期", 0}, Lv{base::ProgressLevel::Chunk, "块", "评估期分块, 每趟从头走一遍", 0},
                          Lv{base::ProgressLevel::Read, "读盘", "块内标签侧 / 特征侧各读一趟", 1}, Lv{base::ProgressLevel::Forest, "森林", "块内逐张评估的候选批", 1}})
        if (const auto [i, n] = service.at(x.l); n > x.min)
          level(x.name, i, n, x.desc);
      if (const size_t total = service.total.load(std::memory_order_relaxed); total > 0) {
        const bool load = ph == base::Phase::Loading;
        const size_t pct = 100 * service.done.load(std::memory_order_relaxed) / total;
        progress += std::string(" ") + (load ? "装" : "评") + std::to_string(pct) + "%";
        progress_tip.push_back({load ? "装载" : "评估", std::to_string(pct) + "%", load ? "块内本趟读盘的进度" : "块内本张森林的进度"});
      }
    }
    slot(4.5f, kit::status_color(broken ? state::TaskStatus::Kind::Warn : state::TaskStatus::Kind::Ready), std::to_string(broken) + " BROKEN");
    if (slot(0.5f, kit::status_color(state::TaskStatus::Kind::Warn), msg.empty() ? std::string() : "!") && !msg.empty())
      kit::tip("%s", msg.c_str());
    slot(5.f, kit::status_color(state::phase_kind(ph)), doing ? step : std::string(phase_name(ph)));
    if (slot(8.f, kit::status_color(state::TaskStatus::Kind::Busy), step_file) && !step_file.empty())
      kit::tip("%s %s", step.c_str(), step_file.c_str());
    if (slot(10.f, ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), progress) && !progress_tip.empty()) { // 一层一行, 三列对齐: • 层名 | 值 | 含义
      ImGui::BeginTooltip();
      if (ImGui::BeginTable("##prog_tip", 3, ImGuiTableFlags_SizingFixedFit)) {
        for (const ProgressLine &x : progress_tip) {
          ImGui::TableNextRow();
          ImGui::TableNextColumn();
          ImGui::Text("• %s", x.name);
          ImGui::TableNextColumn();
          ImGui::TextUnformatted(x.val.c_str());
          ImGui::TableNextColumn();
          ImGui::TextDisabled("%s", x.desc);
        }
        ImGui::EndTable();
      }
      ImGui::EndTooltip();
    }
  }
  if (ft.y.holds.n > 0)
    hold_pts_line(hold_pts(cur_hold, ft.lv));

  // ---- 三组批量, 一组一对, 都是因子级 (整个文件的全部档, 与当前 Hold 无关): <动作>选中 = 选中行所在文件 ⇄ <动作>全部 = 过了过滤的全部文件 (暗灰段不算);
  //      一对只差对象; 都按表的显示序; 六钮同宽 ----
  //   Run    读特征库 → 共享 DAG eval → Stat, 结果回写各权重文件 holds[档].stat
  //   Search 逐个搜模板的全部参数 × 本层全部标签档 (stat/Roll.hpp: 目标 = 中位窗 mono, 不看成本 / 多空, 方向随它的号;
  //          现权重 + n_init(P, 力度) 个低差异点一趟评完, 各档最高的一个写成该档权重, 同分留现权重); 力度 = 拖动条; 每个文件搜完即只 Run 它
  //   删除   删因子基 (连同各池权重), 弹窗确认; 红钮
  {
    const float bw = ImGui::CalcTextSize("Search 全部").x + 2.f * ImGui::GetStyle().FramePadding.x;
    const auto btn = [&](const char *label, bool enabled, bool danger = false) {
      ImGui::BeginDisabled(!enabled);
      const bool hit = danger ? kit::tone(label, kit::theme::kBad, ImVec2(bw, 0)) : ImGui::Button(label, ImVec2(bw, 0));
      ImGui::EndDisabled();
      return hit;
    };
    const auto hovered = [] { return ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled); };
    // 选中的提示: 不可用的原因, 否则 head + 对象 + tail
    const auto pick_tip = [&](const std::vector<std::string> &ok, const char *none, const char *head, const char *tail) {
      if (!ctx.axis_ready)
        kit::tip("资产轴未就绪: 先在 Database 页扫描");
      else if (pick_files.empty())
        kit::tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
      else if (ok.empty())
        kit::tip("%s %s", picked_text(pick_files).c_str(), none);
      else
        kit::tip("%s%s%s", head, picked_text(ok).c_str(), tail);
    };
    const char *land = ctx.live() ? "结果只在本页 (不落盘)" : "结果写回文件";
    if (btn("Run 选中", can_eval && !run_pick.empty()))
      act = jobs(run_pick, false);
    if (hovered())
      pick_tip(run_pick, "无可评权重 (BROKEN / 未搜索)", "评估 ", (std::string(" (全部持有期), ") + land).c_str());
    ImGui::SameLine(0.f, 2.f);
    if (btn("Run 全部", can_eval && !run_all.empty()))
      act = jobs(run_all, false);
    if (hovered())
      kit::tip("评估过了过滤的全部因子 (%d 个, 按表序; 未搜索的跳过), %s", static_cast<int>(run_all.size()), land);
    if (!ctx.live()) { // live 档无因子文件: 不搜 / 不删
      ImGui::SameLine();
      ImGui::SetNextItemWidth(bw);
      ImGui::SliderInt("##search_pts", &ui.search_pts, factor::search::kInitMin, factor::search::kInitMax, "力度 %d", ImGuiSliderFlags_Logarithmic | ImGuiSliderFlags_AlwaysClamp);
      if (ImGui::IsItemHovered())
        kit::tip("Search 力度 = 每个自由参数的采样点数 (缺省 %d; 对数刻度, Ctrl+点击可键入)\n"
                 "• 一个模板评 力度 × (1 + log2 参数数) 个点, 外加各档现权重; 用时大致与点数成正比\n"
                 "• 同一模板力度大的点集包含力度小的; 同分留现权重, 重搜不退: 先低力度扫全表, 再对好的勾选后调高力度细搜",
                 factor::search::kInit);
      ImGui::SameLine(0.f, 2.f);
      if (btn("Search 选中", can_eval && !search_pick.empty()))
        act = jobs(search_pick, true);
      if (hovered())
        pick_tip(search_pick, "BROKEN, 不能搜", "逐个搜 ", (" × 本层全部持有期 (" + holds_desc + ") 的全部参数 (力度 " + std::to_string(ui.search_pts) + "); 每个搜完立刻只 Run 它").c_str());
      ImGui::SameLine(0.f, 2.f);
      if (btn("Search 全部", can_eval && !search_all.empty()))
        act = jobs(search_all, true);
      if (hovered())
        kit::tip("逐个搜过了过滤的全部模板 (%d 个, 按表序) × 本层全部持有期 (%s, 各档同一组候选一趟评完), 力度 %d; 每个搜完立刻只 Run 它\n"
                 "• 目标 = 中位 %s: 滚动窗 (评估期 / %d) %s 的中位, 不看成本; 方向随它的号 (负 = 权重前导 -)",
                 static_cast<int>(search_all.size()), holds_desc.c_str(), ui.search_pts, factor::stat::kTargetName, factor::stat::kRollParts, factor::stat::kTargetName);

      ImGui::SameLine();
      if (btn("删除选中", !busy && !pick_files.empty(), true)) {
        ui.del_files = pick_files;
        ui.popup = Popup::Delete;
      }
      if (hovered()) {
        if (pick_files.empty())
          kit::tip("先在表格里点一行 (Ctrl 多选 / Shift 片选)");
        else
          kit::tip("删除 %s (连同各池权重), 弹窗确认", picked_text(pick_files).c_str());
      }
      ImGui::SameLine(0.f, 2.f);
      if (btn("删除全部", !busy && !all_files.empty(), true)) {
        ui.del_files = all_files;
        ui.popup = Popup::Delete;
      }
      if (hovered())
        kit::tip("删除过了过滤的全部因子 (%d 个; 连同各池权重), 弹窗确认", static_cast<int>(all_files.size()));
    }
  }
  ImGui::EndGroup();
  if (!ctx.live()) { // 组合两小框 (live 档的行本就来自组合)
    ImGui::SameLine();
    const float pad = ImGui::GetContentRegionAvail().x - alpha::gui::portfolio_box_w(0) - alpha::gui::portfolio_box_w(1) - ImGui::GetStyle().ItemSpacing.x;
    if (pad > 0.0f)
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + pad);
    // 加入组合连同该权重在 Hold 下缓冲热力图的最优格 (实盘调仓的进 / 出线; 同 buf~ 列)
    const FactorRow *row = v.find(v.anchor);
    BufAt best;
    if (BufGrid g; row) {
      if (const HS *h = hold_of(*row, cur_hold); h && buf_grid(*row, *h, ctx.fee, ctx.amount, g))
        best = buf_best(g);
    }
    // 点了组合条目 → 表里只选该权重 (本池本层才有) 并滚到它
    if (const int pick = alpha::gui::render_portfolio_boxes(pui, row, ctx.pool, ctx.lv, cur_hold, best.r, best.n, ctx.fee, ctx.amount); pick >= 0) {
      const engine::PortfolioEntry &e = pui.entries[static_cast<size_t>(pick)];
      const auto r = std::ranges::find_if(rows, [&](const FactorRow &x) { return e.pool == ctx.pool && e.lv == ctx.lv && x.file == e.file && x.expr == e.expr; });
      if (r != rows.end()) {
        v.anchor = r->key;
        v.picked = {r->key};
        ui.scroll_anchor = true;
      }
    }
  }

  ImGui::Separator();

  // ==========================================================================
  // 2. 因子编辑器 (浮动窗口; 表头行的 编辑器 开关, 关了即清空): 源串手写 → 每帧解析 (规范串 / 口径 / 是否模板) → 着色树卡片
  //    添加模式: Add 新文件 (名 / 规范串查重, 重了弹窗不加); 编辑模式 (双击行 / 右键 编辑): Save 覆盖 (弹窗确认) / 删除 (弹窗确认)
  // ==========================================================================
  // 编辑中文件的首行 (模板 / 名字 / note 文件级, 任一行都一样); 重扫完没了 (外部删了) → 自动回添加模式 (忙时 rows 可能还是旧的, 不判)
  const auto file_it = std::find_if(rows.begin(), rows.end(), [&](const FactorRow &r) { return !ui.edit_file.empty() && r.file == ui.edit_file; });
  const FactorRow *edit_row = file_it == rows.end() ? nullptr : &*file_it;
  if (!edit_row && !busy)
    ui.edit_file.clear();
  // 载入一个因子基 (edit = 进编辑模式, 否则 = 复制为新因子): 模板解析过 → 多行缩进, 否则文件原串
  const auto load = [&](const FactorRow &r, bool edit) {
    const std::string e = !r.tmpl.empty() ? expr_pretty(r.tmpl) : r.expr_raw;
    assert(e.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
    std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", e.c_str());
    std::snprintf(ui.name_buf, sizeof(ui.name_buf), "%s%s", r.name_en.c_str(), edit ? "" : "_copy");
    std::snprintf(ui.name_cn_buf, sizeof(ui.name_cn_buf), "%s", r.name_cn.c_str());
    std::snprintf(ui.note_buf, sizeof(ui.note_buf), "%s", r.note.c_str());
    ui.edit_file = edit ? r.file : std::string();
    ui.sel_a = ui.sel_b = static_cast<int>(e.size());
    ui.editor_open = true;
    ui.add_msg.clear();
  };
  const auto clear_inputs = [&] {
    ui.expr_buf[0] = ui.name_buf[0] = ui.name_cn_buf[0] = ui.note_buf[0] = '\0';
    ui.sel_a = ui.sel_b = 0;
  };
  std::string err, canon;
  factor::stat::Frame frame = factor::stat::Frame::Cs;
  bool is_tmpl = false; // 有自由参数 (Add / Save 后是"未搜索", 要 Search)
  const std::string_view src(ui.expr_buf);
  const bool blank = std::all_of(src.begin(), src.end(), fx::detail::is_ws);
  if (fx::Expr e; !blank && fx::parse(src, ft.lookup(), ft.seg, e, err) && fx::tmpl_ok(e, err) && ft.check_grid(e, err) && fx::root_frame(e, ft.seg, frame, err)) {
    canon = e.canon;
    is_tmpl = e.is_template();
  }

  if (ctx.live()) // live 档无因子基可编辑
    ui.editor_open = false;
  if (ui.editor_open) {
    const float em = ImGui::GetFontSize();
    ImGui::SetNextWindowSize(ImVec2(em * 52, em * 36), ImGuiCond_FirstUseEver);
    if (ImGui::Begin("因子编辑###factor_editor", &ui.editor_open)) {
      // 两个名字: 非空且不合法 → 红字 (InputText 会改 buf, push/pop 必须用同一个判断结果)
      const auto name_input = [](const char *id, const char *hint, char *buf, size_t size, bool (*valid)(std::string_view), float width, ImGuiInputTextFlags flags) {
        const bool red = buf[0] != '\0' && !valid(buf);
        if (red)
          ImGui::PushStyleColor(ImGuiCol_Text, kit::status_color(state::TaskStatus::Kind::Error));
        ImGui::SetNextItemWidth(width);
        ImGui::InputTextWithHint(id, hint, buf, size, flags);
        if (red)
          ImGui::PopStyleColor();
      };
      name_input("##name", "name_en (必填, 文件名)", ui.name_buf, sizeof(ui.name_buf), valid_factor_name, em * 12, ImGuiInputTextFlags_CharsNoBlank);
      if (ImGui::IsItemHovered())
        kit::tip("文件名: 仅 [A-Za-z0-9_], ≤63 字符");
      ImGui::SameLine();
      name_input("##name_cn", "name_cn (必填)", ui.name_cn_buf, sizeof(ui.name_cn_buf), valid_factor_name_cn, em * 9, ImGuiInputTextFlags_None);
      if (ImGui::IsItemHovered())
        kit::tip("中文名: 汉字 / ASCII 字母数字 / #, 1..10 字");
      ImGui::SameLine();
      ImGui::SetNextItemWidth(-FLT_MIN);
      ImGui::InputTextWithHint("##note", "note (可选: 一句话说明, 落文件 note 键)", ui.note_buf, sizeof(ui.note_buf));

      ImGui::AlignTextToFramePadding();
      ImGui::TextDisabled("表达式");
      if (ImGui::IsItemHovered())
        kit::tip("前缀函数式, 空白随意 (可换行缩进, Tab 输入缩进)\n"
                 "• 根须是归一算子: CsRank / CsNormRank / CsZ (截面) 或 TsRankRoll (时序)\n"
                 "• 特征写全名 档.层.列; 参数在序列元之后: d=30, k=0.1, h=t1, w=[1, -0.5]\n"
                 "• 参数一律写裸键 d / k / k2 / w, 全部交给 Search (例外: TS 根的 d / h / TsConst 的 k 写数字); d:名 = 同名各处同一个搜索维\n"
                 "• 同一写法出现多处须复用: $名 = 子式; … ; 根式 (先定义后引用, 名引用 ≥ 2 处; 各处的裸键各自搜, 要同值写 键:名)\n"
                 "• 算子至多 %d 个 (复用的只计一次)\n"
                 "• 改已有因子基的模板会丢掉它在各池的权重",
                 factor::kMaxOps);
      ImGui::SameLine();
      if (ImGui::Button("插入 ▾"))
        ImGui::OpenPopup("##insert");
      if (ImGui::IsItemHovered())
        kit::tip("选算子 / 特征插到光标处; 有选区时算子包住选区 (选区成为第一元)\n算子带齐元位与参数 (裸键 = 自由参数)");
      ImGui::SetNextWindowSizeConstraints(ImVec2(em * 20, 0.f), ImVec2(std::numeric_limits<float>::max(), em * 24));
      if (ImGui::BeginPopup("##insert")) {
        insert_picker(ui, ft);
        ImGui::EndPopup();
      }
      ImGui::SameLine();
      ImGui::BeginDisabled(canon.empty());
      if (ImGui::Button("整理")) {
        const std::string pretty = expr_pretty(canon);
        assert(pretty.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
        std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", pretty.c_str());
        ui.sel_a = ui.sel_b = static_cast<int>(pretty.size());
      }
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
        kit::tip("按结构换行缩进 (解析通过才可用; 载入已有因子时同样排好)");
      ImGui::SameLine();
      if (ImGui::Button("新因子")) {
        clear_inputs();
        ui.edit_file.clear();
        ui.add_msg.clear();
      }
      if (ImGui::IsItemHovered())
        kit::tip("清空, 写一个新因子基 (编辑已有的: 双击表格行 / 右键)");
      if (ui.set_cursor >= 0) // 插入后回到文本框, 光标落在插入处 (expr_input_cb)
        ImGui::SetKeyboardFocusHere();
      ImGui::InputTextMultiline("##expr", ui.expr_buf, sizeof(ui.expr_buf), ImVec2(-FLT_MIN, ImGui::GetTextLineHeight() * 10),
                                ImGuiInputTextFlags_AllowTabInput | ImGuiInputTextFlags_WordWrap | ImGuiInputTextFlags_CallbackAlways, expr_input_cb, &ui);
      if (blank) {
        ImGui::TextDisabled("(空) 例: CsRank(TsMeanRoll(bar.1d.amount_day, d))");
      } else if (!err.empty()) {
        ImGui::PushTextWrapPos(0.f);
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "%s", err.c_str());
        ImGui::PopTextWrapPos();
      } else {
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Ready), "ok");
        ImGui::SameLine();
        ImGui::TextDisabled("[%s%s]", factor::stat::frame_name(frame), is_tmpl ? ", 模板" : "");
        if (ImGui::IsItemHovered())
          kit::tip("%s%s", frame == factor::stat::Frame::Cs ? "截面口径: 每期截面排序分 20 组" : "时序口径: 按自身时序分位分 20 组",
                   is_tmpl ? "\n模板含自由参数: 写入后先 Search" : "");
      }
      kit::begin_panel("##card", kit::Tone::Mid, ImVec2(0.f, -ImGui::GetFrameHeightWithSpacing()), ImGuiWindowFlags_HorizontalScrollbar);
      if (!canon.empty())
        expr_card(canon, true);
      else
        ImGui::TextDisabled("解析通过后这里显示着色树 (悬停算子 / 参数 / 编号看说明)");
      kit::end_panel();

      const std::string new_file = std::string(ui.name_buf) + ".json";
      // 查重: 同名文件 / 同模板规范串的另一文件 (编辑模式下排除自己); 冲突 → Refuse 弹窗, 返回 true
      const auto refused = [&] {
        for (const FactorRow &r : rows) {
          if (edit_row && r.file == edit_row->file)
            continue;
          if (r.file == new_file || (!r.tmpl.empty() && r.tmpl == canon)) {
            ui.popup = Popup::Refuse;
            ui.popup_msg = r.file == new_file ? "已存在同名文件 " + r.file : "与 " + r.file + " 同一模板规范串:\n" + canon;
            return true;
          }
        }
        return false;
      };
      ImGui::BeginDisabled(busy || canon.empty() || !valid_factor_name(ui.name_buf) || !valid_factor_name_cn(ui.name_cn_buf));
      if (edit_row) {
        if (kit::primary("保存", kit::btn_size()) && !refused()) {
          // 确认弹窗正文: 列出改动
          std::string &msg = ui.popup_msg;
          msg.clear();
          if (edit_row->tmpl.empty() || edit_row->tmpl != canon)
            msg += "expr: " + (!edit_row->tmpl.empty() ? edit_row->tmpl : edit_row->expr_raw) + "\n   → " + canon + "\n   (各池的权重 / stat 会被丢掉)" + "\n";
          if (edit_row->file != new_file)
            msg += "name_en: " + edit_row->name_en + " → " + ui.name_buf + "\n";
          if (edit_row->name_cn != ui.name_cn_buf)
            msg += "name_cn: " + edit_row->name_cn + " → " + ui.name_cn_buf + "\n";
          if (edit_row->note != ui.note_buf)
            msg += "note: " + edit_row->note + "\n   → " + ui.note_buf + "\n";
          if (msg.empty())
            ui.add_msg = "没有改动";
          else
            ui.popup = Popup::Save;
        }
      } else if (kit::primary("添加", kit::btn_size()) && !refused()) {
        std::string add_err;
        const std::string file = add_factor_file(ctx.dir, ft, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, add_err);
        if (file.empty()) { // 查重已过仍失败 = 目录被外部改了 (agent 加文件), 重扫即可
          ui.popup = Popup::Refuse;
          ui.popup_msg = add_err + " (目录有外部改动, 已重扫)";
        } else {
          ui.add_msg = "已加 " + file;
          clear_inputs();
        }
        act = app::FactorsSpec{};
      }
      ImGui::EndDisabled();
      if (edit_row) {
        ImGui::SameLine();
        ImGui::BeginDisabled(busy);
        if (kit::tone("删除", kit::theme::kBad, kit::btn_size())) {
          ui.del_files = {ui.edit_file};
          ui.popup = Popup::Delete;
        }
        ImGui::EndDisabled();
      }
      if (!ui.add_msg.empty()) {
        ImGui::SameLine();
        ImGui::TextDisabled("%s", ui.add_msg.c_str());
      }
    }
    ImGui::End();
  }
  if (!ui.editor_open) { // 编辑器不留内容: 关了即清空
    clear_inputs();
    ui.edit_file.clear();
    ui.add_msg.clear();
  }

  // ==========================================================================
  // 3. 表 (显示序 = v.order, sync_factors 已按上帧的排序 / 展开排好; 本帧点了排序当帧重排)
  // ==========================================================================
  const int n_weights = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return r.hold_src >= 0; }));
  ImGui::AlignTextToFramePadding(); // 同行有过滤的下拉 / 输入框
  ImGui::TextColored(kit::theme::kAcc, "3. 因子");
  ImGui::SameLine();
  ImGui::Text("%d 因子 / %d 权重 (%d BROKEN)", n_files, n_weights, broken);
  if (ImGui::IsItemHovered())
    kit::tip("一行一权重; 多权重因子折成一行 (= 在自身 *h 下最好的权重), ▸ 展开\n"
             "• 点行选中 → 选中批量 / Inspect 的对象; Ctrl 点 = 多选, Shift 点 = 片选\n"
             "%s"
             "• cover%% 后的 … 按钮看全部持有期; Stat 列字色 = 本页截面最差红 → 最好绿",
             ctx.live() ? "• live: 一行 = 组合里的一条权重 (*h = 组合用的持有期), 悬停名字 = 表达式卡片\n"
                        : "• 双击行 = 编辑该因子基; 右键 = 编辑 / 复制为新因子 / 删除\n"
                          "• 悬停名字 = 表达式卡片; 名字紫 = 在当前组合里 (父行 = 有权重在)\n");
  if (!ctx.live()) {
    ImGui::SameLine();
    if (ImGui::SmallButton(ui.editor_open ? "关编辑器" : "编辑器"))
      ui.editor_open = !ui.editor_open;
    if (ImGui::IsItemHovered())
      kit::tip("因子编辑器 (浮动窗口; 关了即清空): 写新因子基; 编辑已有的 = 双击表格行 / 右键");
  }

  // ---- 过滤 (同一行): [字段 ▾] [≥ / ≤] [值] [+] 气泡… (点气泡 = 删; 改了当帧重排, 任务落盘) ----
  {
    FactorFilter &d = ui.filter_draft;
    bool changed = false;
    ImGui::SameLine();
    ImGui::TextDisabled("| 过滤");
    if (ImGui::IsItemHovered())
      kit::tip("全部条件都过的权重行在前, 其余暗灰排在后面 (值取当前 Hold, 无值的行不过; 两段各自按排序); 一条一个气泡, 点气泡删掉\n"
               "• 多权重因子: 过的权重和过滤掉的权重各在一段折一行, 展开只列本段的\n"
               "• Run / Search / 删除 全部 只对过了的; 选中 照选中, 不看过滤; 都按表的显示序做");
    ImGui::SameLine();
    ImGui::SetNextItemWidth(kit::em(5.0f));
    if (ImGui::BeginCombo("##filter_field", d.field.c_str())) {
      for (const FilterField &f : kFilterFields) {
        if (ImGui::Selectable(f.name, d.field == f.name))
          d.field = f.name;
        if (ImGui::IsItemHovered())
          kit::tip("%s", filter_desc(f));
      }
      ImGui::EndCombo();
    }
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button(d.ge ? "≥##filter_op" : "≤##filter_op", ImVec2(ImGui::GetFrameHeight(), 0)))
      d.ge = !d.ge;
    ImGui::SameLine(0.f, 2.f);
    ImGui::SetNextItemWidth(kit::em(4.5f));
    ImGui::InputDouble("##filter_v", &d.v, 0.0, 0.0, "%g"); // InputScalar 不收 EnterReturnsTrue: 回车 = 本帧因回车失活
    const bool enter = ImGui::IsItemDeactivated() && (ImGui::IsKeyPressed(ImGuiKey_Enter) || ImGui::IsKeyPressed(ImGuiKey_KeypadEnter));
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button("+##filter_add") || enter) {
      ui.filters.push_back(d);
      changed = true;
    }
    if (ImGui::IsItemHovered())
      kit::tip("加这一条 (值框里回车同)");
    ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, ImGui::GetFrameHeight() * 0.5f);
    ImGui::PushStyleColor(ImGuiCol_Button, kit::theme::fade(kit::theme::kGrab, 0.35f));
    for (size_t i = 0; i < ui.filters.size(); ++i) {
      const FactorFilter &x = ui.filters[i];
      char label[64];
      std::snprintf(label, sizeof(label), "%s %s %g  ×##chip%zu", x.field.c_str(), x.ge ? "≥" : "≤", x.v, i);
      ImGui::SameLine();
      if (ImGui::SmallButton(label)) {
        ui.filters.erase(ui.filters.begin() + static_cast<std::ptrdiff_t>(i));
        changed = true;
        break;
      }
      if (ImGui::IsItemHovered())
        kit::tip("点击删掉这一条");
    }
    ImGui::PopStyleColor();
    ImGui::PopStyleVar();
    if (!ui.filters.empty()) {
      ImGui::SameLine();
      ImGui::TextDisabled("过 %zu / %d 因子", all_files.size(), n_files);
    }
    if (changed) {
      ui.filters_dirty = true;
      build_order(v, ui, ctx);
    }
  }

  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (ImGui::BeginTable("FactorTable", kColN,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY | ImGuiTableFlags_ScrollX |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, 0))) {
    for (const ColInfo &c : kCols) // 列宽不可调, 每帧贴合内容; 默认排序 = mono 降序 (= TabFactorsState 初值)
      ImGui::TableSetupColumn(c.name, ImGuiTableColumnFlags_WidthFixed | (c.sortable ? 0 : ImGuiTableColumnFlags_NoSort) |
                                          (c.id == kColMono ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0));
    ImGui::TableSetupScrollFreeze(0, 1);
    kit::head_row(static_cast<int>(std::size(kCols)), [](int i) {
      const ColInfo &c = kCols[i];
      return kit::Head{c.name, col_tip(c.id).c_str(), c.stat() ? group_bg(metric(c.metric).group) : 0, c.fmt != nullptr};
    });
    if (const kit::SheetSort so = kit::sheet_sort(); so != ui.sort) {
      ui.sort = so;
      build_order(v, ui, ctx);
    }
    const auto is_picked = [&](const std::string &key) { return contains(v.picked, key); };
    // 当前组合里本池本层的权重: 父行看文件, 其余看 (文件, 具体串)
    const auto in_folio = [&](const FactorRow &r, RowKind kind) {
      return std::ranges::any_of(pui.entries, [&](const engine::PortfolioEntry &e) {
        return e.pool == ctx.pool && e.lv == ctx.lv && e.file == r.file && (kind == RowKind::Parent || e.expr == r.expr);
      });
    };
    // Stat 列的本页截面值域: 过了过滤的行在当前 Hold 下的值 (过滤掉的 / ≠scope 的灰行不计); 数值列本帧最宽: 全部显示行 + 表头
    std::array<Spread, kColN> spread;
    std::array<float, kColN> cw{};
    for (const ColInfo &c : kCols)
      if (c.fmt)
        cw[c.id] = ImGui::CalcTextSize(c.name).x;
    for (const Shown &s : v.order) {
      const FactorRow &r = rows[static_cast<size_t>(s.idx)];
      const HS *h = hold_of(r, cur_hold);
      for (const ColInfo &c : kCols)
        if (c.fmt)
          cw[c.id] = std::max(cw[c.id], ImGui::CalcTextSize(num_text(c.id, r, h).s).x);
      if (s.out || !h || !scope_matches(r, ctx))
        continue;
      for (const ColInfo &c : kCols)
        if (c.stat() && has_value(*h, metric(c.metric)))
          spread[c.id].add(metric(c.metric).get(*h, r));
    }

    const int scroll_at = ui.scroll_anchor ? v.at(v.anchor) : -1; // 藏在折叠父行里 → 滚到父行
    ui.scroll_anchor = false;
    for (size_t oi = 0; oi < v.order.size(); ++oi) {
      const auto [idx, kind, out] = v.order[oi];
      const FactorRow &r = rows[static_cast<size_t>(idx)];
      const HS *h = hold_of(r, cur_hold);
      const bool editing = kind != RowKind::Child && ui.edit_file == r.file;
      const bool folio = in_folio(r, kind);
      const bool anchored = v.anchor == r.key;
      // 折叠的父行: 选中的权重藏在里面 → 父行也亮 (点它 = 换成选中代表权重)
      const bool lit = kind == RowKind::Parent ? contains(picked_files, r.file) : is_picked(r.key);
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      if (static_cast<int>(oi) == scroll_at)
        ImGui::SetScrollHereY(0.5f);
      ImGui::PushID(static_cast<int>(oi));
      // 整行可点 (先提交, AllowOverlap 让格内按钮盖在上面): 单击 = 只选本行 (成为锚点 → Inspect 页的对象, Hold 随之切到它搜出来的持有期),
      // 再点唯一选中的行 → 取消; Ctrl = 本行进出 (进 = 成为锚点; 出的是锚点 → 锚点退到最后选的); Shift = 锚点到本行片选, 锚点不动 (同按 Ctrl = 并进已选);
      // 双击 = 编辑该因子基 (选中留在首击的结果); 右键 = 编辑 / 复制为新因子 / 删除
      const ImVec2 cell_pos = ImGui::GetCursorPos();
      if (ImGui::Selectable("##row", lit, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap | ImGuiSelectableFlags_AllowDoubleClick)) {
        const ImGuiIO &io = ImGui::GetIO();
        if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left)) {
          if (!ctx.live())
            load(r, true);
        } else if (const int from = io.KeyShift ? v.at(v.anchor) : -1; from >= 0) {
          if (!io.KeyCtrl)
            v.picked = {v.anchor};
          for (size_t i = std::min(static_cast<size_t>(from), oi); i <= std::max(static_cast<size_t>(from), oi); ++i)
            if (const std::string &k = rows[static_cast<size_t>(v.order[i].idx)].key; !is_picked(k))
              v.picked.push_back(k);
        } else if (io.KeyCtrl) {
          if (const auto it = std::find(v.picked.begin(), v.picked.end(), r.key); it == v.picked.end()) {
            v.picked.push_back(r.key);
            v.anchor = r.key;
          } else {
            v.picked.erase(it);
            if (anchored)
              v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
          }
        } else {
          const bool only = anchored && v.picked.size() == 1;
          v.anchor = only ? std::string{} : r.key;
          v.picked = only ? std::vector<std::string>{} : std::vector<std::string>{r.key};
        }
      }
      if (!ctx.live() && ImGui::BeginPopupContextItem("##row_menu")) {
        ImGui::TextDisabled("%s", r.file.c_str());
        ImGui::Separator();
        if (ImGui::MenuItem("编辑"))
          load(r, true);
        if (ImGui::MenuItem("复制为新因子"))
          load(r, false);
        if (ImGui::MenuItem("删除", nullptr, false, !busy)) {
          ui.del_files = {r.file};
          ui.popup = Popup::Delete;
        }
        ImGui::EndPopup();
      }
      ImGui::SetCursorPos(cell_pos);
      // 整行标灰: 过滤掉的 / 统计不是当前池算的
      const bool stale = out || (r.has_stat && !scope_matches(r, ctx));
      if (stale)
        ImGui::PushStyleVar(ImGuiStyleVar_Alpha, ImGui::GetStyle().Alpha * 0.4f);
      for (int c = 0; c < kColN; ++c) {
        ImGui::TableSetColumnIndex(c);
        if (const ColInfo &ci = kCols[c]; ci.fmt) {
          std::optional<ImVec4> color;
          if (ci.stat()) {
            const Metric &m = metric(ci.metric);
            ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(m.group));
            color = spread[c].color(m, h, r);
          }
          num_cell(num_text(ci.id, r, h), cw[c], color);
          continue;
        }
        if (c == kColNameEn && kind == RowKind::Parent) { // 展开 / 折叠箭头 (多权重文件)
          const auto it = std::find(ui.expanded.begin(), ui.expanded.end(), r.file);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
          if (ImGui::ArrowButton("##exp", it != ui.expanded.end() ? ImGuiDir_Down : ImGuiDir_Right)) {
            if (it != ui.expanded.end())
              ui.expanded.erase(it);
            else
              ui.expanded.push_back(r.file);
          }
          ImGui::PopStyleVar();
          ImGui::SameLine(0, 2);
        }
        if (c == kColType && kind != RowKind::Child && !r.tmpl.empty() && !ctx.live()) { // 收益口径按钮: 点 → 确认弹窗 (EndTable 后开)
          ImGui::BeginDisabled(busy);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
          if (ImGui::SmallButton(factor::stat::ret_name(r.ret))) {
            ui.popup = Popup::Ret;
            ui.ret_file = r.file;
            ui.ret_from = r.ret;
          }
          ImGui::PopStyleVar();
          ImGui::EndDisabled();
          continue;
        }
        fixed_cell(static_cast<Col>(c), r, ctx, editing, folio, kind, cur_hold);
      }
      if (stale)
        ImGui::PopStyleVar();
      ImGui::PopID();
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();

  // ==========================================================================
  // 弹窗: 保存确认 / 删除确认 / 不能加 / 换收益口径确认. 成功 → 重扫
  // ==========================================================================
  if (ui.popup != Popup::None)
    ImGui::OpenPopup(kPopupTitles[static_cast<size_t>(ui.popup)]);
  ui.popup = Popup::None;
  // 弹窗一个: 正文 + [确认] [取消] (不能添加 = 只有 [知道了])
  const auto modal = [](Popup p, auto &&body, const char *ok, bool ok_enabled, auto &&on_ok) {
    if (!ImGui::BeginPopupModal(kPopupTitles[static_cast<size_t>(p)], nullptr, ImGuiWindowFlags_AlwaysAutoResize))
      return;
    body();
    ImGui::BeginDisabled(!ok_enabled);
    if (kit::primary(ok, kit::btn_size())) {
      on_ok();
      ImGui::CloseCurrentPopup();
    }
    ImGui::EndDisabled();
    if (p != Popup::Refuse) {
      ImGui::SameLine();
      if (ImGui::Button("取消", kit::btn_size()))
        ImGui::CloseCurrentPopup();
    }
    ImGui::EndPopup();
  };

  const factor::stat::Ret ret_to = ui.ret_from == factor::stat::Ret::Excess ? factor::stat::Ret::Abs : factor::stat::Ret::Excess;
  modal(
      Popup::Ret,
      [&] {
        ImGui::Text("%s: %s → %s ?", ui.ret_file.c_str(), factor::stat::ret_name(ui.ret_from), factor::stat::ret_name(ret_to));
        ImGui::TextDisabled("清掉各池全部权重 / 搜索结局 / 统计, 本池按%s口径重新 Search (%s) + Run", factor::stat::ret_name(ret_to),
                            ft.y.holds.n == 0 ? "本层无标签, 只换口径" : holds_desc.c_str());
      },
      "切换", !busy,
      [&] {
        set_factor_type(ctx.dir, ui.ret_file, ret_to);
        act = ft.y.holds.n == 0 || !ctx.axis_ready ? app::FactorsSpec{} : jobs({ui.ret_file}, true);
      });
  modal(
      Popup::Save,
      [&] {
        ImGui::Text("覆盖 %s:", ctx.dir.path(ui.edit_file).c_str());
        ImGui::TextUnformatted(ui.popup_msg.c_str());
      },
      "保存", true,
      [&] {
        std::string save_err;
        const std::string file = update_factor_file(ctx.dir, ft, ui.edit_file, ui.name_buf, ui.name_cn_buf, canon, ui.note_buf, save_err);
        if (file.empty()) { // 查重已过仍失败 = 目录被外部改了, 重扫即可
          ui.add_msg = "失败: " + save_err;
        } else {
          ui.add_msg = "已保存 " + file;
          ui.edit_file = file; // 改名后继续编辑新文件
        }
        act = app::FactorsSpec{};
      });
  modal(
      Popup::Delete,
      [&] {
        const std::vector<std::string> &fs = ui.del_files;
        ImGui::Text("删除 %s 下 %zu 个因子 ?", ctx.dir.dir().c_str(), fs.size());
        constexpr size_t kList = 12; // 只列前几个
        for (size_t i = 0; i < std::min(fs.size(), kList); ++i)
          ImGui::BulletText("%s", fs[i].c_str());
        if (fs.size() > kList)
          ImGui::TextDisabled("… 另 %zu 个", fs.size() - kList);
        ImGui::TextDisabled("因子基 (各池共享) 连同各池权重直接删, 不可恢复");
      },
      "删除", !busy,
      [&] {
        for (const std::string &f : ui.del_files)
          delete_factor_file(ctx.dir, f);
        ui.add_msg = "已删 " + std::to_string(ui.del_files.size()) + " 个因子";
        if (contains(ui.del_files, ui.edit_file))
          ui.edit_file.clear();
        act = app::FactorsSpec{};
      });
  modal(
      Popup::Refuse, [&] { ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s", ui.popup_msg.c_str()); }, "知道了", true, [] {});
  return act;
}

} // namespace alpha::gui
