// Alpha → Factors 页: 表 —— 列提示 / 过滤 / 显示序 / 各格的画法
#include "alpha/engine/factors/model/Table.hpp"
#include "alpha/gui/tab/factors/Common.hpp"
#include "alpha/gui/widget/ExprCard.hpp"
#include "imgui_internal.h"
#include "lib/base/text/Format.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/widget/Tip.hpp"

#include "lib/base/text/Str.hpp"
#include "shared/gui/chart/Sparkline.hpp"
#include "shared/gui/chart/TodAxis.hpp"

#include "implot.h"

#include <array>
#include <numeric>

namespace alpha::gui::detail {

// ============================================================================
// 表: 列模型 = 一张 kCols (显示序 = Col 枚举序), Stat 列指向指标表 kMetrics 的一项 (定义 / 着色同一份);
//     数值列 (Stat 列 + time / ops / feats / slots) 表内一律按 kCols::fmt 紧凑定位小数 (卡片仍按指标的全精度), 右对齐到该列本帧最宽 (含表头) → 小数点逐行对齐, 列名同右缘;
//     其余左对齐: 文本 / 标签 (type / 名字 / *h / frm / period / sts; period 左齐 = 年数对齐) / 自身已对齐的复合格 (cover%) / 按钮 / 定宽小图
// ============================================================================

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
kit::SheetKey col_key(Col c, const FactorRow &r, rule::HoldId hold, const FactorViewContext &ctx) {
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
    const MiniTod *t = h ? &h->tod : nullptr;
    const int b = t ? tod_best(*t, h ? h->row : -1, tod_bin(ctx.ft->seg)) : -1;
    return b >= 0 ? t->y[b] : kit::kNoKey;
  }
  case kColLayers:
    return h ? metric(M::Mono).get(*h, r) : kit::kNoKey;
  case kColBuffer: {
    if (!h || h->n < 3)
      return kit::kNoKey;
    const BufGrid g = h->grid(ctx.amount, ctx.fee);
    const BufAt b = g.best();
    return b.valid() ? g.at(b).pnl.ann() : kit::kNoKey;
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

const FilterField *filter_field(std::string_view name) {
  const auto it = std::find_if(std::begin(kFilterFields), std::end(kFilterFields), [&](const FilterField &f) { return name == f.name; });
  return it == std::end(kFilterFields) ? nullptr : it;
}
const char *filter_desc(const FilterField &f) {
  return f.m != M::Count ? metric(f.m).desc : f.c == kColBuffer ? "调仓缓冲: 有效本里最优的满仓年化净多头 (%/年)"
                                                                : kCols[f.c].tip;
}
// 该行在持有期 hold 下的字段值; 无值 → nullopt
std::optional<double> filter_value(const FilterField &f, const FactorRow &r, rule::HoldId hold, const FactorViewContext &ctx) {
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
bool filter_pass(const std::vector<FactorFilter> &fs, const FactorRow &r, rule::HoldId hold, const FactorViewContext &ctx) {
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
void build_order(FactorView &v, const TabFactorsState &ui, const FactorViewContext &ctx) {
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
        if (const HS *h = hold_of(r, static_cast<rule::HoldId>(r.hold_src)))
          if (const double sc = factor::stat::score_of(h->roll); std::isfinite(sc) && (f.rep < 0 || sc > best))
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

// 持有期对比卡片: 精简头部 + 转置表 (行 = kMetrics 按组, 列 = 持有期), 有区间的指标按固定区间着色
void stat_card(const FactorRow &r, const FactorViewContext &ctx) {
  ImGui::TextDisabled("%s%s | %s %s%s %s..%s | 满仓 %.1f | %.3f ms", factor::stat::frame_name(r.frame),
                      !scope_matches(r, ctx) ? " (池≠当前, 需重跑)" : "", r.scope.pool.c_str(),
                      years_text(r.scope.years).c_str(), years_match(r, ctx) ? "" : " (≠当前年数)", base::dash(r.scope.start_date).c_str(), base::dash(r.scope.end_date).c_str(), r.n_hold() ? static_cast<double>(r.by_hold[static_cast<size_t>(0)].cap) : 0.0,
                      r.eval_ms);
  if (!ImGui::BeginTable("HoldStatTip", 2 + r.n_hold(), ImGuiTableFlags_SizingFixedFit))
    return;
  ImGui::TableSetupColumn("指标");
  ImGui::TableSetupColumn("说明");
  std::string names[rule::kHoldCount];
  for (int k = 0; k < r.n_hold(); ++k) {
    names[k] = hold_name(r.by_hold[static_cast<size_t>(k)].hold);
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
    for (int k = 0; k < r.n_hold(); ++k) {
      ImGui::TableNextColumn();
      metric_cell(&r.by_hold[static_cast<size_t>(k)], m, r, grade_color(m, &r.by_hold[static_cast<size_t>(k)], r));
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
void tod_cell(const HS *h, rule::HoldId hold, const FactorViewContext &ctx) {
  static const ImVec4 kBest(1.f, 0.85f, 0.2f, 1.f);
  const MiniTod *t = h ? &h->tod : nullptr;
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
void buf_plot(const BufGrid &g, ImVec2 size, rule::HoldId hold, rule::AmountId amount, const char *sample) {
  if (buf_heat(g, BufMetric::Net, size, false).r < 0)
    return;
  ImGui::BeginTooltip();
  ImGui::Text("%s调仓缓冲 (%s, 净多头 %%/年; 成本 %s)", sample, hold_name(hold).c_str(), amount_name(amount).c_str());
  if (const BufAt b = g.best(); b.valid())
    ImGui::Text("最优: %s  N=%g  →  %+.1f%%/年 (年换手 %.0f, 日均 %.1f 只)", buf_row_name(b.r).c_str(), factor::stat::buf_n(b.n), 100.0 * g.at(b).pnl.ann(), g.at(b).pnl.turn(), g.at(b).hold);
  else
    ImGui::TextDisabled("无日均持仓 ≥ %.0f 只的本", kBufMinHold);
  buf_heat(g, BufMetric::Net, ImVec2(ImGui::GetFontSize() * 20, ImGui::GetFontSize() * 14), true);
  ImGui::EndTooltip();
}

void buf_cell(const HS *h, rule::HoldId hold, const FactorViewContext &ctx) {
  const ImVec2 size = spark_size();
  if (!h || h->n < 3)
    ImGui::TextDisabled("%s", base::kNa);
  else if (kit::spark_visible(size))
    buf_plot(h->grid(ctx.amount, ctx.fee), size, hold, ctx.amount, "样本内");
}

void oos_cell(const app::OosBatch::Entry *entry, const app::OosBatch &batch) {
  const ImVec2 size = spark_size();
  if (!entry)
    ImGui::Dummy(size);
  else if (!entry->grid)
    ImGui::TextDisabled("%s", base::kNa);
  else if (kit::spark_visible(size))
    buf_plot(*entry->grid, size, batch.hold, batch.cost.amount, "样本外");
}

// holds 列一格: 小按钮, 点开对比卡片 (弹窗, 头行首 ✕ 关); 无 stat → "-"
void hold_cmp_cell(const FactorRow &r, const FactorViewContext &ctx) {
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

// 本层标签档里该基在本池还没搜过的持有期 (空 = 都搜过 / 不可搜): status 列 "k/n 未搜", 悬停列出档; 返回是否画了
bool unsearched_tag(const FactorRow &r, const FactorViewContext &ctx, bool same_line) {
  const rule::Holds miss = unsearched(r, ctx.ft->y.holds);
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
void status_cell(const FactorRow &r, const FactorViewContext &ctx) {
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
  for (size_t j = base::str::fwd(s, 0, 1); n < s.size() && ImGui::CalcTextSize(s.data(), s.data() + j).x <= room; j = base::str::fwd(s, j, 1))
    n = j;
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

void time_tip(const FactorRow &r) {
  const JobMs &m = r.timing;
  if (m.run == 0)
    return kit::tip("本权重 DAG %.3f ms\n• 尚无分段计时，Run 后可查看", r.eval_ms);

  constexpr std::array labels{"DAG", "Rank", "Stat", "Turn", "BufGrid", "装载", "GPU 传输及准备", "其他"};
  std::array<double, labels.size()> ms{m.dag, m.eval.rank, m.eval.stat, m.turn, m.buf, m.load, std::max(0.0, m.transfer)};
  // 设备事件与宿主时钟精度不同，未分段的准备、归约等计入其他。
  const double measured = std::accumulate(ms.begin(), ms.end(), 0.0);
  ms.back() = std::max(0.0, m.total() - measured);
  const double total = measured + ms.back();

  ImGui::BeginTooltip();
  ImGui::Text("%s  ·  本权重 DAG %.3f ms", r.name_en.c_str(), r.eval_ms);
  if (m.search > 0)
    ImGui::TextDisabled("整因子 %.1f ms  ·  Search %.1f + Run %.1f ms", m.total(), m.search, m.run);
  else
    ImGui::TextDisabled("整因子 Run %.1f ms", m.run);
  ImGui::Separator();
  const float side = labels.size() * ImGui::GetTextLineHeightWithSpacing();
  ImPlot::PushStyleVar(ImPlotStyleVar_PlotPadding, ImVec2(2, 2));
  if (ImPlot::BeginPlot("##job_time", ImVec2(side, side), ImPlotFlags_CanvasOnly | ImPlotFlags_NoInputs | ImPlotFlags_NoFrame)) {
    ImPlot::SetupAxes(nullptr, nullptr, ImPlotAxisFlags_NoDecorations, ImPlotAxisFlags_NoDecorations);
    ImPlot::SetupAxesLimits(0, 1, 0, 1, ImPlotCond_Always);
    ImPlot::PlotPieChart(labels.data(), ms.data(), static_cast<int>(ms.size()), 0.5, 0.5, 0.48, static_cast<ImPlotFormatter>(nullptr), nullptr, 90, ImPlotPieChartFlags_Normalize);
    ImPlot::EndPlot();
  }
  ImPlot::PopStyleVar();
  ImGui::SameLine();
  ImGui::BeginGroup();
  const auto right = [](float end, const std::string &s) {
    ImGui::SameLine(end * ImGui::GetFontSize() - ImGui::CalcTextSize(s.c_str()).x);
    ImGui::TextUnformatted(s.c_str());
  };
  for (size_t i = 0; i < ms.size(); ++i) {
    ImGui::PushStyleColor(ImGuiCol_Text, ImPlot::GetColormapColor(static_cast<int>(i)));
    ImGui::Bullet();
    ImGui::PopStyleColor();
    ImGui::TextUnformatted(labels[i]);
    right(16, base::strf("%.1f ms", ms[i]));
    right(20, base::strf("%.1f%%", 100 * ms[i] / total));
  }
  ImGui::EndGroup();
  ImGui::EndTooltip();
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
void fixed_cell(Col c, const FactorRow &r, const FactorViewContext &ctx, bool editing, bool folio, RowKind kind, rule::HoldId hold) {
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
    return buf_cell(h, hold, ctx);
  case kColIcPdf:
    return mini_pdf_cell(h ? &h->ic_pdf : nullptr, ("rIC 分布 (" + hold_name(hold) + ", 峰值归一)").c_str(), true);
  case kColTod:
    return tod_cell(h, hold, ctx);
  case kColAlphaPdf:
    return mini_pdf_cell(r.has_stat ? &r.alpha_pdf : nullptr, "alpha 分布 (截尾, 峰值归一)", false);
  default:
    assert(false && "数值列不在这里画");
  }
}

} // namespace alpha::gui::detail
