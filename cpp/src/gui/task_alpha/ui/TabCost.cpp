// Tab Cost — 见头文件
#include "gui/task_alpha/ui/TabCost.hpp"
#include "cost/Model.hpp"
#include "gui/Tasks.hpp"          // TextPhase
#include "gui/util/Chart.hpp"     // kUp / kDn
#include "gui/util/Sparkline.hpp" // kSparkWidth / sparkbars
#include "gui/util/Tip.hpp"       // tip

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <memory>
#include <numeric>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Alpha {

namespace {

constexpr int kDims = 1 + cost::kInputs; // 行 0 = 吃单金额, 行 1 + i = 输入 i
constexpr int kPts = 64;                 // 模型曲线点数
constexpr int kHeat = 40;                // 热力图每边格数
constexpr const char *kSideName[kSides] = {"买", "卖"};
constexpr const char *kSideLong[kSides] = {"买入", "卖出"};
ImVec4 side_col(int s) { return s == kBuy ? kUp : kDn; }

// 曲线统计
enum Stat : int { kMean,
                  kMedian,
                  kMin,
                  kMax,
                  kStats };
constexpr const char *kStatName[kStats] = {"均值", "中位", "最小", "最大"};

// 列: Curve 之后 = 两侧 × 曲线统计 (侧 s 统计 k 在 kStat0 + s · kStats + k), 可排序
enum Col : int { Pick,
                 Name,
                 Dist,
                 Range,
                 Curve,
                 kStat0,
                 kColN = kStat0 + kSides * kStats };
constexpr const char *kColName[kStat0] = {"", "维度", "分布", "1% · 中位 · 99%", "模型 买 · 卖"};
constexpr const char *kColTip[kStat0] = {
    "勾选 → 下方各维一张图",
    "成本模型的一维: 吃单金额 + 各输入 (都取自 Bar 库)",
    "该维在训练样本里的分布 (1%–99% 分位间)",
    "该维曲线的取值范围: 样本 1% 分位 · 中位 · 99% 分位 (吃单金额 = 网格首档 · 口径段 · 末档)",
    "模型成本: 该维走过 1%–99% 分位 (对数维按对数等分; 金额: 首档 → 末档), 其余维在中位, 金额 = 口径段\n红 = 买 · 绿 = 卖, 同一 y 域"};
constexpr const char *kStatTip = "该维的模型曲线 (同迷你线) 上的成本 (bp):\n均值 / 中位 = 按该维的样本分布加权 (吃单金额: 网格各档等权)\n最小 / 最大 = 曲线全程";

ImVec4 dim_col(int d) { return ImPlot::GetColormapColor(d, ImPlotColormap_Deep); }

// 维 d 的显示名 / 单位
const char *dim_label(int d) { return d == 0 ? "吃单金额" : cost::kInputDefs[d - 1].label; }
const char *dim_unit(int d) { return d == 0 ? "万" : cost::kInputDefs[d - 1].unit; }

// 维 d 的取值轴 (原值; 金额 = 元): 训练样本 1%–99% 分位间 (金额 = 网格首末档), 对数维按对数等分
struct Axis {
  double lo, hi, scale; // 显示值 = 原值 × scale
  bool log;
  double at(double u) const { return log ? lo * std::pow(hi / lo, u) : lo + (hi - lo) * u; }
};
Axis axis_of(const cost::Model &m, int d) {
  if (d == 0)
    return {cost::kWan[0] * 1e4, cost::kWan[cost::kAmts - 1] * 1e4, 1e-4, true};
  const double (&q)[cost::kNQ] = m.q[d - 1];
  return {q[0], q[cost::kNQ - 1], cost::kInputDefs[d - 1].scale, cost::kInputDefs[d - 1].log && q[0] > 0};
}

// 基点 (输入在样本中位; 金额 = 口径段) 上把各维 dims[j] 置为原值 vs[j] → 两侧成本 (bp)
using Bp = std::array<double, kSides>;
Bp cost_bp(const cost::Model &m, AmtId amt, std::span<const int> dims, std::span<const double> vs) {
  cost::Inputs in;
  for (int i = 0; i < cost::kInputs; ++i)
    in[static_cast<size_t>(i)] = m.q[i][cost::kQMid];
  double q = cost::kWan[cost::kAmtGrid[amt]] * 1e4;
  for (size_t j = 0; j < dims.size(); ++j)
    (dims[j] == 0 ? q : in[static_cast<size_t>(dims[j] - 1)]) = vs[j];
  const cost::Curve c = m.curve(in);
  return {c.at(kBuy, q) * 1e4, c.at(kSell, q) * 1e4};
}
Bp cost_bp(const cost::Model &m, AmtId amt, int d, double v) { return cost_bp(m, amt, std::span<const int>(&d, 1), std::span<const double>(&v, 1)); }

// (值, 权) → 加权均值 / 中位
std::pair<double, double> weighted(std::vector<std::pair<double, double>> vw) {
  double sw = 0, sv = 0;
  for (const auto &[v, w] : vw)
    sw += w, sv += w * v;
  assert(sw > 0);
  std::ranges::sort(vw);
  double cum = 0;
  for (const auto &[v, w] : vw)
    if ((cum += w) >= 0.5 * sw)
      return {sv / sw, v};
  return {sv / sw, vw.back().first};
}

// 一维的看板行: 模型曲线 + 曲线统计 + 实测分箱均值 + 样本分布 (x 一律原值, y 一律 bp)
struct Row {
  Axis ax;
  double x[kPts], y[kSides][kPts];
  double st[kSides][kStats];
  std::vector<double> px, py[kSides];
  double edge[cost::kHistBins + 1] = {};
  float dist[cost::kHistBins] = {};
  bool has_dist = false;
};
Row row_of(const cost::Model &m, AmtId amt, int d) {
  Row r;
  r.ax = axis_of(m, d);
  for (int t = 0; t < kPts; ++t) {
    r.x[t] = r.ax.at(static_cast<double>(t) / (kPts - 1));
    const Bp c = cost_bp(m, amt, d, r.x[t]);
    for (int s = 0; s < kSides; ++s)
      r.y[s][t] = c[static_cast<size_t>(s)];
  }
  // 加权点: 金额 = 网格各档等权 ⇄ 输入 = 分布各格中点 × 格占比
  std::vector<std::pair<double, double>> vw[kSides];
  if (d == 0) {
    for (int k = 0; k < cost::kAmts; ++k) {
      const double q = cost::kWan[k] * 1e4;
      const Bp c = cost_bp(m, amt, 0, q);
      r.px.push_back(q);
      for (int s = 0; s < kSides; ++s)
        vw[s].emplace_back(c[static_cast<size_t>(s)], 1.0), r.py[s].push_back(m.amt_act[s][k] * 1e4);
    }
  } else {
    const int i = d - 1;
    r.has_dist = true;
    for (int b = 0; b <= cost::kHistBins; ++b)
      r.edge[b] = cost::hist_edge(m.q[i], i, b);
    for (int b = 0; b < cost::kHistBins; ++b) {
      const double e0 = r.edge[b], e1 = r.edge[b + 1], v = r.ax.log ? std::sqrt(e0 * e1) : 0.5 * (e0 + e1);
      r.dist[b] = static_cast<float>(m.hist[i][b]);
      const Bp c = cost_bp(m, amt, d, v);
      for (int s = 0; s < kSides; ++s)
        vw[s].emplace_back(c[static_cast<size_t>(s)], m.hist[i][b]);
      if (std::isfinite(m.rel[i].act[kBuy][amt][b])) {
        r.px.push_back(v);
        for (int s = 0; s < kSides; ++s)
          r.py[s].push_back(m.rel[i].act[s][amt][b] * 1e4);
      }
    }
  }
  for (int s = 0; s < kSides; ++s) {
    const auto [mean, med] = weighted(std::move(vw[s]));
    const auto [lo, hi] = std::minmax_element(r.y[s], r.y[s] + kPts);
    r.st[s][kMean] = mean, r.st[s][kMedian] = med, r.st[s][kMin] = *lo, r.st[s][kMax] = *hi;
  }
  return r;
}

// 曲线格: 两侧模型线, 同一 y 域; x = 该维取值轴 (对数维按对数)
void curve_cell(const Row &r, int d, ImVec2 size) {
  double lo = std::min(r.st[kBuy][kMin], r.st[kSell][kMin]), hi = std::max(r.st[kBuy][kMax], r.st[kSell][kMax]);
  if (hi - lo < 1e-6)
    hi = lo + 1e-6;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  for (int s = 0; s < kSides; ++s) {
    ImVec2 pts[kPts];
    for (int t = 0; t < kPts; ++t)
      pts[t] = ImVec2(p0.x + static_cast<float>(t) / (kPts - 1) * size.x, p0.y + size.y * static_cast<float>(1.0 - (r.y[s][t] - lo) / (hi - lo)));
    dl->AddPolyline(pts, kPts, ImGui::GetColorU32(side_col(s)), ImDrawFlags_None, 1.5f);
  }
  if (ImGui::IsItemHovered())
    tip("%s: 买 %.1f – %.1f bp · 卖 %.1f – %.1f bp\n红 = 买 · 绿 = 卖 (其余维在中位)", dim_label(d), r.st[kBuy][kMin], r.st[kBuy][kMax], r.st[kSell][kMin], r.st[kSell][kMax]);
}

// 各维图: 勾选的维各一张 (x = 显示值, 对数维对数轴): 背景 = 样本分布, 线 = 模型, 点 = 实测分箱均值; 两侧同画
void plot_dims(const CostUIState &ui, const std::array<Row, kDims> &rows, ImVec2 size) {
  const int n = static_cast<int>(ui.picked.size()), cols = std::min(n, 3), nrows = (n + cols - 1) / cols;
  if (!ImPlot::BeginSubplots("##cost_dims", nrows, cols, size, ImPlotSubplotFlags_NoMenus | ImPlotSubplotFlags_ShareItems))
    return;
  for (const int d : ui.picked) {
    const Row &r = rows[static_cast<size_t>(d)];
    char title[96];
    std::snprintf(title, sizeof(title), "%s##%d", dim_label(d), d);
    if (!ImPlot::BeginPlot(title, ImVec2(), ImPlotFlags_NoMenus))
      continue;
    const double sc = r.ax.scale;
    ImPlot::SetupAxis(ImAxis_X1, dim_unit(d), ImPlotAxisFlags_AutoFit);
    if (r.ax.log)
      ImPlot::SetupAxisScale(ImAxis_X1, ImPlotScale_Log10);
    ImPlot::SetupAxis(ImAxis_Y1, "成本 (bp)", ImPlotAxisFlags_AutoFit);
    if (r.has_dist) {
      const double top = *std::max_element(r.dist, r.dist + cost::kHistBins);
      ImPlot::SetupAxis(ImAxis_Y2, nullptr, ImPlotAxisFlags_NoDecorations | ImPlotAxisFlags_Lock);
      ImPlot::SetupAxisLimits(ImAxis_Y2, 0, 1.05 * std::max(top, 1e-12), ImPlotCond_Always);
      double ex[cost::kHistBins + 1], ey[cost::kHistBins + 1];
      for (int b = 0; b <= cost::kHistBins; ++b)
        ex[b] = r.edge[b] * sc, ey[b] = r.dist[std::min(b, cost::kHistBins - 1)];
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      const ImVec4 g = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
      ImPlot::SetNextLineStyle(ImVec4(g.x, g.y, g.z, 0.4f));
      ImPlot::SetNextFillStyle(g, 0.2f);
      ImPlot::PlotStairs("分布", ex, ey, cost::kHistBins + 1, ImPlotStairsFlags_Shaded);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y1);
    }
    double x[kPts];
    for (int t = 0; t < kPts; ++t)
      x[t] = r.x[t] * sc;
    std::vector<double> px(r.px.size());
    for (size_t k = 0; k < px.size(); ++k)
      px[k] = r.px[k] * sc;
    for (int s = 0; s < kSides; ++s) {
      char name[32];
      std::snprintf(name, sizeof(name), "%s 模型", kSideName[s]);
      ImPlot::SetNextLineStyle(side_col(s), 2.f);
      ImPlot::PlotLine(name, x, r.y[s], kPts);
      std::snprintf(name, sizeof(name), "%s 实测", kSideName[s]);
      ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.f, side_col(s), 0.f);
      ImPlot::PlotScatter(name, px.data(), r.py[s].data(), static_cast<int>(px.size()));
    }
    ImPlot::EndPlot();
  }
  ImPlot::EndSubplots();
}

// 对数维的热力图轴: 坐标 = log10 显示值, 刻度标显示值
int pow10_fmt(double v, char *buf, int size, void *) { return std::snprintf(buf, static_cast<size_t>(size), "%.3g", std::pow(10.0, v)); }

// 联立热力图 (模型): 两维各走过取值轴, 其余维在中位; 买 | 卖 两张同一色阶
void plot_heat(const cost::Model &m, const CostUIState &ui, const std::array<Row, kDims> &rows, ImVec2 size) {
  static std::array<double, kHeat * kHeat> z[kSides];
  const int dims[2] = {ui.picked[0], ui.picked[1]};
  const Axis &ax = rows[static_cast<size_t>(dims[0])].ax, &ay = rows[static_cast<size_t>(dims[1])].ax;
  double zmin = 1e30, zmax = -1e30;
  for (int r = 0; r < kHeat; ++r)
    for (int c = 0; c < kHeat; ++c) {
      const double vs[2] = {ax.at((c + 0.5) / kHeat), ay.at(1.0 - (r + 0.5) / kHeat)};
      const Bp v = cost_bp(m, ui.amt, dims, vs);
      for (int s = 0; s < kSides; ++s) {
        z[s][static_cast<size_t>(r * kHeat + c)] = v[static_cast<size_t>(s)];
        zmin = std::min(zmin, v[static_cast<size_t>(s)]), zmax = std::max(zmax, v[static_cast<size_t>(s)]);
      }
    }
  const auto coord = [](const Axis &a, double v) { return a.log ? std::log10(v * a.scale) : v * a.scale; };
  char xl[96], yl[96];
  std::snprintf(xl, sizeof(xl), "%s (%s)", dim_label(dims[0]), dim_unit(dims[0]));
  std::snprintf(yl, sizeof(yl), "%s (%s)", dim_label(dims[1]), dim_unit(dims[1]));
  const float scale_w = ImGui::GetFontSize() * 5, w = (size.x - scale_w) / kSides - ImGui::GetStyle().ItemSpacing.x;
  ImPlot::PushColormap(ImPlotColormap_Viridis);
  for (int s = 0; s < kSides; ++s) {
    if (s)
      ImGui::SameLine();
    char id[32];
    std::snprintf(id, sizeof(id), "%s##cost_heat%d", kSideLong[s], s);
    if (ImPlot::BeginPlot(id, ImVec2(w, size.y), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend)) {
      ImPlot::SetupAxes(xl, yl, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
      if (ax.log)
        ImPlot::SetupAxisFormat(ImAxis_X1, pow10_fmt);
      if (ay.log)
        ImPlot::SetupAxisFormat(ImAxis_Y1, pow10_fmt);
      ImPlot::PlotHeatmap("##z", z[s].data(), kHeat, kHeat, zmin, zmax, nullptr, ImPlotPoint(coord(ax, ax.lo), coord(ay, ay.lo)), ImPlotPoint(coord(ax, ax.hi), coord(ay, ay.hi)));
      ImPlot::EndPlot();
    }
  }
  ImGui::SameLine();
  ImPlot::ColormapScale("成本 (bp)", zmin, zmax, ImVec2(scale_w, size.y));
  ImPlot::PopColormap();
}

std::string range_text(const cost::Model &m, const CostUIState &ui, int d) {
  char buf[96];
  if (d == 0)
    std::snprintf(buf, sizeof(buf), "%d · %d · %d 万", cost::kWan[0], kAmtWan[ui.amt], cost::kWan[cost::kAmts - 1]);
  else {
    const cost::InputDef &x = cost::kInputDefs[d - 1];
    const double (&q)[cost::kNQ] = m.q[d - 1];
    std::snprintf(buf, sizeof(buf), "%.3g · %.3g · %.3g %s", q[0] * x.scale, q[cost::kQMid] * x.scale, q[cost::kNQ - 1] * x.scale, x.unit);
  }
  return buf;
}

double stat_of(const Row &r, int col) { return r.st[(col - kStat0) / kStats][(col - kStat0) % kStats]; }

void dim_table(const cost::Model &m, CostUIState &ui, const std::array<Row, kDims> &rows) {
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (!ImGui::BeginTable("CostTable", kColN,
                         ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                             ImGuiTableFlags_NoSavedSettings)) {
    ImGui::PopStyleVar();
    return;
  }
  const auto col_name = [](int c, char (&buf)[32]) {
    if (c < kStat0)
      std::snprintf(buf, sizeof(buf), "%s", kColName[c]);
    else
      std::snprintf(buf, sizeof(buf), "%s %s", kSideName[(c - kStat0) / kStats], kStatName[(c - kStat0) % kStats]);
  };
  char name[32];
  for (int c = 0; c < kColN; ++c) {
    col_name(c, name);
    ImGui::TableSetupColumn(name, ImGuiTableColumnFlags_WidthFixed | (c >= kStat0 ? 0 : ImGuiTableColumnFlags_NoSort),
                            c == Dist ? kSparkWidth : c == Curve ? kSparkWidth * 1.5f
                                                                 : 0.f);
  }
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < kColN; ++c) {
    ImGui::TableSetColumnIndex(c);
    col_name(c, name);
    ImGui::TableHeader(name);
    if (ImGui::IsItemHovered())
      tip("%s", c < kStat0 ? kColTip[c] : kStatTip);
  }
  if (ImGuiTableSortSpecs *specs = ImGui::TableGetSortSpecs(); specs && specs->SpecsDirty) {
    ui.sort_col = specs->SpecsCount > 0 ? specs->Specs[0].ColumnIndex : -1;
    ui.sort_asc = specs->SpecsCount > 0 && specs->Specs[0].SortDirection == ImGuiSortDirection_Ascending;
    specs->SpecsDirty = false;
  }
  std::array<int, kDims> order;
  std::iota(order.begin(), order.end(), 0);
  if (ui.sort_col >= kStat0)
    std::stable_sort(order.begin(), order.end(), [&](int a, int b) {
      const double x = stat_of(rows[static_cast<size_t>(a)], ui.sort_col), y = stat_of(rows[static_cast<size_t>(b)], ui.sort_col);
      return ui.sort_asc ? x < y : x > y;
    });
  const float h = ImGui::GetFrameHeight();
  for (const int d : order) {
    const Row &r = rows[static_cast<size_t>(d)];
    ImGui::TableNextRow(ImGuiTableRowFlags_None, h);
    ImGui::PushID(d);
    ImGui::TableSetColumnIndex(Pick);
    const auto it = std::ranges::find(ui.picked, d);
    bool on = it != ui.picked.end();
    ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
    if (ImGui::Checkbox("##pick", &on)) {
      if (on)
        ui.picked.push_back(d);
      else
        ui.picked.erase(it);
    }
    ImGui::PopStyleVar();
    ImGui::TableSetColumnIndex(Name);
    ImGui::TextColored(dim_col(d), "%s", dim_label(d));
    ImGui::TableSetColumnIndex(Dist);
    if (r.has_dist)
      sparkbars("##dist", r.dist, cost::kHistBins, ImVec2(kSparkWidth, h), ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled), ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled));
    ImGui::TableSetColumnIndex(Range);
    ImGui::TextUnformatted(range_text(m, ui, d).c_str());
    ImGui::TableSetColumnIndex(Curve);
    curve_cell(r, d, ImVec2(kSparkWidth * 1.5f, h));
    for (int c = kStat0; c < kColN; ++c) {
      ImGui::TableSetColumnIndex(c);
      ImGui::Text("%.1f", stat_of(r, c));
    }
    ImGui::PopID();
  }
  ImGui::EndTable();
  ImGui::PopStyleVar();
}

// 口径段摘要: 两侧实测成本 (训练样本全部观测) 的分布 + 模型均值
void amt_summary(const cost::Model &m, AmtId amt) {
  const int k = cost::kAmtGrid[amt];
  for (int s = 0; s < kSides; ++s) {
    if (s) {
      ImGui::SameLine();
      ImGui::TextDisabled("|");
      ImGui::SameLine();
    }
    const double (&q)[cost::kNQ] = m.amt_q[s][k];
    ImGui::TextColored(side_col(s), "%s", kSideLong[s]);
    ImGui::SameLine();
    ImGui::Text("实测 均值 %.1f · 中位 %.1f · %.0f%% – %.0f%% %.1f – %.1f bp · 模型均值 %.1f bp", m.amt_act[s][k] * 1e4, q[cost::kQMid] * 1e4, cost::kQs[1] * 100, cost::kQs[cost::kNQ - 2] * 100,
                q[1] * 1e4, q[cost::kNQ - 2] * 1e4, m.amt_fit[s][k] * 1e4);
    if (ImGui::IsItemHovered())
      tip("吃 %d 万的成本 (半价差 + 走簿, 相对中间价): 实测 = 训练样本全部观测的分布; 模型均值 = 逐条观测的模型预测之均", kAmtWan[amt]);
  }
}

} // namespace

void RenderTabCost(CostService &svc, CostUIState &ui) {
  const bool busy = svc.busy();
  if (busy) {
    if (ImGui::Button("取消"))
      svc.RequestCancel();
  } else if (ImGui::Button("训练")) {
    svc.Request({});
  }
  if (ImGui::IsItemHovered())
    tip("从本地逐笔日里抽 60 天 × 每天 300 只, 每 60 秒还原一次盘口作目标 (样本缓存在 output/run/cost/samples, 已采的日直接读回);\n"
        "输入取 all.bar 特征库的列; 留出最后一年报成绩, 再用全部样本拟合, 落盘 output/cost/model.json");
  ImGui::SameLine();
  const Phase ph = svc.phase.load(std::memory_order_acquire);
  if (busy) {
    const size_t done = svc.done.load(std::memory_order_relaxed), total = svc.total.load(std::memory_order_relaxed);
    ImGui::Text("%s %zu / %zu", ph == Phase::Loading ? "采样 + 读特征库 (日)" : "拟合", done, total);
  } else if (ph != Phase::Idle) {
    TextPhase(ph);
  }

  const std::shared_ptr<const cost::Model> m = latest(svc);
  if (!m) {
    ImGui::TextDisabled("还没有成本模型: 点训练");
    return;
  }
  ImGui::Text("样本 %d 天 (%d – %d) · %zu 条", m->sample.days, m->sample.first, m->sample.last, m->sample.rows);
  if (m->test.year) {
    ImGui::SameLine();
    ImGui::TextDisabled("|");
    ImGui::SameLine();
    ImGui::Text("留出 %d 年 (%zu 条): R² %.3f · MAE %.2f bp (固定千 1: %.2f bp)", m->test.year, m->test.rows, m->test.r2, m->test.mae * 1e4, m->test.mae_fixed * 1e4);
    if (ImGui::IsItemHovered())
      tip("用 %d 年之前的样本拟合, 在 %d 年上测; R² / MAE = 买卖两侧 × %d 个金额档的均值", m->test.year, m->test.year, cost::kAmts);
  }

  // 口径: 金额段 (摘要 / 表的统计列 / 曲线 / 各维图同一口径)
  ImGui::AlignTextToFramePadding();
  ImGui::TextUnformatted("口径");
  for (int a = 0; a < kAmtCount; ++a) {
    ImGui::SameLine();
    if (ImGui::RadioButton(amt_name(static_cast<AmtId>(a)).c_str(), ui.amt == a))
      ui.amt = static_cast<AmtId>(a);
  }
  if (ui.picked.size() == 2) {
    ImGui::SameLine(0, 2 * ImGui::GetStyle().ItemSpacing.x);
    ImGui::Checkbox("联立热力图", &ui.heat);
  }
  amt_summary(*m, ui.amt);

  std::array<Row, kDims> rows;
  for (int d = 0; d < kDims; ++d)
    rows[static_cast<size_t>(d)] = row_of(*m, ui.amt, d);
  dim_table(*m, ui, rows);

  if (ui.picked.empty()) {
    ImGui::TextDisabled("勾选表里的维, 下方各画一张图 (恰勾两维可切联立热力图)");
    return;
  }
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const ImVec2 size(avail.x, std::max(200.0f, avail.y));
  if (ui.picked.size() == 2 && ui.heat)
    plot_heat(*m, ui, rows, size);
  else
    plot_dims(ui, rows, size);
}

} // namespace GUI::Alpha
