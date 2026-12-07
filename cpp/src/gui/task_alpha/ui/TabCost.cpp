// Tab Cost — 见头文件
#include "gui/task_alpha/ui/TabCost.hpp"
#include "cost/Model.hpp"
#include "gui/Tasks.hpp"          // TextPhase
#include "gui/util/Sparkline.hpp" // kSparkWidth / sparkbars
#include "gui/util/Tip.hpp"       // tip

#include "imgui.h"
#include "implot.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <memory>
#include <numeric>
#include <span>
#include <string>
#include <vector>

namespace GUI::Alpha {

namespace {

constexpr int kDims = 1 + cost::kInputs;                             // 行 0 = 吃单金额, 行 1 + i = 输入 i
constexpr int kPts = 64;                                             // 模型曲线点数
constexpr int kHeat = 40;                                            // 热力图每边格数
constexpr double kLo = cost::kQs[0], kHi = cost::kQs[cost::kNQ - 1]; // 分布格覆盖的分位段 [1%, 99%]

// 列: 统计列 (Change 起) 可排序
enum Col : int { Pick,
                 Name,
                 Dist,
                 Range,
                 Curve,
                 Change,
                 Corr,
                 Bias,
                 kColN };
constexpr const char *kColName[kColN] = {"", "维度", "分布", "5% · 中位 · 95%", "实测 · 模型", "变化 (bp)", "相关", "偏差 (bp)"};
constexpr const char *kColTip[kColN] = {
    "勾选 → 下方多维图",
    "成本模型的一维: 吃单金额 + 各输入 (都取自 Bar 库)",
    "该维在训练样本里的分布 (1%–99% 分位间)",
    "该维的样本分位 (吃单金额 = 网格首档 / 口径段 / 末档)",
    "灰点 = 实测: 按该维分箱的实测成本均值 (训练样本, 其余维随样本)\n色线 = 模型: 该维走过 1%–99% 分位, 其余维在中位\n两条同一 y 域; x = 样本分位 (金额 = 网格档位)",
    "模型: 该维从 5% 分位走到 95% (金额: 首档 → 末档), 其余维在中位时的成本变化",
    "该维 (对数轴的取对数) 与实测成本的相关系数 (训练样本)",
    "分箱的 |实测均值 − 模型均值|, 按样本加权的平均: 模型在这一维上的系统偏差"};

ImVec4 dim_col(int d) { return ImPlot::GetColormapColor(d, ImPlotColormap_Deep); }

// 维 d 的显示名 / 单位
const char *dim_label(int d) { return d == 0 ? "吃单金额" : cost::kInputDefs[d - 1].label; }
const char *dim_unit(int d) { return d == 0 ? "万" : cost::kInputDefs[d - 1].unit; }

// 输入 i 在样本分位 u ∈ [kLo, kHi] 的取值: 分布格的累计占比反查 (格内按格的轴线性插值, 对数轴按对数)
double value_at(const cost::Model &m, int i, double u) {
  double cum = kLo;
  for (int b = 0; b < cost::kHistBins; ++b) {
    const double w = m.hist[i][b] * (kHi - kLo) / std::max(1e-12, std::accumulate(m.hist[i], m.hist[i] + cost::kHistBins, 0.0));
    if (u <= cum + w || b == cost::kHistBins - 1) {
      const double t = w > 0 ? std::clamp((u - cum) / w, 0.0, 1.0) : 0.5, e0 = cost::hist_edge(m.q[i], i, b), e1 = cost::hist_edge(m.q[i], i, b + 1);
      return cost::kInputDefs[i].log && e0 > 0 ? e0 * std::pow(e1 / e0, t) : e0 + (e1 - e0) * t;
    }
    cum += w;
  }
  return m.q[i][cost::kQMid];
}
// 分布格 b 中点的样本分位
double bin_quantile(const cost::Model &m, int i, int b) {
  const double tot = std::max(1e-12, std::accumulate(m.hist[i], m.hist[i] + cost::kHistBins, 0.0));
  const double before = std::accumulate(m.hist[i], m.hist[i] + b, 0.0);
  return kLo + (before + 0.5 * m.hist[i][b]) / tot * (kHi - kLo);
}

// 中位基点 (输入在样本中位; 金额 = 口径段) 上把各维 (dims[j] ← 位置 us[j]) 置好 → 口径侧成本 (bp); 金额的位置 = 网格档位 (0..1)
double cost_bp(const cost::Model &m, const CostUIState &ui, std::span<const int> dims, std::span<const double> us) {
  cost::Inputs in;
  for (int i = 0; i < cost::kInputs; ++i)
    in[i] = m.q[i][cost::kQMid];
  double amt = cost::kWan[cost::kAmtGrid[ui.amt]] * 1e4;
  for (size_t j = 0; j < dims.size(); ++j) {
    if (dims[j] == 0) {
      const double k = us[j] * (cost::kAmts - 1);
      const int k0 = std::min(static_cast<int>(k), cost::kAmts - 2);
      amt = cost::kWan[k0] * 1e4 * std::pow(static_cast<double>(cost::kWan[k0 + 1]) / cost::kWan[k0], k - k0);
    } else {
      in[dims[j] - 1] = value_at(m, dims[j] - 1, kLo + us[j] * (kHi - kLo));
    }
  }
  return m.curve(in).at(ui.side, amt) * 1e4;
}
double cost_bp(const cost::Model &m, const CostUIState &ui, int d, double u) { return cost_bp(m, ui, std::span<const int>(&d, 1), std::span<const double>(&u, 1)); }

// 一维的看板行: 实测点 (x = 样本分位 0..1) + 模型线 + 统计
struct Row {
  std::vector<double> ax, ay; // 实测 (bp)
  double mx[kPts], my[kPts];  // 模型 (bp)
  double change = NAN, corr = NAN, bias = NAN;
  float dist[cost::kHistBins] = {};
  bool has_dist = false;
};
Row row_of(const cost::Model &m, const CostUIState &ui, int d) {
  Row r;
  for (int t = 0; t < kPts; ++t) {
    const double u = static_cast<double>(t) / (kPts - 1);
    r.mx[t] = d == 0 ? u : kLo + u * (kHi - kLo), r.my[t] = cost_bp(m, ui, d, u);
  }
  if (d == 0) {
    double w = 0;
    for (int k = 0; k < cost::kAmts; ++k) {
      r.ax.push_back(static_cast<double>(k) / (cost::kAmts - 1)), r.ay.push_back(m.amt_act[ui.side][k] * 1e4);
      w += std::abs(m.amt_act[ui.side][k] - m.amt_fit[ui.side][k]) * 1e4 / cost::kAmts;
    }
    r.bias = w;
    r.change = cost_bp(m, ui, 0, 1.0) - cost_bp(m, ui, 0, 0.0);
    return r;
  }
  const int i = d - 1;
  const cost::Rel &rel = m.rel[i];
  double ws = 0, wb = 0;
  for (int b = 0; b < cost::kHistBins; ++b) {
    r.dist[b] = static_cast<float>(m.hist[i][b]);
    const double a = rel.act[ui.side][ui.amt][b], f = rel.fit[ui.side][ui.amt][b];
    if (std::isfinite(a)) {
      r.ax.push_back(bin_quantile(m, i, b)), r.ay.push_back(a * 1e4);
      ws += m.hist[i][b], wb += m.hist[i][b] * std::abs(a - f) * 1e4;
    }
  }
  r.has_dist = true;
  r.bias = ws > 0 ? wb / ws : NAN;
  r.corr = rel.corr[ui.side][ui.amt];
  const auto at = [&](double q) { return cost_bp(m, ui, d, (q - kLo) / (kHi - kLo)); };
  r.change = at(cost::kQs[cost::kNQ - 2]) - at(cost::kQs[1]);
  return r;
}

// 曲线格: 实测点 (灰) + 模型线 (维色), 同一 y 域
void curve_cell(const Row &r, int d, ImVec2 size) {
  double lo = 1e30, hi = -1e30;
  for (const double y : r.my)
    lo = std::min(lo, y), hi = std::max(hi, y);
  for (const double y : r.ay)
    lo = std::min(lo, y), hi = std::max(hi, y);
  if (hi - lo < 1e-6)
    hi = lo + 1e-6;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(size);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto P = [&](double x, double y) { return ImVec2(p0.x + static_cast<float>(x) * size.x, p0.y + size.y * static_cast<float>(1.0 - (y - lo) / (hi - lo))); };
  for (size_t k = 0; k < r.ax.size(); ++k)
    dl->AddCircleFilled(P(r.ax[k], r.ay[k]), 1.6f, ImGui::GetColorU32(ImGuiCol_TextDisabled));
  ImVec2 pts[kPts];
  for (int t = 0; t < kPts; ++t)
    pts[t] = P(r.mx[t], r.my[t]);
  dl->AddPolyline(pts, kPts, ImGui::GetColorU32(dim_col(d)), ImDrawFlags_None, 1.5f);
  if (ImGui::IsItemHovered())
    tip("%s: 成本 %.1f – %.1f bp\n灰点 = 实测分箱均值 · 色线 = 模型 (其余维在中位)", dim_label(d), lo, hi);
}

// 多维图: 勾选的维同一张 (x = 样本分位 %; 金额 = 网格档位)
void plot_lines(const CostUIState &ui, const std::array<Row, kDims> &rows, ImVec2 size) {
  if (!ImPlot::BeginPlot("##cost_dims", size, ImPlotFlags_NoMenus))
    return;
  ImPlot::SetupAxes("样本分位 (%) · 金额 = 网格档位", ui.side == kBuy ? "买入成本 (bp)" : "卖出成本 (bp)", ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
  ImPlot::SetupLegend(ImPlotLocation_NorthWest);
  for (const int d : ui.picked) {
    const Row &r = rows[static_cast<size_t>(d)];
    double x[kPts], ax[cost::kHistBins > cost::kAmts ? cost::kHistBins : cost::kAmts];
    for (int t = 0; t < kPts; ++t)
      x[t] = 100.0 * r.mx[t];
    for (size_t k = 0; k < r.ax.size(); ++k)
      ax[k] = 100.0 * r.ax[k];
    char name[96];
    std::snprintf(name, sizeof(name), "%s##%d", dim_label(d), d);
    ImPlot::SetNextLineStyle(dim_col(d), 2.f);
    ImPlot::PlotLine(name, x, r.my, kPts);
    ImPlot::SetNextMarkerStyle(ImPlotMarker_Circle, 3.f, dim_col(d), 0.f);
    ImPlot::PlotScatter(name, ax, r.ay.data(), static_cast<int>(r.ay.size()));
  }
  ImPlot::EndPlot();
}

// 联立热力图 (模型): 两维各走过样本分位 (金额 = 网格档位), 其余维在中位
void plot_heat(const cost::Model &m, const CostUIState &ui, ImVec2 size) {
  static std::array<double, kHeat * kHeat> z;
  const int dims[2] = {ui.picked[0], ui.picked[1]};
  double zmin = 1e30, zmax = -1e30;
  for (int r = 0; r < kHeat; ++r)
    for (int c = 0; c < kHeat; ++c) {
      const double us[2] = {(c + 0.5) / kHeat, 1.0 - (r + 0.5) / kHeat};
      const double v = cost_bp(m, ui, dims, us);
      z[static_cast<size_t>(r * kHeat + c)] = v;
      zmin = std::min(zmin, v), zmax = std::max(zmax, v);
    }
  char xl[96], yl[96];
  std::snprintf(xl, sizeof(xl), "%s (样本分位 %%)", dim_label(dims[0]));
  std::snprintf(yl, sizeof(yl), "%s (样本分位 %%)", dim_label(dims[1]));
  const float scale_w = ImGui::GetFontSize() * 5;
  ImPlot::PushColormap(ImPlotColormap_Viridis);
  if (ImPlot::BeginPlot("##cost_heat", ImVec2(size.x - scale_w, size.y), ImPlotFlags_NoMenus | ImPlotFlags_NoLegend)) {
    ImPlot::SetupAxes(xl, yl, ImPlotAxisFlags_AutoFit, ImPlotAxisFlags_AutoFit);
    ImPlot::PlotHeatmap("##z", z.data(), kHeat, kHeat, zmin, zmax, nullptr, ImPlotPoint(0, 0), ImPlotPoint(100, 100));
    ImPlot::EndPlot();
  }
  ImGui::SameLine();
  ImPlot::ColormapScale(ui.side == kBuy ? "买入 (bp)" : "卖出 (bp)", zmin, zmax, ImVec2(scale_w, size.y));
  ImPlot::PopColormap();
}

std::string range_text(const cost::Model &m, const CostUIState &ui, int d) {
  char buf[96];
  if (d == 0)
    std::snprintf(buf, sizeof(buf), "%d · %d · %d 万", cost::kWan[0], kAmtWan[ui.amt], cost::kWan[cost::kAmts - 1]);
  else {
    const cost::InputDef &x = cost::kInputDefs[d - 1];
    const double (&q)[cost::kNQ] = m.q[d - 1];
    std::snprintf(buf, sizeof(buf), "%.3g · %.3g · %.3g %s", q[1] * x.scale, q[cost::kQMid] * x.scale, q[cost::kNQ - 2] * x.scale, x.unit);
  }
  return buf;
}

double sort_key(const Row &r, int col) { return col == Change ? r.change : col == Corr ? r.corr
                                                                                       : r.bias; }

void dim_table(const cost::Model &m, CostUIState &ui, const std::array<Row, kDims> &rows) {
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (!ImGui::BeginTable("CostTable", kColN,
                         ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Borders | ImGuiTableFlags_RowBg | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate |
                             ImGuiTableFlags_NoSavedSettings)) {
    ImGui::PopStyleVar();
    return;
  }
  for (int c = 0; c < kColN; ++c)
    ImGui::TableSetupColumn(kColName[c], ImGuiTableColumnFlags_WidthFixed | (c >= Change ? 0 : ImGuiTableColumnFlags_NoSort),
                            c == Dist ? kSparkWidth : c == Curve ? kSparkWidth * 1.5f
                                                                 : 0.f);
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < kColN; ++c) {
    ImGui::TableSetColumnIndex(c);
    ImGui::TableHeader(kColName[c]);
    if (ImGui::IsItemHovered())
      tip("%s", kColTip[c]);
  }
  if (ImGuiTableSortSpecs *specs = ImGui::TableGetSortSpecs(); specs && specs->SpecsDirty) {
    ui.sort_col = specs->SpecsCount > 0 ? specs->Specs[0].ColumnIndex : -1;
    ui.sort_asc = specs->SpecsCount > 0 && specs->Specs[0].SortDirection == ImGuiSortDirection_Ascending;
    specs->SpecsDirty = false;
  }
  std::array<int, kDims> order;
  std::iota(order.begin(), order.end(), 0);
  if (ui.sort_col >= Change)
    std::stable_sort(order.begin(), order.end(), [&](int a, int b) {
      const double x = sort_key(rows[static_cast<size_t>(a)], ui.sort_col), y = sort_key(rows[static_cast<size_t>(b)], ui.sort_col);
      if (std::isnan(x) || std::isnan(y))
        return !std::isnan(x) && std::isnan(y); // NaN 沉底
      const double ax = ui.sort_col == Corr ? std::abs(x) : x, ay = ui.sort_col == Corr ? std::abs(y) : y;
      return ui.sort_asc ? ax < ay : ax > ay;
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
    ImGui::TableSetColumnIndex(Change);
    ImGui::Text("%+.1f", r.change);
    ImGui::TableSetColumnIndex(Corr);
    if (std::isfinite(r.corr))
      ImGui::Text("%+.2f", r.corr);
    ImGui::TableSetColumnIndex(Bias);
    if (std::isfinite(r.bias))
      ImGui::Text("%.2f", r.bias);
    ImGui::PopID();
  }
  ImGui::EndTable();
  ImGui::PopStyleVar();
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

  // 口径: 金额段 × 侧 (表的统计列 / 曲线 / 多维图同一口径)
  ImGui::AlignTextToFramePadding();
  ImGui::TextUnformatted("口径");
  for (int a = 0; a < kAmtCount; ++a) {
    ImGui::SameLine();
    if (ImGui::RadioButton(amt_name(static_cast<AmtId>(a)).c_str(), ui.amt == a))
      ui.amt = static_cast<AmtId>(a);
  }
  ImGui::SameLine(0, 2 * ImGui::GetStyle().ItemSpacing.x);
  if (ImGui::RadioButton("买入", ui.side == kBuy))
    ui.side = kBuy;
  ImGui::SameLine();
  if (ImGui::RadioButton("卖出", ui.side == kSell))
    ui.side = kSell;
  if (ui.picked.size() == 2) {
    ImGui::SameLine(0, 2 * ImGui::GetStyle().ItemSpacing.x);
    ImGui::Checkbox("联立热力图", &ui.heat);
  }

  std::array<Row, kDims> rows;
  for (int d = 0; d < kDims; ++d)
    rows[static_cast<size_t>(d)] = row_of(*m, ui, d);
  dim_table(*m, ui, rows);

  if (ui.picked.empty()) {
    ImGui::TextDisabled("勾选表里的维, 下方同一张图看它们的成本关系 (恰勾两维可切联立热力图)");
    return;
  }
  const ImVec2 avail = ImGui::GetContentRegionAvail();
  const ImVec2 size(avail.x, std::max(200.0f, avail.y));
  if (ui.picked.size() == 2 && ui.heat)
    plot_heat(*m, ui, size);
  else
    plot_lines(ui, rows, size);
}

} // namespace GUI::Alpha
