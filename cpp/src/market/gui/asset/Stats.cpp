#include "implot.h"
#include "market/gui/asset/Common.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <functional>
#include <map>
#include <numbers>
#include <numeric>

namespace market::gui::detail {

namespace {

// ---- 截面统计 (Statistics 页; 行 = 表格的视图): 板块按代码前缀; 非有限值 / 空类别不计 ----
// 一组数 (升序) 的统计
struct Stats {
  float mean = 0, median = 0, sd = 0;
  size_t n = 0;
};
Stats stats_of(const std::vector<float> &v) {
  Stats s{.n = v.size()};
  if (v.empty())
    return s;
  const size_t mid = s.n / 2;
  s.mean = std::accumulate(v.begin(), v.end(), 0.0f) / static_cast<float>(s.n);
  s.median = s.n % 2 ? v[mid] : (v[mid - 1] + v[mid]) / 2.0f;
  float sq = 0.0f;
  for (const float x : v)
    sq += (x - s.mean) * (x - s.mean);
  s.sd = std::sqrt(sq / static_cast<float>(s.n));
  return s;
}
bool counted(float v) { return std::isfinite(v); }
bool counted(const std::string &c) { return !c.empty(); }
// codes[i] ↔ xs[i] 按板块分组 (板块名序; 不计的项丢掉)
template <class T>
std::map<std::string, std::vector<T>> by_board(const std::vector<std::string> &codes, const std::vector<T> &xs) {
  assert(codes.size() == xs.size());
  std::map<std::string, std::vector<T>> by;
  for (size_t i = 0; i < codes.size(); ++i)
    if (const rule::Board b = rule::board_of(codes[i]); b != rule::kBoardNone && counted(xs[i]))
      by[rule::kBoardDefs[b].name].push_back(xs[i]);
  return by;
}
// 一类的只数
struct CatCount {
  std::string label;
  size_t count = 0;
};
// 各类只数, 多 → 少
std::vector<CatCount> counts_of(const std::vector<std::string> &cs) {
  std::map<std::string, size_t> by;
  for (const std::string &c : cs)
    if (counted(c))
      ++by[c];
  std::vector<CatCount> o;
  for (const auto &[label, count] : by)
    o.push_back({label, count});
  std::ranges::stable_sort(o, std::greater{}, &CatCount::count);
  return o;
}

// 数值列的截面分析: 分板块统计 + 分布 (去首尾 5%; 直方 / 拟合正态 / 经验 CDF) + 首尾 10 名. 行 = 表格的视图 (只取有值的)
void numeric_analysis(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, const TabAssetState &ui, const Frame &quotes, const Column &col) {
  std::vector<std::string> names;
  std::vector<float> values;
  std::vector<std::string> codes;
  for (const size_t id : ui.cells.val().ids) {
    const Row r = make_row(asset_data, stock_info, quotes, id);
    const double v = col.num(r);
    if (std::isnan(v))
      continue;
    names.push_back(r.info && !r.info->name.empty() ? r.info->name : r.a.asset_code);
    values.push_back(static_cast<float>(v));
    codes.push_back(r.a.asset_code);
  }

  if (values.empty()) {
    ImGui::TextDisabled("无有效数据");
    return;
  }

  kit::section("板块统计");
  if (ImGui::BeginTable("BoardStatsTable", 5,
                        kit::kSheetFlags | ImGuiTableFlags_NoSavedSettings)) {
    ImGui::TableSetupColumn("板块");
    ImGui::TableSetupColumn("均值");
    ImGui::TableSetupColumn("中位");
    ImGui::TableSetupColumn("标准差");
    ImGui::TableSetupColumn("只数");
    kit::head_row();
    for (auto &[board, v] : by_board(codes, values)) {
      std::ranges::sort(v);
      const Stats s = stats_of(v);
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::Text("%s", board.c_str());
      ImGui::TableSetColumnIndex(1);
      ImGui::Text("%.2f", s.mean);
      ImGui::TableSetColumnIndex(2);
      ImGui::Text("%.2f", s.median);
      ImGui::TableSetColumnIndex(3);
      ImGui::Text("%.2f", s.sd);
      ImGui::TableSetColumnIndex(4);
      ImGui::Text("%zu", s.n);
    }
    ImGui::EndTable();
  }

  kit::section("分布  ·  去首尾各 5%");
  std::vector<float> kept = values; // 升序, 去首尾各 5%
  std::ranges::sort(kept);
  if (const size_t cut = kept.size() / 20; kept.size() > 2 * cut + 1)
    kept = std::vector<float>(kept.begin() + static_cast<std::ptrdiff_t>(cut), kept.end() - static_cast<std::ptrdiff_t>(cut));
  {
    constexpr int kBins = 100, kCurve = 200; // 直方格数 / 曲线点数
    const float lo = kept.front(), hi = kept.back(), range = hi - lo, bin = range / kBins;
    const Stats st = stats_of(kept);
    const float n = static_cast<float>(st.n), mean = st.mean, sd = st.sd;

    // 直方 (密度) / 拟合正态 / 经验 CDF (右轴)
    std::vector<float> hx(kBins), hy(kBins, 0.0f);
    for (const float v : kept)
      hy[static_cast<size_t>(std::clamp(static_cast<int>((v - lo) / bin), 0, kBins - 1))] += 1.0f;
    for (int i = 0; i < kBins; ++i)
      hx[i] = lo + (i + 0.5f) * bin, hy[i] /= n * bin;
    std::vector<float> cx(kCurve), pdf(kCurve), cdf(kCurve);
    for (int i = 0; i < kCurve; ++i) {
      const float x = lo + i * range / (kCurve - 1), z = (x - mean) / sd;
      cx[i] = x;
      pdf[i] = std::exp(-0.5f * z * z) / (sd * std::sqrt(2.0f * std::numbers::pi_v<float>));
      cdf[i] = static_cast<float>(std::upper_bound(kept.begin(), kept.end(), x) - kept.begin()) / n;
    }
    const float ymax = std::max(*std::max_element(hy.begin(), hy.end()), *std::max_element(pdf.begin(), pdf.end())) * 1.15f;

    if (ImPlot::BeginPlot("##Distribution", ImVec2(-1, kit::em(22.0f)))) {
      ImPlot::SetupAxes("值", "密度");
      ImPlot::SetupAxisLimits(ImAxis_X1, lo, hi, ImPlotCond_Always);
      ImPlot::SetupAxisLimits(ImAxis_Y1, 0, ymax, ImPlotCond_Always);
      ImPlot::SetupAxis(ImAxis_Y2, "CDF", ImPlotAxisFlags_AuxDefault);
      ImPlot::SetupAxisLimits(ImAxis_Y2, 0, 1.05, ImPlotCond_Always);
      ImPlot::SetNextFillStyle(kit::theme::fade(kit::theme::kGrab, 0.4f));
      ImPlot::PlotBars("直方", hx.data(), hy.data(), kBins, bin * 0.9);
      ImPlot::SetNextLineStyle(kit::kStratCol, 2.0f);
      ImPlot::PlotLine("拟合正态 PDF", cx.data(), pdf.data(), kCurve);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      ImPlot::SetNextLineStyle(kit::theme::kAcc, 2.0f);
      ImPlot::PlotLine("经验 CDF", cx.data(), cdf.data(), kCurve);
      ImPlot::EndPlot();
    }
  }

  kit::section("两端");
  const float half = (ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ItemSpacing.x) * 0.5f;
  std::vector<size_t> rank(values.size()); // 值降序
  std::iota(rank.begin(), rank.end(), size_t{0});
  std::ranges::stable_sort(rank, std::greater{}, [&](size_t i) { return values[i]; });
  const auto top = [&](const char *id, const char *title, const ImVec4 &c, bool desc) {
    begin_panel(id, kit::Tone::Light, ImVec2(half, kit::em(15.5f)));
    ImGui::TextColored(c, "%s", title);
    for (size_t k = 0, n = std::min<size_t>(10, rank.size()); k < n; ++k) {
      const size_t i = rank[desc ? k : rank.size() - 1 - k];
      ImGui::Text("%zu. %s: %.2f", k + 1, names[i].c_str(), values[i]);
    }
    kit::end_panel();
  };
  top("Top10", "最高 10", kit::kUp, true);
  ImGui::SameLine();
  top("Bottom10", "最低 10", kit::kDn, false);
}

// 饼图: 各类的只数
void pie(const char *id, const std::vector<CatCount> &cs, float height, double radius) {
  if (cs.empty() || !ImPlot::BeginPlot(id, ImVec2(-1, height)))
    return;
  std::vector<const char *> labels;
  std::vector<float> counts;
  for (const CatCount &c : cs)
    labels.push_back(c.label.c_str()), counts.push_back(static_cast<float>(c.count));
  ImPlot::PlotPieChart(labels.data(), counts.data(), static_cast<int>(counts.size()), 0.5, 0.5, radius);
  ImPlot::EndPlot();
}

// 分类列的截面分析: 全体饼图 + 分板块饼图 (两列). 行 = 表格的视图
void cat_analysis(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, const TabAssetState &ui, const Frame &quotes, const Column &col) {
  std::vector<std::string> cats, codes;
  for (const size_t id : ui.cells.val().ids) {
    const Row r = make_row(asset_data, stock_info, quotes, id);
    cats.emplace_back(col.text(r));
    codes.push_back(r.a.asset_code);
  }
  if (cats.empty()) {
    ImGui::TextDisabled("无有效数据");
    return;
  }

  kit::section("全体");
  pie("##OverallPie", counts_of(cats), kit::em(15.5f), 0.4);

  kit::section("分板块");
  constexpr int kPerRow = 2;
  const float w = (ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ItemSpacing.x) / kPerRow;
  size_t i = 0;
  for (const auto &[board, cs] : by_board(codes, cats)) {
    if (i % kPerRow != 0)
      ImGui::SameLine();
    begin_panel(("BoardPie_" + std::to_string(i++)).c_str(), kit::Tone::Light, ImVec2(w, kit::em(14.0f)));
    ImGui::TextDisabled("%s", board.c_str());
    pie("##BoardPie", counts_of(cs), kit::em(11.0f), 0.35);
    kit::end_panel();
  }
}

} // namespace

// 截面分析: 表格里点中的列 (统计页), 按列的种类分派
void cross_section(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, const TabAssetState &ui, const Frame &quotes) {
  const int ci = ui.selected_column_idx;
  if (ci < 0) {
    ImGui::TextDisabled("点表里任一格: 看该列的截面分析");
    return;
  }
  assert(ci < static_cast<int>(kColumns.size()));
  const Column &col = kColumns[ci];
  const std::string &t = col.col.tip.empty() ? col.col.name : col.col.tip;
  ImGui::TextUnformatted(t.c_str(), t.c_str() + std::min(t.find('\n'), t.size()));
  ImGui::Separator();
  switch (col.kind) {
  case Kind::Text:
    ImGui::TextDisabled("文本列, 无截面分析.");
    break;
  case Kind::Cat:
    cat_analysis(asset_data, stock_info, ui, quotes, col);
    break;
  case Kind::Number:
    numeric_analysis(asset_data, stock_info, ui, quotes, col);
    break;
  case Kind::Spark:
    ImGui::TextDisabled("走势列, 无截面分析.");
    break;
  }
}

} // namespace market::gui::detail
