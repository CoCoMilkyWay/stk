#include "imgui.h"
#include "implot.h"
#include "market/gui/tab/asset/Common.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <functional>
#include <map>
#include <numbers>
#include <span>
#include <utility>

namespace market::gui::detail {

namespace {

constexpr int kBins = 100, kCurve = 200;

// 升序。在线矩避免常数列在累计时引入方差。
AssetStats::Board stats_of(const std::string &name, std::span<const double> values) {
  assert(!values.empty());
  const size_t mid = values.size() / 2;
  double mean = 0, sq = 0;
  size_t n = 0;
  for (double x : values) {
    const double d = x - mean;
    mean += d / static_cast<double>(++n);
    sq += d * (x - mean);
  }
  return {name, mean, n % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2, std::sqrt(sq / static_cast<double>(n)), n};
}

void distribution(AssetStats &s, std::span<const double> values) {
  const size_t cut = values.size() / 20;
  const auto kept = values.subspan(cut, values.size() - 2 * cut);
  s.lo = kept.front(), s.hi = kept.back(), s.bin = (s.hi - s.lo) / kBins;
  const auto st = stats_of({}, kept);
  if (!(s.bin > 0 && st.sd > 0))
    return;
  const double n = static_cast<double>(st.n);
  s.hx.resize(kBins), s.hy.resize(kBins);
  for (double v : kept)
    ++s.hy[std::min(static_cast<size_t>((v - s.lo) / s.bin), size_t{kBins - 1})];
  for (size_t i = 0; i < kBins; ++i) {
    s.hx[i] = s.lo + (static_cast<double>(i) + 0.5) * s.bin;
    s.hy[i] /= n * s.bin;
  }
  size_t le = 0;
  for (int i = 0; i < kCurve; ++i) {
    const double x = std::lerp(s.lo, s.hi, static_cast<double>(i) / (kCurve - 1));
    while (le < kept.size() && kept[le] <= x)
      ++le;
    const double z = (x - st.mean) / st.sd;
    s.cx.push_back(x);
    s.pdf.push_back(std::exp(-0.5 * z * z) / (st.sd * std::sqrt(2 * std::numbers::pi)));
    s.cdf.push_back(static_cast<double>(le) / n);
  }
  s.ymax = std::max(std::ranges::max(s.hy), std::ranges::max(s.pdf)) * 1.15;
}

// 数值直接读表的排序键。一次稳定排序同时定两端、板块中位与经验分布。
AssetStats numbers(const data::asset::Asset &asset, const data::asset::StockInfos &stocks, const AssetCells &cells, int col) {
  AssetStats s;
  struct Point {
    double value;
    size_t id;
  };
  std::vector<Point> pts;
  pts.reserve(cells.rows());
  for (size_t i = 0; i < cells.rows(); ++i)
    if (const double x = cells.row(i)[col].key; std::isfinite(x))
      pts.push_back({x, cells.ids[i]});
  if (pts.empty())
    return s;
  std::ranges::stable_sort(pts, std::greater{}, &Point::value);
  const auto end = [&](const Point &p) -> AssetStats::End {
    const auto &a = asset.items[p.id];
    const auto *info = find_info(a, stocks);
    return {info && !info->name.empty() ? info->name : a.asset_code, p.value};
  };
  for (size_t i = 0; i < std::min<size_t>(10, pts.size()); ++i) {
    s.top.push_back(end(pts[i]));
    s.bottom.push_back(end(pts[pts.size() - i - 1]));
  }
  std::map<std::string, std::vector<double>> boards;
  std::vector<double> values;
  values.reserve(pts.size());
  for (auto it = pts.rbegin(); it != pts.rend(); ++it) {
    values.push_back(it->value);
    if (const auto b = rule::board_of(asset.items[it->id].asset_code); b != rule::kBoardNone)
      boards[rule::kBoardDefs[b].name].push_back(it->value);
  }
  for (const auto &[name, v] : boards)
    s.boards.push_back(stats_of(name, v));
  distribution(s, values);
  return s;
}

// 分类按完整语义取名, 不读截短或留白的格文本 (如正常 / 在市)。
AssetStats categories(const data::asset::Asset &asset, const data::asset::StockInfos &stocks, const AssetCells &cells, const Column &col) {
  assert(!col.part && col.text);
  using Counts = std::map<std::string, size_t>;
  std::map<std::string, Counts> boards;
  Counts all;
  for (size_t id : cells.ids) {
    const auto &a = asset.items[id];
    const std::string label(col.text({a, find_info(a, stocks), asset.asset_stats[id], {}}));
    if (label.empty())
      continue;
    ++all[label];
    if (const auto b = rule::board_of(a.asset_code); b != rule::kBoardNone)
      ++boards[rule::kBoardDefs[b].name][label];
  }
  AssetStats s;
  const auto add = [&](const std::string &name, const Counts &counts) {
    using Entry = std::pair<std::string, size_t>;
    std::vector<Entry> order(counts.begin(), counts.end());
    std::ranges::stable_sort(order, std::greater{}, &Entry::second);
    auto &pie = s.pies.emplace_back();
    pie.name = name;
    for (auto &[label, count] : order) {
      pie.labels.push_back(std::move(label));
      pie.counts.push_back(static_cast<float>(count));
    }
  };
  if (!all.empty())
    add({}, all);
  for (const auto &[name, counts] : boards)
    add(name, counts);
  return s;
}

void numeric_analysis(const AssetStats &data) {
  if (data.top.empty()) {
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
    for (const auto &s : data.boards) {
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      ImGui::Text("%s", s.name.c_str());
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
  if (data.hx.empty()) {
    ImGui::TextDisabled("单一取值: %g", data.lo);
  } else {
    if (ImPlot::BeginPlot("##Distribution", ImVec2(-1, kit::em(22.0f)))) {
      ImPlot::SetupAxes("值", "密度");
      ImPlot::SetupAxisLimits(ImAxis_X1, data.lo, data.hi, ImPlotCond_Always);
      ImPlot::SetupAxisLimits(ImAxis_Y1, 0, data.ymax, ImPlotCond_Always);
      ImPlot::SetupAxis(ImAxis_Y2, "CDF", ImPlotAxisFlags_AuxDefault);
      ImPlot::SetupAxisLimits(ImAxis_Y2, 0, 1.05, ImPlotCond_Always);
      ImPlot::SetNextFillStyle(kit::theme::fade(kit::theme::kGrab, 0.4f));
      ImPlot::PlotBars("直方", data.hx.data(), data.hy.data(), kBins, data.bin * 0.9);
      ImPlot::SetNextLineStyle(kit::kStratCol, 2.0f);
      ImPlot::PlotLine("拟合正态 PDF", data.cx.data(), data.pdf.data(), kCurve);
      ImPlot::SetAxes(ImAxis_X1, ImAxis_Y2);
      ImPlot::SetNextLineStyle(kit::theme::kAcc, 2.0f);
      ImPlot::PlotLine("经验 CDF", data.cx.data(), data.cdf.data(), kCurve);
      ImPlot::EndPlot();
    }
  }

  kit::section("两端");
  const float half = (ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ItemSpacing.x) * 0.5f;
  const auto top = [&](const char *id, const char *title, const ImVec4 &c, const std::vector<AssetStats::End> &rows) {
    begin_panel(id, kit::Tone::Light, ImVec2(half, kit::em(15.5f)));
    ImGui::TextColored(c, "%s", title);
    for (size_t k = 0; k < rows.size(); ++k)
      ImGui::Text("%zu. %s: %.2f", k + 1, rows[k].name.c_str(), rows[k].value);
    kit::end_panel();
  };
  top("Top10", "最高 10", kit::kUp, data.top);
  ImGui::SameLine();
  top("Bottom10", "最低 10", kit::kDn, data.bottom);
}

void pie(const char *id, const AssetStats::Pie &cs, float height, double radius) {
  if (!ImPlot::BeginPlot(id, ImVec2(-1, height)))
    return;
  std::vector<const char *> labels;
  labels.reserve(cs.labels.size());
  for (const auto &label : cs.labels)
    labels.push_back(label.c_str());
  ImPlot::PlotPieChart(labels.data(), cs.counts.data(), static_cast<int>(cs.counts.size()), 0.5, 0.5, radius);
  ImPlot::EndPlot();
}

void cat_analysis(const AssetStats &data) {
  if (data.pies.empty()) {
    ImGui::TextDisabled("无有效数据");
    return;
  }
  kit::section("全体");
  pie("##OverallPie", data.pies.front(), kit::em(15.5f), 0.4);

  kit::section("分板块");
  constexpr int kPerRow = 2;
  const float w = (ImGui::GetContentRegionAvail().x - ImGui::GetStyle().ItemSpacing.x) / kPerRow;
  for (size_t i = 0; i + 1 < data.pies.size(); ++i) {
    const auto &cs = data.pies[i + 1];
    if (i % kPerRow != 0)
      ImGui::SameLine();
    begin_panel(("BoardPie_" + std::to_string(i)).c_str(), kit::Tone::Light, ImVec2(w, kit::em(14.0f)));
    ImGui::TextDisabled("%s", cs.name.c_str());
    pie("##BoardPie", cs, kit::em(11.0f), 0.35);
    kit::end_panel();
  }
}

} // namespace

// 截面分析: 表格里点中的列 (统计页), 按列的种类分派
void cross_section(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, TabAssetState &ui) {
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
  const AssetStatsKey key{col.part ? ui.cells.gen : ui.cells.full.gen, ci};
  switch (col.kind) {
  case Kind::Text:
    ImGui::TextDisabled("文本列, 无截面分析.");
    break;
  case Kind::Cat:
    ui.stats.update(key, [&](AssetStats &s) { s = categories(asset_data, stock_info, ui.cells.val(), col); });
    cat_analysis(ui.stats.val);
    break;
  case Kind::Number:
    ui.stats.update(key, [&](AssetStats &s) { s = numbers(asset_data, stock_info, ui.cells.val(), ci); });
    numeric_analysis(ui.stats.val);
    break;
  case Kind::Spark:
    ImGui::TextDisabled("走势列, 无截面分析.");
    break;
  }
}

} // namespace market::gui::detail
