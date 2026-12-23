#include "data/engine/asset/Asset.hpp"
#include "data/gui/tab/encode/Common.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <string>
#include <vector>

namespace data::gui::detail {

namespace {

// Board 列表头的说明: 板块表逐行 (名 + 代码前缀)
const std::string &board_tip() {
  static const std::string tip = [] {
    std::string s = "板块\n由代码前缀判定:";
    for (int b = rule::kBoardNone + 1; b < rule::kBoardCount; ++b)
      s += std::string("\n") + rule::kBoardDefs[b].name + " " + rule::kBoardDefs[b].pre;
    return s;
  }();
  return tip;
}

// Archives / Orders 两个页签走同一段渲染, 差别只在取哪一组计数.
struct MissingDim {
  size_t asset::Asset::AssetStats::*count;
  std::vector<base::Ymd> asset::Asset::AssetStats::*sample;
};
constexpr MissingDim kArchiveDim{&asset::Asset::AssetStats::archive_missing, &asset::Asset::AssetStats::archive_missing_sample};
constexpr MissingDim kOrderDim{&asset::Asset::AssetStats::orders_missing, &asset::Asset::AssetStats::orders_missing_sample};

void scan_assets(GapRows &view, const asset::Asset &asset, const MissingDim &dim) {
  view.rows.clear();
  view.asset_days = 0;
  for (size_t id = 0; id < asset.asset_stats.size(); ++id)
    if (const size_t n = asset.asset_stats[id].*(dim.count)) {
      view.rows.push_back(id);
      view.asset_days += n;
    }
}

} // namespace

void asset_table(const char *table_id, const asset::Asset &asset, GapTable<GapRows> &table, GapSource source, const char *what) {
  const MissingDim &dim = source == GapSource::Archive ? kArchiveDim : kOrderDim;
  table.scan.update(asset.generation, [&](GapRows &view) { scan_assets(view, asset, dim); });
  const GapRows &view = table.scan.val;

  ImGui::Text("缺失:");
  ImGui::SameLine();
  if (view.rows.empty()) {
    ImGui::TextColored(kit::theme::kOk, "无 — 在市资产的每个交易日都有%s", what);
    return;
  }
  ImGui::TextColored(kit::theme::kWarn, "%zu 只资产, %zu 资产日", view.rows.size(), view.asset_days);
  ImGui::TextDisabled("已上市、未停牌的交易日里没有%s的", what);

  ImGui::Spacing();

  if (ImGui::BeginTable(table_id, 5,
                        ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SizingFixedFit |
                            ImGuiTableFlags_Resizable | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, kit::em(25.0f)))) {
    ImGui::TableSetupColumn("资产");
    ImGui::TableSetupColumn("简称");
    ImGui::TableSetupColumn("板块");
    ImGui::TableSetupColumn("缺失", ImGuiTableColumnFlags_DefaultSort |
                                        ImGuiTableColumnFlags_PreferSortDescending);
    ImGui::TableSetupColumn("日期", ImGuiTableColumnFlags_NoSort | ImGuiTableColumnFlags_WidthStretch);
    ImGui::TableSetupScrollFreeze(1, 1);

    const kit::Head heads[] = {{"资产", "资产代码\n格式: 代码.交易所 (如 600000.SH)"},
                               {"简称", "公司简称\n来源: 基本面 (cn_stock_instruments); 查不到就留空"},
                               {"板块", board_tip().c_str()},
                               {"缺失", "回测区间内缺失的交易日数\n分母是该资产已上市未退市且未停牌的交易日"},
                               {"日期", "缺失日期 (只列前若干个)"}};
    kit::head_row(5, [&](int c) { return heads[c]; });

    const auto &rows = sorted_rows(table, [&](size_t id, int col) -> kit::SheetKey {
      const asset::Item &item = asset.items[id];
      switch (col) {
      case 0:
        return item.asset_code;
      case 1:
        return item.asset_name;
      case 2:
        return rule::board_of(item.asset_code);
      default:
        return asset.asset_stats[id].*(dim.count);
      }
    });

    for (const size_t id : rows) {
      const asset::Item &item = asset.items[id];
      const asset::Asset::AssetStats &stats = asset.asset_stats[id];
      const size_t missing = stats.*(dim.count);
      const std::vector<base::Ymd> &sample = stats.*(dim.sample);

      ImGui::TableNextRow();
      ImGui::TableNextColumn();
      ImGui::TextUnformatted(item.code_ex().c_str());

      ImGui::TableNextColumn();
      if (item.asset_name.empty())
        ImGui::TextDisabled("%s", base::kNa);
      else
        ImGui::TextUnformatted(item.asset_name.c_str());

      ImGui::TableNextColumn();
      ImGui::TextUnformatted(rule::kBoardDefs[rule::board_of(item.asset_code)].name);

      ImGui::TableNextColumn();
      ImGui::TextColored(kit::theme::kWarn, "%zu / %zu", missing, stats.expected_days);

      ImGui::TableNextColumn();
      std::string dates;
      for (const base::Ymd d : sample) {
        if (!dates.empty())
          dates += "  ";
        dates += base::dense(d);
      }
      if (missing > sample.size())
        dates += "  另 " + std::to_string(missing - sample.size()) + " 天";
      ImGui::TextUnformatted(dates.c_str());
    }

    ImGui::EndTable();
  }
}

} // namespace data::gui::detail
