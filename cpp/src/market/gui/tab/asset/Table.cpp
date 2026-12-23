#include "beta/app/hub/RiskHub.hpp"
#include "beta/gui/widget/RiskBadge.hpp"
#include "features/engine/store/file/Pools.hpp"
#include "imgui.h"
#include "imgui_internal.h" // TableGetHoveredRow / TableGetRowIndex
#include "market/app/hub/MarketHub.hpp"
#include "market/gui/tab/asset/Common.hpp"
#include "shared/gui/chart/Palette.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/AssetFilter.hpp" // 筛选控件 (与 OrderFlow 共用)
#include "shared/gui/widget/Tip.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <map>

namespace market::gui::detail {

constexpr ImVec4 kHoverCol = kit::theme::fade(kit::theme::kSel, 0.6f); // 悬停列的格底 (统计页)

constexpr int kColName = 1; // 简称列 (名前挂风控标志)

// 过滤条: 搜索 / ST / 在市 / 板块 / 行业 + 列出数 + 截面色图例 + 右栏开关
void filter_bar(TabAssetState &ui, const std::vector<data::asset::Item> &assets, const data::asset::StockInfos &stock_info) {
  ImGui::SetNextItemWidth(kit::em(15.5f));
  if (ImGui::InputTextWithHint("##Search", "搜代码 / 名称 / 拼音首字母…", ui.search_buf.data(), ui.search_buf.size()))
    ui.filter.search = ui.search_buf.data();

  // ST/Listed/Board: 与 Features → OrderFlow 共用控件 (shared/gui/widget/AssetFilter.hpp).
  // ST 只有 0..2 (st_level 口径, 无退市整理期一级); Listed 看 out_date 是否为 0
  ImGui::SameLine();
  kit::assetfilter::common_filters("Assets", false, ui.filter.st, ui.filter.listed, ui.filter.board);

  // 行业维自绘: 这里的键是字符串行业码 ind_code, 与 OrderFlow 的数字 SW2021 ID
  // 不同源, 且选项要从当前 stock_info 动态扫出来
  ui.industries.update(stock_info.size(), [&](std::vector<std::pair<std::string, std::string>> &o) {
    std::map<std::string, std::string> ind_map; // code -> name
    for (const data::asset::Item &asset : assets)
      if (const data::asset::StockInfo *info = find_info(asset, stock_info); info && !info->ind_code.empty())
        ind_map[info->ind_code] = info->ind_name;
    o.clear();
    for (const auto &[code, name] : ind_map)
      o.emplace_back(code, name.empty() ? code : name);
  });
  ImGui::SameLine();
  kit::assetfilter::multi_select_combo("行业##IndFilter", ui.industries.val, ui.filter.industry);

  ImGui::SameLine();
  ImGui::TextDisabled("%zu / %zu", ui.cells.val().ids.size(), assets.size());
  if (ImGui::IsItemHovered())
    kit::tip("列出 / 全部");

  ImGui::SameLine();
  ImGui::BeginGroup();
  ImGui::TextColored(kit::band_col(0.0, 1.f), "■");
  ImGui::SameLine(0, 0);
  ImGui::TextColored(kit::band_col(0.5, 1.f), "■");
  ImGui::SameLine(0, 0);
  ImGui::TextColored(kit::band_col(1.0, 1.f), "■");
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    kit::tip("名次底色: 绿 = 好, 红 = 差\n"
             "• 只铺最好 / 最差各 20%%, 中间留空\n"
             "• 估值越便宜越绿, 股息 / 总市值 / 在市越大越绿");

  ImGui::SameLine();
  if (kit::toggle_btn("右栏", ui.show_right_panel))
    ui.show_right_panel = !ui.show_right_panel;
}

// 资产表: 只画可见的行 (clipper; 走势格可见才算, 日轴 days); 点行 = 选中 (Quotes 看它), Statistics 页再切截面分析的列
void data_table(const data::asset::Asset &asset_data, const data::asset::StockInfos &stock_info, TabAssetState &ui, const app::MarketHub &mk, const std::vector<base::Ymd> &days,
                const beta::app::RiskHub &risk) {
  const Frame &quotes = mk.now();
  const int n_cols = static_cast<int>(kColumns.size());
  const ImGuiTableFlags flags = kit::kSheetFlags | ImGuiTableFlags_Sortable | ImGuiTableFlags_ScrollX | ImGuiTableFlags_ScrollY | ImGuiTableFlags_Reorderable |
                                ImGuiTableFlags_NoSavedSettings;

  if (!ImGui::BeginTable("AssetsTable", n_cols, flags))
    return;

  for (int ci = 0; ci < n_cols; ++ci)
    if (kColumns[ci].kind == Kind::Spark)
      spark_column(kColumns[ci].col.name.c_str());
    else
      ImGui::TableSetupColumn(kColumns[ci].col.name.c_str(), ci == 0 ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortAscending
                                                                     : 0);
  ImGui::TableSetupScrollFreeze(0, 1);
  kit::head_row(n_cols, [](int c) { return kColumns[c].col.head(); });

  ui.sort = kit::sheet_sort(); // 重排在 fill_order 里, 只在键变时做一次
  sync_view(ui, asset_data, stock_info, mk, days);
  const AssetCells &cs = ui.cells.val();
  const std::vector<size_t> &order = ui.order.val;
  const int hovered_col = ImGui::TableGetHoveredColumn();
  const int hovered_row = ImGui::TableGetHoveredRow(); // 上帧的表行号 (0 = 表头; clipper 下 = 本帧第几个交的行)
  size_t hit = SIZE_MAX;                               // 悬停行 (cells 的行下标)
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(order.size()));
  while (clip.Step())
    for (int i = clip.DisplayStart; i < clip.DisplayEnd; ++i) {
      const size_t at = order[static_cast<size_t>(i)], id = cs.ids[at];
      ImGui::TableNextRow();
      if (ImGui::TableGetRowIndex() == hovered_row)
        hit = at;
      for (int ci = 0; ci < n_cols; ++ci) {
        const bool vis = ImGui::TableSetColumnIndex(ci);
        if (ci == 0 && ui.selected_asset == static_cast<int>(id))
          kit::sel_row();
        const Column &c = kColumns[ci];
        const kit::SheetCell &x = cs.row(at)[ci];
        const bool on_mark = ci == kColName && beta::gui::risk_mark(risk.find(features::store::kAllPoolName, static_cast<uint32_t>(id))); // 名前的风控标志 (全市场标定)
        if (c.kind != Kind::Spark)
          draw_cell(x, c.kind == Kind::Number ? cs.cw[static_cast<size_t>(ci)] : x.text.w);
        else if (vis)
          spark_draw(ui.spark, quotes.of({kStock, static_cast<uint32_t>(id)}, quote::Depth::Tail));
        if (!ui.quotes_page && hovered_col == ci) // 点格切截面分析的列: 盖过名次底色
          ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, ImGui::GetColorU32(kHoverCol));
        if (c.hover && !on_mark && ImGui::IsItemHovered()) // StockInfo 现查 (基本面可能整体重载, 不缓存指针)
          c.hover(make_row(asset_data, stock_info, quotes, id));
      }
    }

  // 左键点行内任意处 (格子的文字 / 内边距 / 边框都算) 即点该行: 行 = 表的行背景带 (上下相接无缝), 列 = 列区 (左右相接无缝); 滚动条不算
  const ImRect inner = ImGui::GetCurrentWindow()->InnerClipRect;
  if (ImGui::IsMouseClicked(ImGuiMouseButton_Left) && ImGui::IsWindowHovered() && inner.Contains(ImGui::GetMousePos()) && hit != SIZE_MAX &&
      hovered_col >= 0 && hovered_col < n_cols) {
    ui.selected_asset = static_cast<int>(cs.ids[hit]);
    ui.show_right_panel = true;
    if (!ui.quotes_page)
      ui.selected_column_idx = ui.selected_column_idx == hovered_col ? -1 : hovered_col;
  }

  ImGui::EndTable();
}

} // namespace market::gui::detail
