#include "features/gui/Common.hpp" // 作用域条 / 账目着色
#include "features/gui/table/Common.hpp"
#include "features/schema/Integrity.hpp"
#include "features/store/Lib.hpp"
#include "imgui_internal.h" // TableSetColumnWidthAutoAll (强制列宽贴合)
#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <mutex>
#include <string_view>

namespace features::gui {

namespace {

// 行底色 = cat_l1 哈希色 (同色同组)
ImU32 cat_color(std::string_view cat) {
  uint32_t h = 2166136261u;
  for (const char c : cat)
    h = (h ^ static_cast<unsigned char>(c)) * 16777619u;
  float r, g, b;
  ImGui::ColorConvertHSVtoRGB(static_cast<float>(h % 360u) / 360.0f, 0.45f, 0.95f, r, g, b);
  return ImGui::GetColorU32(ImVec4(r, g, b, 0.15f));
}

} // namespace

const char *effective_cat2(const ColMeta &f, const app::Preview::Cell &cell) {
  const char *c = cat2_of(f, cell.integrity);
  return c ? c : detail::kCat2Unknown;
}

void filtered_feature_indices(const Feature &feature, const app::Preview &pv, std::vector<int> &out) {
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  detail::filter_rows(feature, pv, out);
}

void render_tab_table(state::SharedData &data, const app::Preview &pv, TabTableState &ui) {
  using namespace detail;
  Feature &feature = data.feature;
  Feature::Selection &sel = feature.selection;
  render_scope(data);
  filter_bar(sel);

  // ---- 3. 特征 (持 preview 锁覆盖 过滤 + 排序 + 行循环: 三者都读 cells; worker 只在块末短锁发布, 不会长等) ----
  const size_t level = static_cast<size_t>(sel.selected_level);
  const auto &features = feature.meta().features[level];
  const LibId lib = sel.lib();
  std::lock_guard<std::mutex> preview_lock(pv.mutex);
  const auto row = [&](int i) { return make_row(feature, pv, {lib, static_cast<uint8_t>(level), static_cast<uint16_t>(i)}, &sel); };
  auto &rows = ui.rows;
  auto &view = ui.view;
  filter_rows(feature, pv, rows);

  ImGui::TextColored(kit::theme::kAcc, "3. 特征");
  ImGui::SameLine(0, kit::em(1.0f));
  ImGui::Text("显示 %zu / %zu", rows.size(), features.size());
  if (pv.busy()) { // 构建进度 (免锁读原子)
    ImGui::SameLine();
    ImGui::TextDisabled("(预览 %zu / %zu)", pv.done.load(std::memory_order_relaxed), pv.total.load(std::memory_order_relaxed));
  }

  // 基序变了 (档 / 层 / 过滤行集) → 列宽贴合窗 (5 帧, 递减后 4→1 共 4 帧全行提交: 喂测量 / 请求 ×2 / 落定)
  if (ui.order.update({sel.tier, sel.selected_level, rows}, [&](std::vector<int> &out) { out = base_order(rows, features, feature.meta().deps[level]); }))
    ui.fit_frames = 5;

  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  const float table_height = std::max(ImGui::GetContentRegionAvail().y - ImGui::GetFrameHeightWithSpacing(), ImGui::GetFrameHeight());
  const int n_cols = static_cast<int>(kColumns.size());
  if (ImGui::BeginTable("FeatureTable", n_cols,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY | ImGuiTableFlags_ScrollX | ImGuiTableFlags_Resizable |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, table_height))) {
    // 定宽列: WidthFixed + NoResize + 初始宽 → 自动贴合恒取初始宽 (TableGetColumnWidthAuto); 含表头 + 排序箭头
    for (const Column &c : kColumns)
      ImGui::TableSetupColumn(c.name,
                              ImGuiTableColumnFlags_WidthFixed | (c.sort ? 0 : ImGuiTableColumnFlags_NoSort) | (c.width ? ImGuiTableColumnFlags_NoResize : 0),
                              c.width ? std::max(c.width(), text_width(c.name) + ImGui::GetFontSize()) : 0.0f);
    ImGui::TableSetupScrollFreeze(0, 1);

    // 贴合窗全程全行提交, 但只在中段两帧真正请求贴合: 请求用的是上一帧的测量 —— 若上一帧是 clipper 帧
    // (只量到视野内行), 列宽会先缩窄再弹回 (肉眼抽搐). 首帧先把全行喂进测量, 尾帧让最后一次请求在全量测量下落定
    if (ui.fit_frames > 0)
      if (const int left = --ui.fit_frames; left == 2 || left == 3)
        ImGui::TableSetColumnWidthAutoAll(ImGui::GetCurrentTable());

    kit::head_row(n_cols, [](int k) { return kit::Head{kColumns[k].name, kColumns[k].tip}; });
    // 行序: 基序; 选了列 → 组内 (组 = cat_l1, 同基序的组序) 按该列稳定排序 (平局保基序)
    view = ui.order.val;
    const kit::SheetSort so = kit::sheet_sort();
    kit::sheet_order(view, so, [&](int i) { return kColumns[so.col].sort(row(i)); }, [&](int i) { return std::string_view(features[i].cat_l1); });

    const auto render_row = [&](int idx) {
      const Row r = row(idx);
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, cat_color(r.f.cat_l1));
      ImGui::PushID(idx);
      for (const Column &c : kColumns) {
        ImGui::TableNextColumn();
        if (&c == &kColumns[0] && sel.picked.contains(r.ref)) // 选中行 (盖在分类底色上)
          kit::sel_row();
        c.draw(r);
      }
      ImGui::PopID();
    };
    if (ui.fit_frames > 0) {
      for (const int idx : view) // 贴合帧: 全行提交 (视野外行的列宽也要量到; 迷你图列占位早退, 便宜)
        render_row(idx);
    } else {
      ImGuiListClipper clipper; // 等高行 → 只提交视野内行 (几百行表格的主滚动开销就在这)
      clipper.Begin(static_cast<int>(view.size()));
      while (clipper.Step())
        for (int i = clipper.DisplayStart; i < clipper.DisplayEnd; ++i)
          render_row(view[i]);
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();

  if (ImGui::Button("清空", kit::btn_size()))
    sel.picked.clear();
  if (!sel.picked.empty()) {
    ImGui::SameLine();
    ImGui::TextDisabled("已选 %zu", sel.picked.size());
    if (ImGui::IsItemHovered()) {
      kit::Card card{.title = "已选的列"};
      for (const ColRef &c : sel.picked)
        card.row(feature.meta(c).code, store::lib_name(c.lib) + " " + level_name(c.level));
      card.show();
    }
  }
}

} // namespace features::gui
