#include "imgui.h"
#include "market/gui/tab/asset/Common.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Tip.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <array>
#include <cstdio>

namespace market::gui::detail {

namespace {

// ---- 公告页 (选中标的; 月件 data/engine/asset/Notice.hpp): 类按钮 (左键开关 / 右键只看该类) + 标题搜索 → 按月分段的列表; 双击一行 = 浏览器开附件 ----
using data::asset::NoticeCat;

void notice_bar(TabAssetState &ui, const std::vector<data::asset::Notice> &all) {
  std::array<size_t, data::asset::kNoticeCats> count{};
  for (const data::asset::Notice &n : all)
    ++count[static_cast<size_t>(n.cat)];
  for (size_t c = 0; c < data::asset::kNoticeCats; ++c) {
    const NoticeCat cat = static_cast<NoticeCat>(c);
    const bool on = ui.notice_cats & notice_bit(cat);
    if (c)
      ImGui::SameLine(0, 2);
    char label[48];
    std::snprintf(label, sizeof(label), "%s %zu##notice%zu", data::asset::notice_def(cat).name, count[c], c);
    if (kit::toggle_btn(label, on, count[c] == 0, on ? &notice_col(cat) : nullptr))
      ui.notice_cats ^= notice_bit(cat);
    if (ImGui::IsItemClicked(ImGuiMouseButton_Right))
      ui.notice_cats = ui.notice_cats == notice_bit(cat) ? kNoticeAll : notice_bit(cat);
    if (ImGui::IsItemHovered())
      kit::tip("%s\n• 左键 = 显示 / 隐藏; 右键 = 只看这一类 (再点 = 全部)", data::asset::notice_def(cat).desc);
  }
  ImGui::SetNextItemWidth(-FLT_MIN);
  kit::input_text("##noticeSearch", ui.notice_search, "搜索标题");
}

void notice_row(const data::asset::Notice &n, size_t i) {
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  ImGui::PushID(static_cast<int>(i));
  char day[8];
  std::snprintf(day, sizeof(day), "%02d-%02d", base::month_of(n.d), base::mday_of(n.d));
  ImGui::PushStyleColor(ImGuiCol_Text, kit::theme::kSub);
  ImGui::Selectable(day, false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowDoubleClick);
  ImGui::PopStyleColor();
  ImGui::PopID();
  notice_hover(n);
  ImGui::TableSetColumnIndex(1);
  ImGui::TextColored(notice_col(n.cat), "%s", data::asset::notice_def(n.cat).name);
  ImGui::TableSetColumnIndex(2);
  const bool loud = n.cat == NoticeCat::Risk, faint = n.cat == NoticeCat::Routine;
  ImGui::PushStyleColor(ImGuiCol_Text, loud ? kit::theme::kBad : faint ? kit::theme::kDim
                                                                       : kit::theme::kText);
  ImGui::TextUnformatted(n.title.c_str());
  ImGui::PopStyleColor();
}

} // namespace

void notice_page(TabAssetState &ui, const data::asset::Asset &asset, const data::asset::Info &info) {
  if (ui.selected_asset < 0) {
    ImGui::TextDisabled("点表里一行: 看该股公告");
    return;
  }
  const data::asset::Item &a = asset.items[static_cast<size_t>(ui.selected_asset)];
  const std::string &code = info.codes[a.asset_id];
  Notices &ns = ui.stock.notices;
  notices_of(ns, code, info.events.seq);
  const std::vector<data::asset::Notice> &all = ns.val;
  ui.notice_rows.update({ns.gen, ui.notice_cats, ui.notice_search}, [&](std::vector<int64_t> &rows) {
    rows.clear();
    base::Ym m = 0;
    for (size_t i = 0; i < all.size(); ++i) {
      const data::asset::Notice &n = all[i];
      if (!(ui.notice_cats & notice_bit(n.cat)) || (!ui.notice_search.empty() && n.title.find(ui.notice_search) == std::string::npos))
        continue;
      if (const base::Ym nm = base::ym_of(n.d); nm != m)
        rows.push_back(-(m = nm));
      rows.push_back(static_cast<int64_t>(i));
    }
  });

  const data::asset::StockInfo *info_s = find_info(a, info.stocks);
  ImGui::Text("%s  %s", info_s && !info_s->name.empty() ? info_s->name.c_str() : "-", code.c_str());
  ImGui::SameLine();
  ImGui::TextDisabled("  共 %zu 条", all.size());
  if (all.empty()) {
    ImGui::TextDisabled("无公告 (公告月件随每轮同步构建)");
    return;
  }
  notice_bar(ui, all);

  const std::vector<int64_t> &rows = ui.notice_rows.val;
  if (!ImGui::BeginTable("##Notices", 3, kit::kSheetFlags | ImGuiTableFlags_ScrollY, ImVec2(0, 0)))
    return;
  ImGui::TableSetupColumn("日", ImGuiTableColumnFlags_WidthFixed);
  ImGui::TableSetupColumn("类", ImGuiTableColumnFlags_WidthFixed);
  ImGui::TableSetupColumn("标题", ImGuiTableColumnFlags_WidthStretch);
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(rows.size()));
  while (clip.Step())
    for (int r = clip.DisplayStart; r < clip.DisplayEnd; ++r) {
      const int64_t x = rows[static_cast<size_t>(r)];
      if (x >= 0) {
        notice_row(all[static_cast<size_t>(x)], static_cast<size_t>(x));
        continue;
      }
      ImGui::TableNextRow();
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, ImGui::GetColorU32(kit::theme::kFrame));
      ImGui::TableSetColumnIndex(0);
      ImGui::TextColored(kit::theme::kAcc, "%s", base::dash_ym(static_cast<base::Ym>(-x)).c_str());
    }
  ImGui::EndTable();
}

} // namespace market::gui::detail
