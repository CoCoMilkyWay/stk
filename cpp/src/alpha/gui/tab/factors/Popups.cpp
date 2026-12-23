// Alpha → Factors 页: 弹窗 (表格 / 编辑器里置 ui.popup, 表后开): 保存确认 / 删除确认 / 不能加 / 换收益口径确认; 成功 → 重扫
#include "alpha/engine/factors/model/Table.hpp"
#include "alpha/gui/tab/factors/Common.hpp"

#include "shared/gui/widget/Widget.hpp"

namespace alpha::gui::detail {

void popups(TabFactorsState &ui, const FactorViewContext &ctx, const Batch &b, const Parsed &ps, std::optional<app::FactorsSpec> &act) {
  const FeatureTable &ft = *ctx.ft;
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
                            ft.y.holds.n == 0 ? "本层无标签, 只换口径" : b.holds_desc.c_str());
      },
      "切换", !b.busy,
      [&] {
        set_factor_type(ctx.dir, ui.ret_file, ret_to);
        act = ft.y.holds.n == 0 || !ctx.axis_ready ? app::FactorsSpec{} : jobs_of({ui.ret_file}, true, ui.search_pts);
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
        const std::string file = update_factor_file(ctx.dir, ft, ui.edit_file, ui.name_buf, ui.name_cn_buf, ps.expr, ui.note_buf, save_err);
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
      "删除", !b.busy,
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
}

} // namespace alpha::gui::detail
