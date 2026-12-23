#include "data/app/hub/DataHub.hpp"
#include "data/gui/tab/encode/Common.hpp"
#include "lib/base/time/Date.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <utility>

namespace data::gui::detail {

void checks(app::DataHub &hub, TabEncodeState &ui, const asset::Asset &asset) {
  auto &archive_service = hub.archive_service;
  if (auto r = archive_service.handoff.take())
    ui.file_check = std::move(*r);
  const auto &coverage = hub.state().coverage;
  const auto &file_check_res = ui.file_check;
  const bool file_check_running = archive_service.busy();
  const bool file_repair_running = archive_service.repairing();
  const size_t repairable = file_check_res.repairable();

  // 结论直接写进折叠头 —— 这一节是一次性动作, 平时不需要展开占地方
  std::string file_check_label = "归档核验  ·  ";
  if (file_repair_running)
    file_check_label += "修复中…";
  else if (file_check_running)
    file_check_label += "核验中…";
  else if (!file_check_res.ran)
    file_check_label += "未核验";
  else if (!file_check_res.dir_exists)
    file_check_label += "无归档目录 (沿用已有逐笔)";
  else if (!file_check_res.tools_ok)
    file_check_label += "缺命令 (unrar / 7z / rar)";
  else if (file_check_res.passed())
    file_check_label += "通过 — " + std::to_string(file_check_res.valid) + " 个归档";
  else
    file_check_label += "未通过";
  file_check_label += "###FileCheck";

  if (kit::fold(file_check_label.c_str())) {
    ImGui::Indent();

    if (file_check_running) {
      ImGui::TextDisabled("后台运行中, 进度见终端");
    } else if (!file_check_res.findings.empty()) {
      for (size_t i = 0; i < archive::check::kIssueCount; ++i) {
        const auto issue = static_cast<archive::check::Issue>(i);
        const archive::check::IssueMeta &m = archive::check::meta(issue);
        if (const size_t n = file_check_res.count(issue))
          ImGui::BulletText("%s: %zu (%s) — %s", m.name, n, m.desc, m.fix);
      }
      ImGui::TextDisabled("(详细错误见终端)");
    }

    ImGui::BeginDisabled(file_check_running);
    if (kit::primary(file_check_running && !file_repair_running ? "核验中…" : "核验", kit::btn_size()))
      archive_service.request({app::ArchiveOp::Check, asset.archive.path, {}});
    ImGui::SameLine();
    ImGui::BeginDisabled(repairable == 0);
    const std::string repair_label = file_repair_running ? "修复中…" : "修复 " + std::to_string(repairable);
    if (kit::tone((repair_label + "###FileRepair").c_str(), kit::theme::kWarn, kit::btn_size()))
      archive_service.request({app::ArchiveOp::Repair, asset.archive.path, file_check_res.findings});
    ImGui::EndDisabled();
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("重打包 Container / Solid / Structure 类归档: 非固实 RAR, 原地原子替换, 修完自动重核");
    ImGui::SameLine();
    ImGui::TextDisabled("核验 ⇄ 修复 归档的格式、结构与完整性");

    ImGui::Unindent();
  }

  if (kit::fold("逐笔覆盖", ImGuiTreeNodeFlags_DefaultOpen)) {
    ImGui::Indent();

    // 状态一行说完, 解释挂在 hover 上 —— 这些说明每次都一样, 常驻会把
    // 下面的表挤下去
    const state::TaskStatus status = encode_status(hub);
    ImGui::TextColored(kit::status_color(status.kind), "%s", status.text.c_str());
    if (!hub.scanning() && !hub.encoding()) {
      const char *hint = "";
      switch (coverage.status) {
      case app::CoverageStatus::Unchecked:
        hint = "基本面同步后自动核覆盖";
        break;
      case app::CoverageStatus::Pending:
        hint = "有些天有归档但还没编码 — 跑一遍编码";
        break;
      case app::CoverageStatus::Done:
        hint = "有归档的天都已编码; 无归档的缺口编码补不了";
        break;
      case app::CoverageStatus::NoData:
        hint = coverage.err_msg.c_str();
        break;
      }
      if (ImGui::IsItemHovered())
        kit::tip("%s", hint);

      if (coverage.status == app::CoverageStatus::NoData) {
        ImGui::SameLine();
        ImGui::TextColored(kit::status_color(status.kind), "— %s", coverage.err_msg.c_str());
      }

      // orders 有缺的天就给覆盖进度与明细: 待编 (黄) 与无源缺口 (灰, 只提示)
      if (!coverage.pending.empty() || !coverage.gaps.empty()) {
        ImGui::SameLine(0.0f, kit::em(1.5f));
        ImGui::Text("已覆盖 %zu / %zu 天 (%.1f%%)",
                    coverage.orders_coverage,
                    coverage.required_dates,
                    100.0 * coverage.orders_coverage / coverage.required_dates);
        ImGui::SameLine(0.0f, kit::em(1.5f));
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "待编 %zu 天", coverage.pending.size());
        ImGui::SameLine(0.0f, kit::em(0.75f));
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Muted), "无源 %zu 天", coverage.gaps.size());

        ImGui::SameLine(0.0f, kit::em(1.5f));
        if (kit::toggle_btn("日期", ui.show_missing_details))
          ui.show_missing_details = !ui.show_missing_details;
        if (ui.show_missing_details) {
          kit::begin_panel("MissingDates", kit::Tone::Mid, ImVec2(0, kit::em(6.0f)));
          for (const auto &date : coverage.pending)
            ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "%s  (待编)", base::dense(date).c_str());
          for (const auto &date : coverage.gaps)
            ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Muted), "%s  (无源)", base::dense(date).c_str());
          kit::end_panel();
        }
      }
    }

    ImGui::Unindent();
  }
}

} // namespace data::gui::detail
