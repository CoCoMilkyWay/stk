#pragma once

#include "data/app/service/SyncService.hpp"
#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "market/engine/quote/base/Quote.hpp"
#include "shared/app/TaskStatus.hpp"
#include "shared/gui/task/Task.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cstdint>
#include <string>

namespace data::gui::detail {

namespace theme = kit::theme;

using kit::em;
inline ImVec4 ink() { return ImGui::GetStyleColorVec4(ImGuiCol_Text); }
inline ImVec4 dim() { return ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled); }
inline void na() { ImGui::TextDisabled("%s", base::kNa); }

enum class Act : std::uint8_t { None,
                                Update,
                                Cancel,
                                AuditAll,
                                AuditIncr,
                                AuditOne,
                                RepairOne };

struct PendingAct {
  Act kind = Act::None;
  std::string table;
};

struct RunView {
  bool sync_busy = false;  // Sync 在跑
  bool audit_busy = false; // Audit / Repair 在跑
  base::Phase phase = base::Phase::Idle;
  std::size_t done = 0;
  std::size_t total = 0;
};

// 一帧的画面上下文 (锁内取一次, 各段同读; act = 本帧点了什么, 锁外执行)
struct SyncFrame {
  const app::SyncState &state;
  RunView run;
  bool scanned, disable_update, disable_audit;
  PendingAct &act;
};

// 右对齐到样板串 tpl 的字宽 (定宽: 列宽恒 = 内容, 不随上帧列宽回涨)
inline constexpr const char *kTplShards = "0000000", *kTplBytes = "0000.0MB", *kTplPct = "100.00%", *kTplCells = "000.0K";
inline float tpl_w(const char *tpl) { return ImGui::CalcTextSize(tpl).x; }

// 配额 cells 一格: 数 (右对齐) + 占周配额 (≥ 100% 坏, ≥ 30% 提醒); 0 = 不需
inline void cells_text(std::int64_t cells, std::int64_t weekly) {
  if (cells == 0) {
    kit::text_right(tpl_w(kTplCells), dim(), base::kNa);
    return;
  }
  kit::text_right(tpl_w(kTplCells), ink(), base::count(static_cast<double>(cells)));
  if (weekly <= 0)
    return;
  const double p = 100.0 * static_cast<double>(cells) / static_cast<double>(weekly);
  ImGui::SameLine();
  ImGui::TextColored(p >= 100.0 ? theme::kBad : p >= 30.0 ? theme::kWarn
                                                          : dim(),
                     "%5.1f%%", p);
}

// 状态标签 [text] (色只由 Kind 定; None = 灰 [-])
inline void chip(const state::TaskStatus &st) {
  if (st.kind == state::TaskStatus::Kind::None)
    ImGui::TextDisabled("[-]");
  else
    ImGui::TextColored(kit::status_color(st.kind), "[%s]", st.text.c_str());
}

// 状态的标记色 (None = 淡)
inline ImVec4 status_ink(state::TaskStatus::Kind k) { return k == state::TaskStatus::Kind::None ? theme::kDim : kit::status_color(k); }

// 状态竖条 (卡左缘 / 组头之前同一种标记): [a, b] 屏幕坐标, 不占位, 不受窗口内边距裁剪
inline constexpr float kStripeEm = 0.2f;
inline void stripe(ImVec2 a, ImVec2 b, state::TaskStatus::Kind k) {
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->PushClipRect(a, b, false);
  dl->AddRectFilled(a, b, ImGui::GetColorU32(status_ink(k)), em(0.1f));
  dl->PopClipRect();
}

void sync_cards(const SyncFrame &frame, const state::TaskStatus &status);
void sync_tables(const SyncFrame &frame, bool fit, const market::quote::PerRoute<market::quote::RouteStatus> *routes);

} // namespace data::gui::detail
