#pragma once
// 一个日内特征库的一句话 (Beta / Alpha → Compute 库表的临时列 ⇄ Market 交易所表的日内特征库一节, 同一画法; 源 = features/live/Status.hpp):
//   色 = 红 不可实时 / 紫 在建 / 黄 有缺口或滞后超 kLagWarn / 绿; 悬停 = 详情
#include "base/Date.hpp"
#include "features/live/Status.hpp"
#include "kit/Task.hpp" // StatusColor
#include "kit/Tip.hpp"

#include "imgui.h"

#include <string>

namespace kit {

inline state::TaskStatus::Kind live_kind(const features::live::status::State &s, base::Local now) {
  using features::live::status::Phase;
  return s.phase == Phase::Off                                                                   ? state::TaskStatus::Kind::Error
         : s.phase != Phase::Today                                                               ? state::TaskStatus::Kind::Busy
         : s.holes > 0 || features::live::status::lag(s, now) > features::live::status::kLagWarn ? state::TaskStatus::Kind::Warn
                                                                                                 : state::TaskStatus::Kind::Ready;
}

// lead = 行首的名 (空 = 只写一句话); tight = 窄格只写一字签 (Compute 库表, 不撑宽表格; 色照一句话)
inline void live_line(features::LibId l, const features::live::status::State &s, const std::string &lead = {}, bool tight = false) {
  const base::Local now = base::local_now();
  ImGui::BeginGroup();
  if (!lead.empty()) {
    ImGui::TextDisabled("%s", lead.c_str());
    ImGui::SameLine(0, 4);
  }
  ImGui::TextColored(kit::StatusColor(live_kind(s, now)), "%s", (tight ? features::live::status::tag(s) : features::live::status::brief(s, now)).c_str());
  ImGui::EndGroup();
  if (ImGui::IsItemHovered())
    tip("%s", features::live::status::detail(l, s, now).c_str());
}

} // namespace kit
