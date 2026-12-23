// 风控标志: 标的前 / 条件表里的一枚小牌 (Risk 条件表 · Board · NAV 同一份), 一律 = 字 + 描边, 三层各管一样:
//   字 = 风控类别 (条件所在组, beta/risk/Cond.hpp kGroupGlyphs: 退 警 罚 监 治 审 绩 股 组 经 量 财)
//   边与字的色 = 强度 (beta/risk/Study.hpp CondStat): 强 = 品红 / 中 = 琥珀 / 弱 = 灰 (品红不撞涨跌的红绿与状态色)
//   红底 = 次日危险 (次日可卖率 < 60%, 多半卖不掉): 底涂红, 字转深色, 边仍是强度色
//   时长不上牌: 标的上自事件起挂到风险解除 (CondStat::release: 预期剩余最大跌幅 < 3% 且卖不出自此 ≤ 10%; 期限末仍未解除 = 挂满 T+kMaxDays), 强度弱的不挂
//   标的上多件同时挂着: 只画最强的一件 (同档危险在前, 再取最近的), 其后 +N = 另有的件数
//   life = 距解除的剩余交易日 / 解除期: 越近解除越淡, 不低于 kBadgeMinAlpha
#pragma once

#include "beta/risk/Cond.hpp"  // glyph_of
#include "beta/risk/Study.hpp" // CondStat / Strength
#include "imgui.h"
#include "lib/kit/theme/Theme.hpp"

#include <cassert>
#include <cfloat>

namespace beta::gui {

struct Badge {
  const char *glyph = nullptr; // 风控类别的字
  risk::Strength tier = risk::kWeak;
  bool danger = false; // 次日危险 (红底)
};
inline Badge badge_of(const risk::CondStat &cs, size_t cond) { return {.glyph = risk::glyph_of(cond), .tier = cs.strength, .danger = cs.severe}; }

inline constexpr float kBadgeMinAlpha = 0.45f; // 临近解除的不透明度
inline constexpr float kBadgeGlyph = 0.78f;    // 字号 / 行高 (牌内留边)
inline constexpr float kBadgeEdge = 1.5f;      // 描边粗 [px]

inline ImVec4 badge_color(risk::Strength tier) { return tier == risk::kStrong ? kit::theme::kRisk : tier == risk::kMidStrength ? kit::theme::kWarn
                                                                                                                               : kit::theme::kDim; }

// 在光标处画一枚 (一字高的方, 其后 +N), 推进光标; 整枚是一个 item (画完 IsItemHovered = 悬停整枚)
inline void risk_badge(const Badge &b, float life = 1.0f, int more = 0) {
  assert(b.glyph && life >= 0.0f && life <= 1.0f && more >= 0);
  ImGui::BeginGroup();
  const float h = ImGui::GetTextLineHeight(), a = kBadgeMinAlpha + (1.0f - kBadgeMinAlpha) * life;
  const ImVec2 p0 = ImGui::GetCursorScreenPos(), p1(p0.x + h, p0.y + h);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImVec4 c = badge_color(b.tier);
  const float r = h * 0.22f, e = 0.5f * kBadgeEdge;
  if (b.danger)
    dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::fade(kit::theme::kBad, a)), r);
  dl->AddRect(ImVec2(p0.x + e, p0.y + e), ImVec2(p1.x - e, p1.y - e), ImGui::GetColorU32(kit::theme::fade(c, a)), r, 0, kBadgeEdge);
  const float fs = ImGui::GetFontSize() * kBadgeGlyph;
  const ImVec2 gs = ImGui::GetFont()->CalcTextSizeA(fs, FLT_MAX, 0.0f, b.glyph);
  dl->AddText(ImGui::GetFont(), fs, ImVec2(p0.x + 0.5f * (h - gs.x), p0.y + 0.5f * (h - gs.y)), ImGui::GetColorU32(kit::theme::fade(b.danger ? kit::theme::kInk : c, a)), b.glyph);
  ImGui::Dummy(ImVec2(h, h));
  if (more > 0) {
    ImGui::SameLine(0, 2.0f);
    ImGui::TextColored(kit::theme::fade(c, a), "+%d", more);
  }
  ImGui::EndGroup();
}

} // namespace beta::gui
