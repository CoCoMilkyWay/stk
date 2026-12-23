// 风控标志: 一枚小牌 (Risk 条件表 · Board 持仓表 · NAV 等行情页右表 · ASSET 资产表 同一份), 一律 = 字 + 描边, 三层各管一样:
//   字 = 风控类别 (条件所在组, beta/risk/Cond.hpp kGroupGlyphs: 退 警 罚 监 治 审 绩 股 组 经 量 财)
//   边与字的色 = 强度: 强 = 品红 / 中 = 琥珀 / 弱 = 灰 (品红不撞涨跌的红绿与状态色)
//   红底 = 次日危险 (次日可卖率 < 60%, 多半卖不掉): 底涂红, 字转深色, 边仍是强度色
// 标的前 (risk_mark): 名前恒留一枚的位 (无也留, 名对齐); 有在挂的 (beta/app/hub/RiskHub.hpp) → 最强一件的牌, 角标 = 另有的件数; 越近解除越淡; 悬停 = 在挂各件
#pragma once

#include "beta/app/hub/RiskHub.hpp"
#include "beta/risk/Cond.hpp"  // glyph_of / kConds
#include "beta/risk/Study.hpp" // CondStat / Strength
#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/kit/theme/Theme.hpp"
#include "lib/kit/widget/Tip.hpp"

#include <algorithm>
#include <cassert>
#include <cfloat>
#include <string>

namespace beta::gui {

inline constexpr const char *kTierNames[] = {"弱", "中", "强"}; // [Strength]

struct Badge {
  const char *glyph = nullptr; // 风控类别的字
  int tier = risk::kWeak;      // Strength
  bool danger = false;         // 次日危险 (红底)
};
inline Badge badge_of(const risk::CondStat &cs, size_t cond) { return {.glyph = risk::glyph_of(cond), .tier = cs.strength, .danger = cs.severe}; }
inline Badge badge_of(const app::MarkOn &m) { return {.glyph = risk::glyph_of(m.cond), .tier = m.cal.tier, .danger = m.cal.danger}; }

inline constexpr float kBadgeMinAlpha = 0.45f; // 临近解除的不透明度
inline constexpr float kBadgeGlyph = 0.78f;    // 字号 / 行高 (牌内留边)
inline constexpr float kBadgeEdge = 1.5f;      // 描边粗 [px]
inline constexpr float kBadgeMore = 0.55f;     // 角标字号 / 行高

inline ImVec4 badge_color(int tier) { return tier == risk::kStrong ? kit::theme::kRisk : tier == risk::kMidStrength ? kit::theme::kWarn
                                                                                                                    : kit::theme::kDim; }
// 名前一枚的位宽 (牌 + 角标位 + 隔)
inline float badge_slot() { return ImGui::GetTextLineHeight() * (1.0f + kBadgeMore * 0.5f) + ImGui::GetStyle().ItemInnerSpacing.x; }

// 画一枚于 p (左上; 一字高的方); more > 0 → 右上角标; life ∈ [0, 1] = 剩余标记期占比 (淡出)
inline void draw_badge(ImDrawList *dl, ImVec2 p0, const Badge &b, float life = 1.0f, int more = 0) {
  assert(b.glyph && life >= 0.0f && life <= 1.0f && more >= 0);
  const float h = ImGui::GetTextLineHeight(), a = kBadgeMinAlpha + (1.0f - kBadgeMinAlpha) * life;
  const ImVec2 p1(p0.x + h, p0.y + h);
  const ImVec4 c = badge_color(b.tier);
  const float r = h * 0.22f, e = 0.5f * kBadgeEdge;
  if (b.danger)
    dl->AddRectFilled(p0, p1, ImGui::GetColorU32(kit::theme::fade(kit::theme::kBad, a)), r);
  dl->AddRect(ImVec2(p0.x + e, p0.y + e), ImVec2(p1.x - e, p1.y - e), ImGui::GetColorU32(kit::theme::fade(c, a)), r, 0, kBadgeEdge);
  ImFont *f = ImGui::GetFont();
  const float fs = ImGui::GetFontSize() * kBadgeGlyph;
  const ImVec2 gs = f->CalcTextSizeA(fs, FLT_MAX, 0.0f, b.glyph);
  dl->AddText(f, fs, ImVec2(p0.x + 0.5f * (h - gs.x), p0.y + 0.5f * (h - gs.y)), ImGui::GetColorU32(kit::theme::fade(b.danger ? kit::theme::kInk : c, a)), b.glyph);
  if (more > 0) {
    const std::string n = std::to_string(more);
    dl->AddText(f, ImGui::GetFontSize() * kBadgeMore, ImVec2(p1.x + 1.0f, p0.y - 1.0f), ImGui::GetColorU32(kit::theme::fade(c, a)), n.c_str());
  }
}
// 光标处一枚 (item; 画完 IsItemHovered = 悬停这枚)
inline void risk_badge(const Badge &b, float life = 1.0f, int more = 0) {
  draw_badge(ImGui::GetWindowDrawList(), ImGui::GetCursorScreenPos(), b, life, more);
  ImGui::Dummy(ImVec2(ImGui::GetTextLineHeight(), ImGui::GetTextLineHeight()));
}

// 标的在挂各件的卡
inline void mark_card(const app::Mark &m) {
  kit::Card card{.title = "风控 (在挂 " + std::to_string(m.on.size()) + " 件)"};
  for (const app::MarkOn &x : m.on)
    card.row(base::strf("%s %s", risk::glyph_of(x.cond), risk::kConds[x.cond].name),
             base::strf("%s%s · 最大跌幅 %+.0f%% · %s 起 · 剩 %d 日解除 (T+%d)", kTierNames[x.cal.tier], x.cal.danger ? " · 次日危险" : "", 100.0 * x.cal.drop,
                        base::dash(x.d).c_str(), x.left, x.cal.release));
  card.note("牌 = 最强一件: 字 = 类别 · 边色 = 强度 · 红底 = 次日危险 · 角标 = 另有件数 · 越近解除越淡");
  card.show();
}
// 名前的位于 p (左上): 有在挂 → 最强一件的牌; 指针在位上 → 卡 (返回 true: 调用方别再出行的悬停)
inline bool draw_mark(ImDrawList *dl, ImVec2 p, const app::Mark *m) {
  if (!m)
    return false;
  const app::MarkOn &top = m->on.front();
  draw_badge(dl, p, badge_of(top), std::clamp(static_cast<float>(top.left) / static_cast<float>(std::max(top.cal.release, 1)), 0.0f, 1.0f), static_cast<int>(m->on.size()) - 1);
  const float h = ImGui::GetTextLineHeight();
  if (!ImGui::IsMouseHoveringRect(p, ImVec2(p.x + badge_slot(), p.y + h)) || !ImGui::IsWindowHovered(ImGuiHoveredFlags_AllowWhenBlockedByActiveItem))
    return false;
  mark_card(*m);
  return true;
}
// 光标处名前的位 (item, 宽 = badge_slot; 无在挂也留), 其后 SameLine 接名; 返回同 draw_mark
inline bool risk_mark(const app::Mark *m) {
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(badge_slot() - ImGui::GetStyle().ItemSpacing.x, ImGui::GetTextLineHeight()));
  ImGui::SameLine();
  return draw_mark(ImGui::GetWindowDrawList(), p, m);
}

} // namespace beta::gui
