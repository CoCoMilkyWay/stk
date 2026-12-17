#pragma once

// 悬停提示 = 小卡 (各页同一种): 固定宽度处折行 (SetTooltip 不折行, 长句会被视口裁掉).
// 写法约定: 首行一句话说用途 (卡的标题, 亮); 多个方面要讲时一方面一行, "• " 开头 (次要色), 同类行对仗;
//   "名\t值" 一行 = 一对读数 (名淡、值右对齐, 连着的几行成一张两列小表); 其余行照常
// Card = 同一张卡的结构化写法 (标题 · 读数 · 注), 读数多 / 值要算时用它

#include "gui/util/Theme.hpp"
#include "imgui.h"

#include <algorithm>
#include <cstdarg>
#include <cstdio>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace GUI {

inline constexpr float kTipWrapEm = 48.0f;

namespace tip_detail {
// 卡里的一对读数: 名淡, 值在列内右对齐 (两列小表, 列宽随内容)
inline void kv_row(std::string_view k, std::string_view v) {
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kDim);
  ImGui::TextUnformatted(k.data(), k.data() + k.size());
  ImGui::PopStyleColor();
  ImGui::TableSetColumnIndex(1);
  const float w = ImGui::CalcTextSize(v.data(), v.data() + v.size()).x;
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, ImGui::GetContentRegionAvail().x - w));
  ImGui::TextUnformatted(v.data(), v.data() + v.size());
}
inline void line(const ImVec4 &c, std::string_view s) {
  ImGui::PushStyleColor(ImGuiCol_Text, c);
  ImGui::TextUnformatted(s.data(), s.data() + s.size());
  ImGui::PopStyleColor();
}
inline void begin() {
  ImGui::BeginTooltip();
  ImGui::PushTextWrapPos(ImGui::GetCursorPosX() + ImGui::GetFontSize() * kTipWrapEm);
}
inline void end() {
  ImGui::PopTextWrapPos();
  ImGui::EndTooltip();
}
// 按写法约定画一段文字: 首行亮; "• " 行次要色; 连着的 "名\t值" 行成两列小表
inline void render(std::string_view s) {
  int tables = 0; // 第几张读数表 (同卡多张时 id 不撞)
  bool in_table = false;
  for (size_t at = 0;;) {
    const size_t e = std::min(s.find('\n', at), s.size());
    const std::string_view l = s.substr(at, e - at);
    const size_t tab = at == 0 ? std::string_view::npos : l.find('\t');
    if (tab != std::string_view::npos) {
      if (!in_table)
        in_table = ImGui::BeginTable(("##tipkv" + std::to_string(tables++)).c_str(), 2, ImGuiTableFlags_SizingFixedFit);
      if (in_table)
        kv_row(l.substr(0, tab), l.substr(tab + 1));
    } else {
      if (std::exchange(in_table, false))
        ImGui::EndTable();
      line(at == 0 ? theme::kHi : l.starts_with("• ") ? theme::kSub
                                                      : theme::kText,
           l);
    }
    if (e == s.size())
      break;
    at = e + 1;
  }
  if (in_table)
    ImGui::EndTable();
}
} // namespace tip_detail

inline void tip(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
inline void tip(const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  va_list again;
  va_copy(again, args);
  const int n = std::vsnprintf(nullptr, 0, fmt, args);
  va_end(args);
  std::string s(static_cast<size_t>(std::max(n, 0)), '\0');
  std::vsnprintf(s.data(), s.size() + 1, fmt, again);
  va_end(again);
  tip_detail::begin();
  tip_detail::render(s);
  tip_detail::end();
}

// 结构化的卡: 标题 (亮) · 读数 (名淡、值右对齐) · 注 (淡); 链式 row / note, show 画
struct Card {
  std::string title;
  std::vector<std::pair<std::string, std::string>> kv;
  std::vector<std::string> notes;
  Card &row(std::string k, std::string v) {
    kv.emplace_back(std::move(k), std::move(v));
    return *this;
  }
  Card &note(std::string s) {
    notes.push_back(std::move(s));
    return *this;
  }
  void show() const {
    tip_detail::begin();
    if (!title.empty())
      tip_detail::line(theme::kHi, title);
    if (!kv.empty() && ImGui::BeginTable("##card", 2, ImGuiTableFlags_SizingFixedFit)) {
      for (const auto &[k, v] : kv)
        tip_detail::kv_row(k, v);
      ImGui::EndTable();
    }
    for (const std::string &n : notes)
      tip_detail::line(theme::kDim, n);
    tip_detail::end();
  }
};

} // namespace GUI
