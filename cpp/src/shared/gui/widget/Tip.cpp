#include "shared/gui/widget/Tip.hpp"

#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "shared/gui/theme/Theme.hpp"

#include <algorithm>
#include <cstdarg>
#include <cstdio>

namespace kit {

namespace {
// 卡里的一对读数: 名淡, 值在列内右对齐 (两列小表, 列宽随内容)
void kv_row(std::string_view k, std::string_view v) {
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
void line(const ImVec4 &c, std::string_view s) {
  ImGui::PushStyleColor(ImGuiCol_Text, c);
  ImGui::TextUnformatted(s.data(), s.data() + s.size());
  ImGui::PopStyleColor();
}
void begin_card() {
  ImGui::BeginTooltip();
  ImGui::PushTextWrapPos(ImGui::GetCursorPosX() + ImGui::GetFontSize() * kTipWrapEm);
}
void end_card() {
  ImGui::PopTextWrapPos();
  ImGui::EndTooltip();
}
// 按写法约定画一段文字: 首行亮; "• " 行次要色; 连着的 "名\t值" 行成两列小表
void render(std::string_view s) {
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
} // namespace

void tip(const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  const std::string s = base::vstrf(fmt, args);
  va_end(args);
  begin_card();
  render(s);
  end_card();
}

void Card::show() const {
  begin_card();
  if (!title.empty())
    line(theme::kHi, title);
  if (!kv.empty() && ImGui::BeginTable("##card", 2, ImGuiTableFlags_SizingFixedFit)) {
    for (const auto &[k, v] : kv)
      kv_row(k, v);
    ImGui::EndTable();
  }
  for (const std::string &n : notes)
    line(theme::kDim, n);
  end_card();
}

} // namespace kit
