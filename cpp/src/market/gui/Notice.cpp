#include "market/gui/Notice.hpp"

#include "lib/kit/widget/Widget.hpp"

#include <cassert>
#include <cstdio>

namespace market::gui {

namespace {

using data::asset::NoticeCat;

constexpr ImVec4 kNoticeCol[data::asset::kNoticeCats] = {
    kit::theme::kBad,          // 风险
    kit::theme::kWarn,         // 监管
    kit::theme::kGrab,         // 业绩
    kit::theme::rgb(0xffd700), // 分红
    kit::theme::kBusy,         // 股本
    kit::theme::kAcc,          // 重组
    kit::theme::rgb(0x78b4ff), // 治理
    kit::theme::kOk,           // 调研
    kit::theme::kSub,          // 其他
    kit::theme::kDim,          // 程序
};

constexpr int kStripMinLines = 3; // 小栏至少容几行才画

} // namespace

void notices_of(Notices &n, std::string_view code, uint64_t seq) {
  n.update({std::string(code), seq}, [&](std::vector<data::asset::Notice> &v) { v = data::asset::load_notices(code); });
}

const ImVec4 &notice_col(NoticeCat c) { return kNoticeCol[static_cast<size_t>(c)]; }

void notice_hover(const data::asset::Notice &n) {
  if (!ImGui::IsItemHovered())
    return;
  kit::Card card{.title = n.title};
  card.row("发布", base::dash(n.d) + (n.minute ? "  " + base::hm(n.minute) : std::string()))
      .row("类", data::asset::notice_def(n.cat).name)
      .note(n.url.empty() ? "无附件" : "附件 " + std::to_string(n.kb) + " KB  ·  双击 = 浏览器打开");
  card.show();
  if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !n.url.empty()) {
    const auto open = ImGui::GetPlatformIO().Platform_OpenInShellFn;
    assert(open && "ImGui: 无 Platform_OpenInShellFn");
    open(ImGui::GetCurrentContext(), n.url.c_str());
  }
}

void notice_strip(const std::vector<data::asset::Notice> &all) {
  const float lh = ImGui::GetTextLineHeight();
  if (all.empty() || ImGui::GetContentRegionAvail().y < ImGui::GetTextLineHeightWithSpacing() * kStripMinLines)
    return;
  std::vector<uint32_t> rows;
  for (uint32_t i = 0; i < all.size(); ++i)
    if (all[i].cat != NoticeCat::Routine)
      rows.push_back(i);
  kit::section("公告");
  ImGui::BeginChild("##notice_strip", ImVec2(0, 0));
  const float day_w = ImGui::CalcTextSize("00-00 ").x, r = lh * 0.2f;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(rows.size()));
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const data::asset::Notice &n = all[rows[static_cast<size_t>(k)]];
      const ImVec2 p = ImGui::GetCursorScreenPos();
      ImGui::PushID(k);
      ImGui::Selectable("##n", false, ImGuiSelectableFlags_AllowDoubleClick, ImVec2(0, lh));
      ImGui::PopID();
      notice_hover(n);
      char day[8];
      std::snprintf(day, sizeof(day), "%02d-%02d", base::month_of(n.d), base::mday_of(n.d));
      dl->AddText(p, ImGui::GetColorU32(kit::theme::kDim), day);
      dl->AddCircleFilled(ImVec2(p.x + day_w + r, p.y + 0.5f * lh), r, ImGui::GetColorU32(notice_col(n.cat)));
      dl->AddText(ImVec2(p.x + day_w + 3.0f * r, p.y), ImGui::GetColorU32(n.cat == NoticeCat::Risk ? kit::theme::kBad : kit::theme::kText), n.title.c_str());
    }
  ImGui::EndChild();
}

} // namespace market::gui
