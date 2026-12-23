#include "market/gui/widget/Notice.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <array>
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

void notice_strip(const std::vector<data::asset::Notice> &all, NoticeSel &sel) {
  unsigned &cats = sel.cats;
  const float lh = ImGui::GetTextLineHeight();
  if (all.empty() || ImGui::GetContentRegionAvail().y < ImGui::GetTextLineHeightWithSpacing() * kStripMinLines)
    return;
  kit::section("公告");
  // 类按钮: 一类一字, 一行放不下折行; 开 = 类色字, 该股无此类 = 淡字
  std::array<size_t, data::asset::kNoticeCats> count{};
  for (const data::asset::Notice &n : all)
    ++count[static_cast<size_t>(n.cat)];
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.f, 0.f));
  const float right = ImGui::GetCursorScreenPos().x + ImGui::GetContentRegionAvail().x;
  for (size_t c = 0; c < data::asset::kNoticeCats; ++c) {
    const NoticeCat cat = static_cast<NoticeCat>(c);
    const data::asset::NoticeCatDef &def = data::asset::notice_def(cat);
    if (c) {
      ImGui::SameLine(0, 1);
      if (ImGui::GetCursorScreenPos().x + ImGui::CalcTextSize(def.glyph).x + 4.f > right)
        ImGui::NewLine();
    }
    const bool on = cats & notice_bit(cat);
    char label[24];
    std::snprintf(label, sizeof(label), "%s##nc%zu", def.glyph, c);
    if (kit::toggle_btn(label, on, count[c] == 0, on ? &notice_col(cat) : nullptr))
      cats ^= notice_bit(cat);
    if (ImGui::IsItemClicked(ImGuiMouseButton_Right))
      cats = cats == notice_bit(cat) ? kNoticeMarks : notice_bit(cat);
    if (ImGui::IsItemHovered())
      kit::tip("%s  %zu 条\n%s\n• 左键 = 开 / 关 (小栏列出与图上标记同步); 右键 = 只开这一类 (再点 = 默认)", def.name, count[c], def.desc);
  }
  ImGui::PopStyleVar();
  std::vector<uint32_t> rows;
  for (uint32_t i = 0; i < all.size(); ++i)
    if (cats & notice_bit(all[i].cat))
      rows.push_back(i);
  ImGui::BeginChild("##notice_strip", ImVec2(0, 0));
  if (sel.reveal) { // 图上点中: 该行滚到中间 (行高 = 行 + 行距, 同 clipper 量出的)
    sel.reveal = false;
    if (const auto it = std::ranges::find_if(rows, [&](uint32_t i) { return sel.picked(all[i]); }); it != rows.end()) {
      const float step = lh + ImGui::GetStyle().ItemSpacing.y;
      ImGui::SetScrollY(std::max(0.f, static_cast<float>(it - rows.begin()) * step - 0.5f * (ImGui::GetWindowHeight() - lh)));
    }
  }
  const float day_w = ImGui::CalcTextSize("00-00 ").x, r = lh * 0.2f;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(rows.size()));
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const data::asset::Notice &n = all[rows[static_cast<size_t>(k)]];
      const ImVec2 p = ImGui::GetCursorScreenPos();
      ImGui::PushID(k);
      if (ImGui::Selectable("##n", sel.picked(n), ImGuiSelectableFlags_AllowDoubleClick, ImVec2(0, lh)))
        sel.pick(n);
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
