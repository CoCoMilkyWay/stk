// Agent → Mine 页: 现在在干什么 + 会话累计 + 工具用量条
#include "agent/gui/mine/Common.hpp"

#include "lib/kit/table/Columns.hpp"

namespace agent::gui::detail {

// ---- 工具用量条: 按类拼接, 类内一工具一段 (色 = 工具色, 与时间线同), 段宽 = 次数占比; 类段够宽写类名与占比, 悬浮看各类各工具的次数 / 占比 / 失败数 (表格) ----
constexpr app::Per<agent::app::Cat, ImVec4> kCatCols{
    {{{0.35f, 0.78f, 0.45f, 1.0f}, {0.95f, 0.62f, 0.25f, 1.0f}, {0.62f, 0.85f, 0.30f, 1.0f}, {0.38f, 0.62f, 0.95f, 1.0f}, {0.72f, 0.52f, 0.92f, 1.0f}, {0.58f, 0.58f, 0.58f, 1.0f}}}};

// 工具色: 类色的色相左右摆、明度三档相间 (按工具在类内的序, 恒定)
ImVec4 tool_col(agent::app::Tool t) {
  const agent::app::Cat k = app::def(t).cat();
  int i = 0;
  for (const agent::app::Tool u : agent::app::kVals<agent::app::Tool>) {
    if (u == t)
      break;
    i += in_group(u, k);
  }
  const ImVec4 c = kCatCols[k];
  float h = 0.0f, s = 0.0f, v = 0.0f;
  ImGui::ColorConvertRGBtoHSV(c.x, c.y, c.z, h, s, v);
  const int step = (i + 1) / 2; // 0, 1, 1, 2, 2, …: 左右交替摆开
  h = std::fmod(h + 0.03f * static_cast<float>(step) * (i % 2 ? 1.0f : -1.0f) + 1.0f, 1.0f);
  v *= 1.0f - 0.15f * static_cast<float>(i % 3);
  ImVec4 o(0.0f, 0.0f, 0.0f, c.w);
  ImGui::ColorConvertHSVtoRGB(h, s, v, o.x, o.y, o.z);
  return o;
}

void tools_bar(const app::Tally &c) {
  const int all = c.n();
  const float w = ImGui::GetContentRegionAvail().x, h = ImGui::GetTextLineHeight();
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::InvisibleButton("##tools_bar", ImVec2(w, h));
  const bool hovered = ImGui::IsItemHovered();
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + w, p0.y + h), ImGui::GetColorU32(ImGuiCol_FrameBg));
  if (all == 0) {
    if (hovered)
      kit::tip("还没有调用");
    return;
  }
  app::Per<agent::app::Cat, int> per{};
  for (const agent::app::Cat k : agent::app::kVals<agent::app::Cat>)
    per[k] = c.n(k);
  const float mx = ImGui::GetIO().MousePos.x;
  const auto pct = [&](int n) { return 100.0 * n / all; };
  std::optional<agent::app::Tool> hit;
  float x = p0.x;
  for (const agent::app::Cat k : agent::app::kVals<agent::app::Cat>) {
    if (per[k] == 0)
      continue;
    const float k0 = x;
    for (const agent::app::Tool t : agent::app::kVals<agent::app::Tool>) {
      if (!in_group(t, k) || c.n(t) == 0)
        continue;
      const float x1 = x + w * static_cast<float>(c.n(t)) / static_cast<float>(all);
      dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(x1, p0.y + h), ImGui::ColorConvertFloat4ToU32(tool_col(t)));
      if (hovered && mx >= x && mx < x1)
        hit = t;
      x = x1;
    }
    char label[32];
    std::snprintf(label, sizeof(label), "%s %.0f%%", app::def(k).cn, pct(per[k]));
    if (const float tw = ImGui::CalcTextSize(label).x; tw + 4.0f <= x - k0)
      dl->AddText(ImVec2((k0 + x - tw) * 0.5f, p0.y), ImGui::GetColorU32(kit::theme::kInk), label);
    if (k0 > p0.x)
      dl->AddLine(ImVec2(k0, p0.y), ImVec2(k0, p0.y + h), ImGui::GetColorU32(ImGuiCol_WindowBg), 2.0f);
  }
  if (!hovered)
    return;
  ImGui::BeginTooltip();
  constexpr ImGuiTableFlags kTipTable = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_PadOuterX;
  if (ImGui::BeginTable("##tools_tip", 5, kTipTable)) {
    for (const char *head : {"工具", "中文名", "次数", "占比", "失败"})
      ImGui::TableSetupColumn(head);
    kit::head_row();
    const ImVec4 bad = color(state::TaskStatus::Kind::Error), dim = ImGui::GetStyleColorVec4(ImGuiCol_TextDisabled);
    const auto right = [](const ImVec4 &col, const char *s) {
      ImGui::SetCursorPosX(ImGui::GetCursorPosX() + ImGui::GetColumnWidth() - ImGui::CalcTextSize(s).x);
      ImGui::TextColored(col, "%s", s);
    };
    const auto row = [&](const ImVec4 &col, const char *name, const char *cn, int n, int fail) {
      char b[32];
      ImGui::TableNextRow();
      ImGui::TableNextColumn(), ImGui::TextColored(col, "%s", name);
      ImGui::TableNextColumn(), ImGui::TextColored(col, "%s", cn);
      ImGui::TableNextColumn(), std::snprintf(b, sizeof(b), "%d", n), right(col, b);
      ImGui::TableNextColumn(), std::snprintf(b, sizeof(b), "%.0f%%", pct(n)), right(col, b);
      ImGui::TableNextColumn(), std::snprintf(b, sizeof(b), "%d", fail), right(fail ? bad : dim, b);
    };
    row(kit::theme::kAcc, "全部", "", all, c.failed());
    for (const agent::app::Cat k : agent::app::kVals<agent::app::Cat>) {
      if (per[k] == 0)
        continue;
      row(kCatCols[k], app::def(k).cn, "", per[k], c.failed(k));
      for (const agent::app::Tool t : agent::app::kVals<agent::app::Tool>) {
        if (!in_group(t, k) || c.n(t) == 0)
          continue;
        const agent::app::ToolMeta &m = app::def(t);
        const std::string name = std::string(hit == t ? "> " : "  ") + m.id;
        row(tool_col(t), name.c_str(), m.cn, c.n(t), c.failed(t));
      }
    }
    ImGui::EndTable();
  }
  ImGui::EndTooltip();
}

// ---- 现在在干什么 (点了跳到当前一步) + 会话累计 (一行要点, 悬浮看全) ----
void now_row(TaskAgentState &s, const agent::app::Mine &m, const Flow &f, const app::Tally &all) {
  label("状态");
  const Phase ph = m.phase();
  if (ph == Phase::None) {
    ImGui::TextDisabled("无会话: 选好作用域按 新建, 或载入存过的");
    return;
  }
  const double t = m.now();
  const app::llm::Reply &live = s.chat_live.reply;
  const agent::app::LabLive &ll = s.lab_live;
  const agent::app::Act *a = acting(m);
  std::string what;
  state::TaskStatus::Kind kind = state::TaskStatus::Kind::Busy;
  float frac = -1.0f; // 在做那步的进度 (−1 = 不画)
  if (f.stage != Flow::kIdle) {
    what = "agent " + doing(f);
    if (!f.topic.empty())
      what += " · " + f.topic;
    if (!live.thinking.empty())
      what += " · 思考 " + chars(live.thinking);
    if (!live.text.empty())
      what += " · 正文 " + chars(live.text);
    if (f.stalled())
      kind = state::TaskStatus::Kind::Warn;
  } else {
    switch (ph) {
    case Phase::Prep:
      what = "把已试候选的统计按原权重重算到当前评估期", frac = static_cast<float>(ll.frac);
      break;
    case Phase::Choose:
      what = "等你选答案: 已按推荐预选, 改完按 交答案", kind = state::TaskStatus::Kind::Warn;
      break;
    case Phase::Act: {
      if (!a) {
        what = "处理回复";
        break;
      }
      what = std::string(app::def(a->call.tool).id) + " · " + app::def(a->call.tool).cn + " · " + app::text::head(a->call.text(), kTopicChars) + " · " + doing_text(*a, ll.frac) + " " + base::dur(a->span.len(t));
      if (app::def(a->call.tool).lab())
        frac = static_cast<float>(ll.frac);
      break;
    }
    case Phase::Pause:
      what = "停着: " + m.reason + " · 继续 = " + m.hint(), kind = state::TaskStatus::Kind::Ready;
      break;
    default:
      what = "处理回复";
      break;
    }
  }
  if (frac >= 0.0f) {
    ImGui::ProgressBar(frac, ImVec2(em(kBarW), 0), "");
    ImGui::SameLine();
  }
  ImGui::TextColored(color(kind), "%s", what.c_str());
  if (!m.timeline.empty()) {
    if (ImGui::IsItemClicked())
      s.jump = true;
    if (ImGui::IsItemHovered()) {
      ImGui::SetMouseCursor(ImGuiMouseCursor_Hand);
      kit::tip("点击跳到当前一步");
    }
  }
  cont();
  ImGui::TextDisabled("用时 %s · token %s · 调用 %d · 候选 %d · 入库 %d", base::dur(t).c_str(), base::count(all.usage.prompt + all.usage.completion).c_str(), all.n(),
                      all.staged(), all.adopted);
  tip_long([&] {
    return "用时 " + base::dur(t) + " (LLM " + base::dur(all.llm_s) + " · 执行 " + base::dur(all.act_s) + ")\ntoken 输入 " + base::count(all.usage.prompt) + " (缓存 " + base::count(all.usage.cached) + ") / 输出 " +
           base::count(all.usage.completion) + "\n" + std::to_string(m.timeline.size()) + " 步 · 调用 " + std::to_string(all.n()) + " (" + all.by_cat() +
           (all.n() ? " · " : "") + "没做成 " + std::to_string(all.failed()) + ")\n候选 " + std::to_string(all.staged()) + " (有参数组 " +
           std::to_string(all.n(app::Verdict::Weights)) + ") · 提交 " + std::to_string(all.submitted) + " · 入库 " + std::to_string(all.adopted) +
           (m.memo.empty() ? "" : "\n插话已排队, 随下一条发出");
  });
  cont();
  tools_bar(all);
}

} // namespace agent::gui::detail
