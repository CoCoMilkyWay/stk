#include "shared/gui/widget/Widget.hpp"
#include "shared/gui/theme/Theme.hpp"

namespace kit {

namespace {
void begin_child(const char *id, Tone t, bool sel, ImVec2 size, ImGuiChildFlags cf, ImGuiWindowFlags wf, ImVec2 pad) {
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleColor(ImGuiCol_ChildBg, theme::kPanel[static_cast<int>(t)]);
  ImGui::PushStyleColor(ImGuiCol_Border, sel ? ImVec4(1.f, 1.f, 1.f, 0.85f) : theme::kLineFaint);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildRounding, em * 0.3f);
  ImGui::PushStyleVar(ImGuiStyleVar_ChildBorderSize, 1.f);
  ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(em * pad.x, em * pad.y));
  ImGui::BeginChild(id, size, ImGuiChildFlags_Borders | cf, wf);
  ImGui::PopStyleVar(3);
  ImGui::PopStyleColor(2);
}
} // namespace

namespace {
int resize_cb(ImGuiInputTextCallbackData *d) {
  if (d->EventFlag == ImGuiInputTextFlags_CallbackResize) {
    auto *s = static_cast<std::string *>(d->UserData);
    s->resize(static_cast<size_t>(d->BufTextLen));
    d->Buf = s->data();
  }
  return 0;
}
} // namespace

void text_right(float w, const ImVec4 &col, std::string_view s) {
  ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, w - ImGui::CalcTextSize(s.data(), s.data() + s.size()).x));
  ImGui::TextColored(col, "%.*s", static_cast<int>(s.size()), s.data());
}

void begin_panel(const char *id, Tone t, ImVec2 size, ImGuiWindowFlags wf, ImVec2 pad) {
  begin_child(id, t, false, size, ImGuiChildFlags_None, wf, pad);
}

void begin_box(const char *id, Tone t, bool sel) { begin_child(id, t, sel, ImVec2(0, 0), ImGuiChildFlags_AutoResizeY, 0, kPanelPad); }

void accent() {
  const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
  ImGui::GetWindowDrawList()->AddRectFilled(a, ImVec2(a.x + 2.f, b.y), ImGui::GetColorU32(theme::kAcc));
}

void sel_row() {
  ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(theme::kSel));
  const ImVec2 pad = ImGui::GetStyle().CellPadding, p = ImGui::GetCursorScreenPos();
  ImGui::GetWindowDrawList()->AddRectFilled(ImVec2(p.x - pad.x, p.y - pad.y), ImVec2(p.x - pad.x + 2.f, p.y + ImGui::GetTextLineHeight() + pad.y),
                                            ImGui::GetColorU32(theme::kAcc));
}

void section(const char *title) {
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kAcc);
  ImGui::SeparatorText(title);
  ImGui::PopStyleColor();
}

void section(const char *title, const char *note) {
  ImGui::Dummy(ImVec2(0.0f, ImGui::GetFontSize() * 0.5f));
  section((std::string(title) + "  ·  " + note).c_str());
}

bool fold(const char *label, ImGuiTreeNodeFlags flags) {
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kAcc);
  ImGui::PushStyleColor(ImGuiCol_Header, ImVec4(0, 0, 0, 0));
  ImGui::PushStyleColor(ImGuiCol_HeaderHovered, theme::kHover);
  ImGui::PushStyleColor(ImGuiCol_HeaderActive, theme::kPress);
  const bool open = ImGui::CollapsingHeader(label, flags);
  ImGui::PopStyleColor(4);
  return open;
}

bool primary(const char *label, ImVec2 size) {
  const ImVec4 a = theme::kAcc;
  ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(a.x, a.y, a.z, 0.30f));
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, ImVec4(a.x, a.y, a.z, 0.45f));
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, ImVec4(a.x, a.y, a.z, 0.60f));
  ImGui::PushStyleColor(ImGuiCol_Text, theme::kHi);
  const bool hit = ImGui::Button(label, size);
  ImGui::PopStyleColor(4);
  return hit;
}

bool tone(const char *label, const ImVec4 &c, ImVec2 size, bool small) {
  const auto a = [&](float k) { return ImVec4(c.x, c.y, c.z, k); };
  ImGui::PushStyleColor(ImGuiCol_Button, a(0.16f));
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, a(0.30f));
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, a(0.45f));
  ImGui::PushStyleColor(ImGuiCol_Border, a(0.55f));
  ImGui::PushStyleColor(ImGuiCol_Text, ImVec4(c.x + (1.f - c.x) * 0.35f, c.y + (1.f - c.y) * 0.35f, c.z + (1.f - c.z) * 0.35f, 1.f));
  ImGui::PushStyleVar(ImGuiStyleVar_FrameBorderSize, 1.f);
  const bool hit = small ? ImGui::SmallButton(label) : ImGui::Button(label, size);
  ImGui::PopStyleVar();
  ImGui::PopStyleColor(5);
  return hit;
}

bool toggle_btn(const char *label, bool on, bool faint, const ImVec4 *tint) {
  ImGui::PushStyleColor(ImGuiCol_Text, tint ? *tint : on  ? theme::kHi
                                                  : faint ? theme::kDim
                                                          : theme::kSub);
  ImGui::PushStyleColor(ImGuiCol_Button, on ? theme::kFrameOn : theme::kFrame);
  ImGui::PushStyleColor(ImGuiCol_ButtonHovered, on ? theme::kFrameOn : theme::kFrameHi);
  ImGui::PushStyleColor(ImGuiCol_ButtonActive, theme::kFrameOn);
  const bool hit = ImGui::SmallButton(label);
  ImGui::PopStyleColor(4);
  return hit;
}

bool input_text(const char *id, std::string &s, const char *hint) {
  return ImGui::InputTextWithHint(id, hint, s.data(), s.capacity() + 1, ImGuiInputTextFlags_CallbackResize, resize_cb, &s);
}

bool input_multiline(const char *id, std::string &s, ImVec2 size) {
  return ImGui::InputTextMultiline(id, s.data(), s.capacity() + 1, size, ImGuiInputTextFlags_CallbackResize | ImGuiInputTextFlags_WordWrap, resize_cb, &s);
}

} // namespace kit
