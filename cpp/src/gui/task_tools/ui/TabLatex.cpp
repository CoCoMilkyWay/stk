#include "gui/task_tools/ui/TabLatex.hpp"
#include "gui/util/Theme.hpp"
#include "imgui.h"
#include "latex.h"
#include "platform/imgui/graphic_imgui.h"
#include "render.h"
#include "utfcpp/utf8.hpp"

namespace GUI::Tools {

LatexEditorState::LatexEditorState() = default;
LatexEditorState::~LatexEditorState() = default;

static std::wstring utf8ToWide(std::string_view s) {
  auto u16 = utf8::utf8to16(s);
  return {u16.begin(), u16.end()};
}

void DrawLatexEditor(LatexEditorState &state) {
  // 有新字体则重建字图集
  tex::Font_imgui::rebuildFontAtlasIfNeeded();

  // 输入区
  ImGui::Text("LaTeX Input:");
  if (ImGui::InputTextMultiline("##latex_input", state.input_buffer, sizeof(state.input_buffer),
                                ImVec2(-1, 100))) {
    state.need_reparse = true;
  }

  // 设置
  if (ImGui::SliderFloat("Text Size", &state.text_size, 10.0f, 50.0f)) {
    state.need_reparse = true;
  }

  if (state.need_reparse) {
    state.need_reparse = false;
    state.error_msg.clear();

    // 释放上一份渲染
    state.render.reset();

    // 解析 LaTeX
    std::wstring wlatex = utf8ToWide(state.input_buffer);
    auto *render = tex::LaTeX::parse(wlatex, 0, state.text_size, 5.0f, tex::yellow);
    if (render) {
      state.render.reset(render);
    } else {
      state.error_msg = "Failed to parse LaTeX";
    }
  }

  // 错误显示
  if (!state.error_msg.empty()) {
    ImGui::TextColored(GUI::theme::kBad, "Error: %s", state.error_msg.c_str());
  }

  // 渲染预览
  ImGui::Separator();
  ImGui::Text("Preview:");

  if (state.render) {
    ImDrawList *draw_list = ImGui::GetWindowDrawList();
    ImVec2 cursor_pos = ImGui::GetCursorScreenPos();

    // 建 ImGui 绘图上下文
    tex::Graphics2D_imgui g2(draw_list);

    // 平移偏移
    g2.translate(cursor_pos.x, cursor_pos.y);

    // 渲染 LaTeX
    state.render->draw(g2, 0, 0);

    // 推进光标
    ImGui::Dummy(ImVec2((float)state.render->getWidth(), (float)state.render->getHeight()));
  }
}

} // namespace GUI::Tools
