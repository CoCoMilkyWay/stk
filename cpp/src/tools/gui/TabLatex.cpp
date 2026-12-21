#include "tools/gui/TabLatex.hpp"
#include "imgui.h"
#include "latex.h"
#include "lib/kit/theme/Theme.hpp"
#include "lib/kit/widget/Latex.hpp"
#include "platform/imgui/graphic_imgui.h"
#include "render.h"

namespace tools::gui {

TabLatexState::TabLatexState() = default;
TabLatexState::~TabLatexState() = default;

void render_tab_latex(TabLatexState &state) {
  // 有新字体则重建字图集
  tex::Font_imgui::rebuildFontAtlasIfNeeded();

  // 输入区
  ImGui::TextDisabled("公式");
  if (ImGui::InputTextMultiline("##latex_input", state.input_buf, sizeof(state.input_buf),
                                ImVec2(-1, 100))) {
    state.need_reparse = true;
  }

  // 设置
  if (ImGui::SliderFloat("字号", &state.text_size, 10.0f, 50.0f)) {
    state.need_reparse = true;
  }

  if (state.need_reparse) {
    state.need_reparse = false;
    state.err_msg.clear();

    // 释放上一份渲染
    state.render.reset();

    // 解析 LaTeX
    std::wstring wlatex = kit::latex::utf8_to_wide(state.input_buf);
    auto *render = tex::LaTeX::parse(wlatex, 0, state.text_size, 5.0f, tex::yellow);
    if (render) {
      state.render.reset(render);
    } else {
      state.err_msg = "LaTeX 解析失败";
    }
  }

  // 错误显示
  if (!state.err_msg.empty()) {
    ImGui::TextColored(kit::theme::kBad, "出错: %s", state.err_msg.c_str());
  }

  // 渲染预览
  ImGui::Separator();
  ImGui::TextDisabled("预览");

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

} // namespace tools::gui
