#include "tools/gui/tab/TabLatex.hpp"
#include "imgui.h"
#include "latex.h"
#include "platform/imgui/graphic_imgui.h"
#include "render.h"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Latex.hpp"

namespace tools::gui {

TabLatexState::TabLatexState() = default;
TabLatexState::~TabLatexState() = default;

void render_tab_latex(TabLatexState &ui) {
  // 有新字体则重建字图集
  tex::Font_imgui::rebuildFontAtlasIfNeeded();

  // 输入区
  ImGui::TextDisabled("公式");
  if (ImGui::InputTextMultiline("##latex_input", ui.input_buf, sizeof(ui.input_buf),
                                ImVec2(-1, 100))) {
    ui.need_reparse = true;
  }

  // 设置
  if (ImGui::SliderFloat("字号", &ui.text_size, 10.0f, 50.0f)) {
    ui.need_reparse = true;
  }

  if (ui.need_reparse) {
    ui.need_reparse = false;
    ui.err_msg.clear();

    // 释放上一份渲染
    ui.render.reset();

    // 解析 LaTeX
    std::wstring wlatex = kit::latex::utf8_to_wide(ui.input_buf);
    auto *render = tex::LaTeX::parse(wlatex, 0, ui.text_size, 5.0f, tex::yellow);
    if (render) {
      ui.render.reset(render);
    } else {
      ui.err_msg = "LaTeX 解析失败";
    }
  }

  // 错误显示
  if (!ui.err_msg.empty()) {
    ImGui::TextColored(kit::theme::kBad, "出错: %s", ui.err_msg.c_str());
  }

  // 渲染预览
  ImGui::Separator();
  ImGui::TextDisabled("预览");

  if (ui.render) {
    ImDrawList *draw_list = ImGui::GetWindowDrawList();
    ImVec2 cursor_pos = ImGui::GetCursorScreenPos();

    // 建 ImGui 绘图上下文
    tex::Graphics2D_imgui g2(draw_list);

    // 平移偏移
    g2.translate(cursor_pos.x, cursor_pos.y);

    // 渲染 LaTeX
    ui.render->draw(g2, 0, 0);

    // 推进光标
    ImGui::Dummy(ImVec2((float)ui.render->getWidth(), (float)ui.render->getHeight()));
  }
}

} // namespace tools::gui
