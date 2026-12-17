#include "gui/Gui.hpp"
#include "gui/Tasks.hpp"
#include "gui/icon_bar/IconBar.hpp"
#include "gui/util/Kit.hpp" // accent / tip
#include "gui/util/Theme.hpp"
#include "imgui.h"
#include "implot.h"
#include "shared/SharedData.hpp"
#include <cassert>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <string>
#include <string_view>
#include <vector>

namespace GUI {

// 行状态: 上一行 (刚交的项) 行尾一个小圆点, 色查全局色表; 进行中呼吸, 且点前标进度 (状态字里带 % 的那段); 悬停点看状态字
static void DrawStatus(const TaskStatus &s) {
  if (s.kind == TaskStatus::Kind::None || s.text.empty())
    return;
  const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
  const float h = ImGui::GetTextLineHeight(), r = h * 0.18f;
  const float x = ImGui::GetCursorScreenPos().x + ImGui::GetContentRegionAvail().x - r * 2.0f, y = (a.y + b.y) * 0.5f;
  const bool busy = s.kind == TaskStatus::Kind::Busy;
  ImVec4 c = StatusColor(s.kind);
  if (busy)
    c.w = 0.55f + 0.45f * static_cast<float>(std::sin(ImGui::GetTime() * 4.0));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddCircleFilled(ImVec2(x, y), r, ImGui::GetColorU32(c));
  const size_t pc = s.text.rfind('%'), sp = pc == std::string::npos ? pc : s.text.rfind(' ', pc);
  const std::string pct = busy && pc != std::string::npos ? s.text.substr(sp == std::string::npos ? 0 : sp + 1, pc - (sp == std::string::npos ? 0 : sp + 1) + 1) : std::string();
  const float tw = pct.empty() ? 0.0f : ImGui::CalcTextSize(pct.c_str()).x + r * 2.0f;
  if (!pct.empty())
    dl->AddText(ImVec2(x - tw, y - h * 0.5f), ImGui::GetColorU32(theme::kSub), pct.c_str());
  if (ImGui::IsMouseHoveringRect(ImVec2(x - tw - r * 2.0f, a.y), ImVec2(x + r * 2.0f, b.y)))
    tip("%s", s.text.c_str());
}

// idx == -1 任务行, >= 0 子行
static void DrawRowStatus(const SharedData &data, const TaskHandle &t, int idx) { DrawStatus(RowStatus(data, t, idx)); }

void LoadFonts(float dpi_scale) {
  const char *main_path = "fonts/MapleMonoNormal-NF-CN-Regular.ttf";
  const char *fallback_path = "fonts/DroidSansFallbackFull.ttf";
  assert(std::ifstream(main_path).good() && "Font file not found!");
  assert(std::ifstream(fallback_path).good() && "Fallback font file not found!");

  const float base_font_size = 16.0f;
  const float font_size = base_font_size * dpi_scale;

  ImGuiIO &io = ImGui::GetIO();
  io.Fonts->Clear();
  ImFontConfig config;
  config.PixelSnapH = false; // Better for CJK
  config.OversampleH = 1;
  config.OversampleV = 1;
  config.RasterizerDensity = dpi_scale; // Key: high-res font rendering
  [[maybe_unused]] const ImFont *font = io.Fonts->AddFontFromFileTTF(main_path, font_size, &config);
  assert(font);
  config.MergeMode = true;
  font = io.Fonts->AddFontFromFileTTF(fallback_path, font_size, &config);
  assert(font);
}

void ApplyTheme(float dpi_scale) {
  using namespace theme;
  ImGui::StyleColorsDark();
  ImGuiStyle &s = ImGui::GetStyle();
  ImVec4 *c = s.Colors;
  c[ImGuiCol_Text] = kText;
  c[ImGuiCol_TextDisabled] = kDim;
  c[ImGuiCol_WindowBg] = kBg;
  c[ImGuiCol_ChildBg] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_PopupBg] = kPopup;
  c[ImGuiCol_Border] = kLine;
  c[ImGuiCol_BorderShadow] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_FrameBg] = kFrame;
  c[ImGuiCol_FrameBgHovered] = kFrameHi;
  c[ImGuiCol_FrameBgActive] = kFrameOn;
  c[ImGuiCol_TitleBg] = kBg;
  c[ImGuiCol_TitleBgActive] = kPanel[1];
  c[ImGuiCol_TitleBgCollapsed] = kBg;
  c[ImGuiCol_MenuBarBg] = kPanel[1];
  c[ImGuiCol_ScrollbarBg] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_ScrollbarGrab] = rgb(0x2a2f3a);
  c[ImGuiCol_ScrollbarGrabHovered] = rgb(0x353b47);
  c[ImGuiCol_ScrollbarGrabActive] = rgb(0x404756);
  c[ImGuiCol_CheckMark] = kGrab;
  c[ImGuiCol_SliderGrab] = kGrab;
  c[ImGuiCol_SliderGrabActive] = rgb(0x7aa3f2);
  c[ImGuiCol_Button] = kFrame;
  c[ImGuiCol_ButtonHovered] = kFrameHi;
  c[ImGuiCol_ButtonActive] = kFrameOn;
  c[ImGuiCol_Header] = kSel;
  c[ImGuiCol_HeaderHovered] = kHover;
  c[ImGuiCol_HeaderActive] = kPress;
  c[ImGuiCol_Separator] = kLine;
  c[ImGuiCol_SeparatorHovered] = rgb(0x3a4150);
  c[ImGuiCol_SeparatorActive] = kGrab;
  c[ImGuiCol_ResizeGrip] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_ResizeGripHovered] = rgb(0x3a4150);
  c[ImGuiCol_ResizeGripActive] = kGrab;
  // 标签页 = 分段按钮的样子 (无底线 / 顶线): 未选透明, 选中亮底
  c[ImGuiCol_Tab] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TabHovered] = kFrameHi;
  c[ImGuiCol_TabSelected] = kFrameOn;
  c[ImGuiCol_TabSelectedOverline] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TabDimmed] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TabDimmedSelected] = kFrame;
  c[ImGuiCol_TabDimmedSelectedOverline] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TableHeaderBg] = kFrame;
  c[ImGuiCol_TableBorderStrong] = rgb(0x363c48); // 表头下沿 / 表格外沿
  c[ImGuiCol_TableBorderLight] = kLineFaint;
  c[ImGuiCol_TableRowBg] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TableRowBgAlt] = ImVec4(1.f, 1.f, 1.f, 0.015f);
  c[ImGuiCol_TextSelectedBg] = rgb(0x2e4470);
  c[ImGuiCol_NavCursor] = kGrab;
  s.WindowRounding = 0;
  s.ChildRounding = 4 * dpi_scale;
  s.PopupRounding = 4 * dpi_scale;
  s.FrameRounding = 3 * dpi_scale;
  s.GrabRounding = 3 * dpi_scale;
  s.TabRounding = 3 * dpi_scale;
  s.ScrollbarRounding = 6 * dpi_scale;
  s.WindowBorderSize = 1;
  s.ChildBorderSize = 1;
  s.PopupBorderSize = 1;
  s.FrameBorderSize = 0;
  s.TabBarBorderSize = 0;
  s.TabBarOverlineSize = 0;
  // ImPlot: 各色默认随 ImGui (轴字 / 网格 / 边), 只把图框与图底改透明, 轴字用次要色 (网格 = 其 25%)
  ImPlotStyle &p = ImPlot::GetStyle();
  p.Colors[ImPlotCol_FrameBg] = ImVec4(0, 0, 0, 0);
  p.Colors[ImPlotCol_PlotBg] = ImVec4(0, 0, 0, 0);
  p.Colors[ImPlotCol_AxisText] = kSub;
}

// Shared business logic: Draw GUI layout (called by both OpenGL and Vulkan pipelines)
void DrawGUILayout(SharedData &data, TaskTree &tree) {

  // 帧首: 全部任务 Update (无论选中) —— 状态标签/使能同帧就绪,
  // 左栏不依赖 "打开过页面" 的上一帧缓存
  for (auto &t : tree.tasks)
    if (t.Update)
      t.Update(data);

  // Get window size
  int display_w = (int)ImGui::GetIO().DisplaySize.x;
  int display_h = (int)ImGui::GetIO().DisplaySize.y;

  // Left panel: 多层选择栏 (任务树, 叶子=可选项; 纯渲染, 不认识任何具体任务)
  ImGui::SetNextWindowPos(ImVec2(0, 0));
  ImGui::SetNextWindowSize(ImVec2(200, display_h));
  ImGui::Begin("Tasks", nullptr, ImGuiWindowFlags_NoTitleBar | ImGuiWindowFlags_NoMove | ImGuiWindowFlags_NoResize | ImGuiWindowFlags_NoCollapse);

  // Task tree (leave minimal space for compact icon bar)
  ImGui::BeginChild("TaskList", ImVec2(0, -ImGui::GetTextLineHeightWithSpacing() * 1.2f), false);
  const int task0 = tree.selected, tab0 = tree.tasks[task0].selected_tab;

  for (int i = 0; i < (int)tree.tasks.size(); i++) {
    TaskHandle &t = tree.tasks[i];

    if (t.tabs.empty()) {
      // 无子项: 直接作为叶子
      bool enabled = t.Enabled ? t.Enabled(data, -1) : true;
      bool is_selected = (tree.selected == i);
      char name_label[256];
      snprintf(name_label, sizeof(name_label), "%s###Task_%d", t.name.c_str(), i);
      if (!enabled)
        ImGui::BeginDisabled();
      // 与有子项的任务行同形 (同一缩进 / 行高), 叶子不带箭头
      ImGui::TreeNodeEx(name_label, ImGuiTreeNodeFlags_Leaf | ImGuiTreeNodeFlags_NoTreePushOnOpen | ImGuiTreeNodeFlags_FramePadding | ImGuiTreeNodeFlags_SpanAvailWidth |
                                        (is_selected ? ImGuiTreeNodeFlags_Selected : 0));
      if (ImGui::IsItemClicked())
        tree.Select(i, -1);
      if (is_selected)
        accent();
      if (!enabled)
        ImGui::EndDisabled();
      DrawRowStatus(data, t, -1);
    } else {
      // 有子项: 父节点可展开 (本身不可选), 子项为叶子 (按 '/' 分组的收进组节点, 组节点同样只折叠不可选)
      char header_label[256];
      snprintf(header_label, sizeof(header_label), "%s###TaskHeader_%d", t.name.c_str(), i);
      // 父节点选中态: 任一子项被选中时名字提亮 (不铺底, 底只给选中的叶子)
      ImGui::PushStyleColor(ImGuiCol_Text, tree.selected == i ? theme::kHi : theme::kText);
      const bool opened = ImGui::TreeNodeEx(header_label, ImGuiTreeNodeFlags_DefaultOpen | ImGuiTreeNodeFlags_FramePadding | ImGuiTreeNodeFlags_SpanAvailWidth);
      ImGui::PopStyleColor();
      DrawRowStatus(data, t, -1);
      if (opened) {
        // 子项的缩进引导线: 自父行箭头正下方起, 到末个子项止
        const ImVec2 g0 = ImGui::GetCursorScreenPos();
        const float gx = g0.x - ImGui::GetStyle().IndentSpacing + ImGui::GetStyle().FramePadding.x + ImGui::GetFontSize() * 0.5f;
        bool any = false;
        // path = 当前所在的各层组 (各为子行名的前缀, 含末尾 '/'); 其前 shown 层已展开, 其后折起 (子行不画)
        // 组行与子行同格式 ("▸ 组名" 对 "  叶名", 与同级对齐), 点击切折叠; 展开态存窗口状态表; 选中的叶子 = 选中底 + 左缘竖条, 其所在组名提亮
        std::vector<std::string_view> path;
        size_t shown = 0;
        for (int j = 0; j < (int)t.tabs.size(); j++) {
          const std::string_view name = t.tabs[j];
          std::vector<std::string_view> groups;
          for (size_t p = name.find('/'); p != std::string_view::npos; p = name.find('/', p + 1))
            groups.push_back(name.substr(0, p + 1));
          size_t k = 0;
          while (k < path.size() && k < groups.size() && path[k] == groups[k])
            ++k;
          for (; path.size() > k; path.pop_back())
            if (shown == path.size())
              ImGui::Unindent(), --shown;
          while (path.size() < groups.size()) {
            const bool visible = shown == path.size();
            const size_t from = path.empty() ? 0 : path.back().size();
            const std::string_view g = groups[path.size()];
            path.push_back(g);
            if (!visible)
              continue;
            int hi = j;
            while (hi < (int)t.tabs.size() && std::string_view(t.tabs[hi]).starts_with(g))
              ++hi;
            ImGuiStorage *st = ImGui::GetStateStorage();
            // 组的身份 = 整段前缀 g (外层组与其首个子组同起于子行 j, 不能拿 j 作键)
            const ImGuiID key = ImGui::GetID(("TaskGroupOpen_" + std::to_string(i) + "_" + std::string(g)).c_str());
            const bool open = st->GetBool(key, path.size() > 1);
            char group_label[256];
            snprintf(group_label, sizeof(group_label), "%s %.*s###TaskGroup_%d_%.*s", open ? "▾" : "▸", (int)(g.size() - 1 - from), g.data() + from, i, (int)g.size(), g.data());
            ImGui::PushStyleColor(ImGuiCol_Text, tree.selected == i && t.selected_tab >= j && t.selected_tab < hi ? theme::kHi : theme::kText);
            if (ImGui::Selectable(group_label, false))
              st->SetBool(key, !open);
            ImGui::PopStyleColor();
            any = true;
            DrawStatus(SpanStatus(data, t, j, hi));
            if (open)
              ImGui::Indent(), ++shown;
          }
          if (shown != path.size())
            continue;
          const std::string_view leaf = name.substr(groups.empty() ? 0 : groups.back().size());
          bool enabled = t.Enabled ? t.Enabled(data, j) : true;
          bool is_selected = (tree.selected == i && t.selected_tab == j);
          char child_label[256];
          snprintf(child_label, sizeof(child_label), "  %.*s###%d_%d", (int)leaf.size(), leaf.data(), i, j);
          if (!enabled)
            ImGui::BeginDisabled();
          if (ImGui::Selectable(child_label, is_selected)) {
            tree.Select(i, j);
          }
          if (is_selected)
            accent();
          any = true;
          if (!enabled) {
            if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
              tip("Tab not ready");
            ImGui::EndDisabled();
          }
          DrawRowStatus(data, t, j);
        }
        for (; shown > 0; --shown)
          ImGui::Unindent();
        if (any)
          ImGui::GetWindowDrawList()->AddLine(ImVec2(gx, g0.y), ImVec2(gx, ImGui::GetItemRectMax().y), ImGui::GetColorU32(theme::kLine));
        ImGui::TreePop();
      }
    }
  }
  if (data.reinit.on_leave && (tree.selected != task0 || tree.tasks[tree.selected].selected_tab != tab0))
    data.reinit.requested = true; // 下一帧首重启, 留在新选中的页

  ImGui::EndChild();

  // Icon bar at bottom
  ImGui::Separator();
  IconBar::Draw();

  ImGui::End();

  // Right panel: Selected leaf content (full height)
  ImGui::SetNextWindowPos(ImVec2(200, 0));
  ImGui::SetNextWindowSize(ImVec2(display_w - 200, display_h));
  ImGui::Begin("Panel", nullptr, ImGuiWindowFlags_NoTitleBar | ImGuiWindowFlags_NoMove | ImGuiWindowFlags_NoResize | ImGuiWindowFlags_NoCollapse);

  if (tree.selected >= 0 && tree.selected < (int)tree.tasks.size()) {
    TaskHandle &t = tree.tasks[tree.selected];
    int idx = t.selected_tab;
    if (!t.tabs.empty() && (idx < 0 || idx >= (int)t.tabs.size()))
      idx = 0;
    assert(t.Draw && "task must provide Draw");
    if (t.Enabled && !t.Enabled(data, idx)) // 选中后才变不可用 (进程内重启回到原页, 输入还没就绪)
      ImGui::TextDisabled("Tab not ready");
    else
      t.Draw(data, idx);
  }

  ImGui::End();
}

} // namespace GUI
