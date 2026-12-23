#include "shell/gui/window/Gui.hpp"
#include "imgui.h"
#include "implot.h"
#include "shared/app/SharedData.hpp"
#include "shared/gui/chart/Chart.hpp" // kPlotTint / kGridAlpha; 经 Palette.hpp: ring
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp" // accent / tip / em
#include "shell/gui/window/IconBar.hpp"
#include "shell/gui/window/Tasks.hpp"
#include <algorithm>
#include <cassert>
#include <cfloat>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace shell::gui {

constexpr float kSideEm = 12.5f; // 左栏宽 [字宽]

namespace {

// 行状态: 上一行 (刚交的项) 行尾一个小圆点, 色查全局色表; 进行中呼吸 (进度看右下角的气泡); 悬停点看状态字
void draw_status(const state::TaskStatus &s) {
  if (s.kind == state::TaskStatus::Kind::None || s.text.empty())
    return;
  const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
  const float r = ImGui::GetTextLineHeight() * 0.18f;
  const float x = ImGui::GetCursorScreenPos().x + ImGui::GetContentRegionAvail().x - r * 2.0f, y = (a.y + b.y) * 0.5f;
  ImVec4 c = kit::status_color(s.kind);
  if (s.kind == state::TaskStatus::Kind::Busy)
    c.w = 0.55f + 0.45f * static_cast<float>(std::sin(ImGui::GetTime() * 4.0));
  ImGui::GetWindowDrawList()->AddCircleFilled(ImVec2(x, y), r, ImGui::GetColorU32(c));
  if (ImGui::IsMouseHoveringRect(ImVec2(x - r * 3.0f, a.y), ImVec2(x + r * 2.0f, b.y)))
    kit::tip("%s", s.text.c_str());
}

// ---- 进度气泡 ----
// 某页从「不在跑」变「在跑」(紫) 即在右下角弹一枚: 首行 = 任务 › 页 · ×, 次行 = 状态字 + 细进度条 (字里带 % 即按它, 否则来回滚);
//   跑完: 好 / 灰 / 无标签 = 绿「done」停 kToastLinger 秒后淡出, 提醒 / 出错 = 黄 / 红常留到点 ×; 点气泡 = 跳到该页 (跑完的随之收起).
//   自下往上叠, 至多 kToastMax 枚, 余者合一枚「还有 n 项」; 一段在跑持续满 kToastDelay 秒才弹 (一闪而过的不弹; 开机与平时同一规矩),
//     一段只弹一次 (点 × 收起后不再弹, 停了再跑才算新的一段); 灰的后台常态不算在跑;
//   状态标了 quiet 的 (随交互的短读 / 后台例行的一拍) 不弹, 也不唤回跑完的气泡
constexpr double kToastDelay = 1.5, kToastLinger = 2.0, kToastFade = 0.5;
constexpr size_t kToastMax = 4;
struct Toast {
  int task, tab; // tab = −1: 无子项的任务
  std::string title;
  state::TaskStatus st;
  double done = -1; // 跑完的时刻 (−1 = 在跑)
  bool sticky() const { return done >= 0 && (st.kind == state::TaskStatus::Kind::Warn || st.kind == state::TaskStatus::Kind::Error); }
};
struct Toasts {
  std::vector<Toast> list;
  std::map<std::pair<int, int>, double> since; // 在跑的页 → 本段起跑时刻 (停跑即移出)
  std::set<std::pair<int, int>> spell;         // 本段在跑已弹过的页 (停跑即移出)
};
Toasts g_toasts;

std::string toast_title(const kit::TaskHandle &t, int tab) {
  if (tab < 0)
    return t.name;
  std::string s = t.name + " › ";
  for (const char c : t.tabs[static_cast<size_t>(tab)])
    s += c == '/' ? std::string(" › ") : std::string(1, c);
  return s;
}
// 状态字里带 % 的那段 → 进度 [0, 1]; 没有 = 负 (不定进度)
float toast_frac(const std::string &s) {
  const size_t pc = s.rfind('%');
  if (pc == std::string::npos)
    return -1.0f;
  const size_t sp = s.rfind(' ', pc);
  return std::clamp(std::strtof(s.c_str() + (sp == std::string::npos ? 0 : sp + 1), nullptr) / 100.0f, 0.0f, 1.0f);
}

// 每帧 (任务 update 之后): 各页状态的变化 → 生成 / 更新 / 收起气泡
void update_toasts(const state::SharedData &data, const TaskTree &tree) {
  Toasts &g = g_toasts;
  const double now = ImGui::GetTime();
  const auto visit = [&](int i, int j) {
    const state::TaskStatus s = row_status(data, tree.tasks[static_cast<size_t>(i)], j);
    const std::pair<int, int> k{i, j};
    const auto x = std::ranges::find_if(g.list, [&](const Toast &y) { return y.task == i && y.tab == j; });
    if (s.kind == state::TaskStatus::Kind::Busy) {
      if (x != g.list.end()) {
        if (x->done < 0 || !s.quiet)
          x->st = s, x->done = -1;
      } else if (!s.quiet && now - g.since.try_emplace(k, now).first->second >= kToastDelay && g.spell.insert(k).second)
        g.list.push_back({i, j, toast_title(tree.tasks[static_cast<size_t>(i)], j), s});
      return;
    }
    g.since.erase(k);
    g.spell.erase(k);
    if (x != g.list.end() && x->done < 0) {
      x->st = s.kind == state::TaskStatus::Kind::Warn || s.kind == state::TaskStatus::Kind::Error ? s : state::TaskStatus{state::TaskStatus::Kind::Ready, "done"};
      x->done = now;
    }
  };
  for (int i = 0; i < static_cast<int>(tree.tasks.size()); ++i) {
    const kit::TaskHandle &t = tree.tasks[static_cast<size_t>(i)];
    if (t.tabs.empty())
      visit(i, -1);
    for (int j = 0; j < static_cast<int>(t.tabs.size()); ++j)
      visit(i, j);
  }
  std::erase_if(g.list, [&](const Toast &y) { return y.done >= 0 && !y.sticky() && now > y.done + kToastLinger + kToastFade; });
}

// 画气泡 (最上层; 两主窗不抢前): 自右下角往上叠
void draw_toasts(TaskTree &tree) {
  Toasts &g = g_toasts;
  if (g.list.empty())
    return;
  const double now = ImGui::GetTime();
  const float em = ImGui::GetFontSize(), w = em * 18.0f, margin = em * 0.6f;
  const ImVec2 disp = ImGui::GetIO().DisplaySize;
  constexpr ImGuiWindowFlags kFlags = ImGuiWindowFlags_NoDecoration | ImGuiWindowFlags_AlwaysAutoResize | ImGuiWindowFlags_NoSavedSettings |
                                      ImGuiWindowFlags_NoFocusOnAppearing | ImGuiWindowFlags_NoNav | ImGuiWindowFlags_NoMove;
  float y = disp.y - margin;
  const auto begin = [&](const std::string &id, float alpha) {
    ImGui::SetNextWindowPos(ImVec2(disp.x - margin, y), ImGuiCond_Always, ImVec2(1, 1));
    ImGui::SetNextWindowSizeConstraints(ImVec2(w, 0), ImVec2(w, FLT_MAX));
    ImGui::PushStyleVar(ImGuiStyleVar_Alpha, alpha);
    ImGui::PushStyleVar(ImGuiStyleVar_WindowRounding, em * 0.35f);
    ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(em * 0.6f, em * 0.4f));
    ImGui::PushStyleColor(ImGuiCol_WindowBg, kit::theme::kPopup);
    ImGui::Begin(id.c_str(), nullptr, kFlags);
  };
  const auto end = [&] {
    y -= ImGui::GetWindowHeight() + em * 0.4f;
    ImGui::End();
    ImGui::PopStyleColor();
    ImGui::PopStyleVar(3);
  };
  int drop = -1; // 收起的 (点 × / 点了跑完的)
  const size_t n = std::min(g.list.size(), kToastMax);
  for (size_t k = 0; k < n; ++k) {
    Toast &x = g.list[k];
    const float alpha = x.done < 0 || x.sticky() ? 1.0f : static_cast<float>(std::clamp((x.done + kToastLinger + kToastFade - now) / kToastFade, 0.0, 1.0));
    begin("##toast" + std::to_string(x.task) + "_" + std::to_string(x.tab), alpha);
    ImGui::PushStyleColor(ImGuiCol_Text, kit::theme::kHi);
    ImGui::TextUnformatted(x.title.c_str());
    ImGui::PopStyleColor();
    ImGui::SameLine();
    ImGui::SetCursorPosX(ImGui::GetCursorPosX() + std::max(0.0f, ImGui::GetContentRegionAvail().x - ImGui::CalcTextSize("×").x - ImGui::GetStyle().FramePadding.x * 2.0f));
    ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(0, 0, 0, 0));
    if (ImGui::SmallButton("×"))
      drop = static_cast<int>(k);
    ImGui::PopStyleColor();
    const ImVec4 c = kit::status_color(x.st.kind);
    ImGui::TextColored(c, "%s", x.st.text.c_str());
    // 细进度条: 在跑 = 按 % (无 % 来回滚), 跑完 = 满条着结果色
    const ImVec2 p = ImGui::GetCursorScreenPos();
    const float bw = ImGui::GetContentRegionAvail().x, bh = std::max(2.0f, em * 0.18f);
    ImDrawList *dl = ImGui::GetWindowDrawList();
    dl->AddRectFilled(p, ImVec2(p.x + bw, p.y + bh), ImGui::GetColorU32(kit::theme::kFrame), bh);
    const float f = x.done >= 0 ? 1.0f : toast_frac(x.st.text);
    if (f >= 0)
      dl->AddRectFilled(p, ImVec2(p.x + bw * f, p.y + bh), ImGui::GetColorU32(c), bh);
    else {
      const float u = static_cast<float>(std::fmod(now * 0.8, 1.0)), a = std::max(0.0f, u * 1.3f - 0.3f), b = std::min(1.0f, u * 1.3f);
      dl->AddRectFilled(ImVec2(p.x + bw * a, p.y), ImVec2(p.x + bw * b, p.y + bh), ImGui::GetColorU32(c), bh);
    }
    ImGui::Dummy(ImVec2(bw, bh));
    if (drop < 0 && ImGui::IsWindowHovered() && !ImGui::IsAnyItemHovered() && ImGui::IsMouseClicked(ImGuiMouseButton_Left)) {
      tree.select(x.task, x.tab);
      if (x.done >= 0)
        drop = static_cast<int>(k);
    }
    end();
  }
  if (g.list.size() > n) {
    begin("##toast_more", 1.0f);
    ImGui::TextDisabled("还有 %zu 项", g.list.size() - n);
    end();
  }
  if (drop >= 0)
    g.list.erase(g.list.begin() + drop);
}

// idx == -1 任务行, >= 0 子行
void draw_row_status(const state::SharedData &data, const kit::TaskHandle &t, int idx) { draw_status(row_status(data, t, idx)); }

} // namespace

void load_fonts(float dpi_scale) {
  const char *main_path = "fonts/MapleMonoNormal-NF-CN-Regular.ttf";
  const char *fallback_path = "fonts/DroidSansFallbackFull.ttf";
  assert(std::ifstream(main_path).good() && "Font file not found!");
  assert(std::ifstream(fallback_path).good() && "Fallback font file not found!");

  const float base_font_size = 16.0f;
  const float font_size = base_font_size * dpi_scale;

  ImGuiIO &io = ImGui::GetIO();
  io.Fonts->Clear();
  ImFontConfig cfg;
  cfg.PixelSnapH = false; // Better for CJK
  cfg.OversampleH = 1;
  cfg.OversampleV = 1;
  cfg.RasterizerDensity = dpi_scale; // Key: high-res font rendering
  [[maybe_unused]] const ImFont *font = io.Fonts->AddFontFromFileTTF(main_path, font_size, &cfg);
  assert(font);
  cfg.MergeMode = true;
  font = io.Fonts->AddFontFromFileTTF(fallback_path, font_size, &cfg);
  assert(font);
}

void apply_theme(float dpi_scale) {
  using namespace kit::theme;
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
  c[ImGuiCol_ScrollbarGrabHovered] = rgb(0x363c49);
  c[ImGuiCol_ScrollbarGrabActive] = rgb(0x424a5a);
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
  // 标签页 = 档位按钮条的样子 (无底线 / 顶线): 未选透明, 选中亮底
  c[ImGuiCol_Tab] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TabHovered] = kFrameHi;
  c[ImGuiCol_TabSelected] = kFrameOn;
  c[ImGuiCol_TabSelectedOverline] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TabDimmed] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TabDimmedSelected] = kFrame;
  c[ImGuiCol_TabDimmedSelectedOverline] = ImVec4(0, 0, 0, 0);
  // 表头 = 一层薄底 + 下沿实线 (列名次要色, 见 shared/gui/table/Columns.hpp)
  c[ImGuiCol_TableHeaderBg] = rgb(0x171a20);
  c[ImGuiCol_TableBorderStrong] = rgb(0x363c48); // 表头下沿 / 表格外沿
  c[ImGuiCol_TableBorderLight] = kLineFaint;
  c[ImGuiCol_TableRowBg] = ImVec4(0, 0, 0, 0);
  c[ImGuiCol_TableRowBgAlt] = ImVec4(1.f, 1.f, 1.f, 0.015f);
  c[ImGuiCol_TextSelectedBg] = rgb(0x2e4470);
  c[ImGuiCol_NavCursor] = kGrab;
  c[ImGuiCol_ModalWindowDimBg] = ImVec4(0, 0, 0, 0.55f);
  // 尺寸 (逻辑像素, 末了整体乘 dpi_scale): 比 ImGui 缺省略松 (控件内边距 / 行距 / 格内边距), 滚动条细, 节标题的线 1 px 且字靠左
  s.WindowPadding = ImVec2(10, 8);
  s.FramePadding = ImVec2(6, 3);
  s.ItemSpacing = ImVec2(8, 5);
  s.ItemInnerSpacing = ImVec2(5, 4);
  s.CellPadding = ImVec2(6, 3);
  s.ScrollbarSize = 10;
  s.GrabMinSize = 10;
  s.SeparatorTextBorderSize = 1;
  s.SeparatorTextPadding = ImVec2(0, 3);
  s.WindowRounding = 0;
  s.ChildRounding = 5;
  s.PopupRounding = 5;
  s.FrameRounding = 4;
  s.GrabRounding = 4;
  s.TabRounding = 4;
  s.ScrollbarRounding = 6;
  s.WindowBorderSize = 1;
  s.ChildBorderSize = 1;
  s.PopupBorderSize = 1;
  s.FrameBorderSize = 0;
  s.TabBarBorderSize = 0;
  s.TabBarOverlineSize = 0;
  s.ScaleAllSizes(dpi_scale);
  // ImPlot: 图框透明, 绘图区一层极淡的底 + 淡网格 (数据为主), 轴字次要色; 图例 = 悬停卡的底与边; 框选同滑杆色; 缺省色表 = 行色环 (kit::ring, 前几条彼此最远)
  ImPlotStyle &p = ImPlot::GetStyle();
  p.Colors[ImPlotCol_FrameBg] = ImVec4(0, 0, 0, 0);
  p.Colors[ImPlotCol_PlotBg] = ImVec4(1, 1, 1, kit::kPlotTint);
  p.Colors[ImPlotCol_PlotBorder] = kLine;
  p.Colors[ImPlotCol_AxisText] = kSub;
  p.Colors[ImPlotCol_AxisGrid] = fade(kText, kit::kGridAlpha);
  p.Colors[ImPlotCol_AxisBgHovered] = kHover;
  p.Colors[ImPlotCol_AxisBgActive] = kPress;
  p.Colors[ImPlotCol_LegendBg] = kPopup;
  p.Colors[ImPlotCol_LegendBorder] = kLine;
  p.Colors[ImPlotCol_LegendText] = kText;
  p.Colors[ImPlotCol_TitleText] = kText;
  p.Colors[ImPlotCol_InlayText] = kSub;
  p.Colors[ImPlotCol_Crosshairs] = fade(kText, 0.5f);
  p.Colors[ImPlotCol_Selection] = kGrab;
  p.LegendPadding = ImVec2(6 * dpi_scale, 4 * dpi_scale);
  p.LegendInnerPadding = ImVec2(4 * dpi_scale, 2 * dpi_scale);
  constexpr const char *kRing = "stk.ring";
  constexpr int kRingN = 10;
  if (ImPlot::GetColormapIndex(kRing) < 0) {
    ImVec4 ring[kRingN];
    for (int i = 0; i < kRingN; ++i)
      ring[i] = kit::ring(i);
    ImPlot::AddColormap(kRing, ring, kRingN, true);
  }
  p.Colormap = ImPlot::GetColormapIndex(kRing);
}

std::string window_title(const TaskTree &tree) {
  const kit::TaskHandle &t = tree.tasks[static_cast<size_t>(tree.selected)];
  return std::string(kAppName) + " — " + toast_title(t, t.tabs.empty() ? -1 : std::clamp(t.selected_tab, 0, static_cast<int>(t.tabs.size()) - 1));
}

// 共享的界面逻辑: 画整页 (OpenGL / Vulkan 两后端同调)
void draw_gui_layout(state::SharedData &data, TaskTree &tree) {

  // 帧首: 全部任务 update (无论选中) —— 状态标签/使能同帧就绪,
  // 左栏不依赖 "打开过页面" 的上一帧缓存
  for (auto &t : tree.tasks)
    if (t.update)
      t.update(data);
  update_toasts(data, tree);

  // 窗口尺寸
  int display_w = (int)ImGui::GetIO().DisplaySize.x;
  int display_h = (int)ImGui::GetIO().DisplaySize.y;

  // 两主窗无边框 (边框宽在 Begin 时定, 随即弹回: 页里开的弹窗照常有边); 左栏宽按字宽 (随 DPI), 底深一层, 右缘一道分隔线
  constexpr ImGuiWindowFlags kMainFlags = ImGuiWindowFlags_NoTitleBar | ImGuiWindowFlags_NoMove | ImGuiWindowFlags_NoResize | ImGuiWindowFlags_NoCollapse | ImGuiWindowFlags_NoBringToFrontOnFocus;
  const float side_w = std::round(kit::em(kSideEm));

  // Left panel: 多层选择栏 (任务树, 叶子=可选项; 纯渲染, 不认识任何具体任务)
  ImGui::SetNextWindowPos(ImVec2(0, 0));
  ImGui::SetNextWindowSize(ImVec2(side_w, display_h));
  ImGui::PushStyleColor(ImGuiCol_WindowBg, kit::theme::kPanel[0]);
  ImGui::PushStyleVar(ImGuiStyleVar_WindowBorderSize, 0.0f);
  ImGui::Begin("Tasks", nullptr, kMainFlags);
  ImGui::PopStyleVar();
  ImGui::PopStyleColor();
  {
    ImDrawList *dl = ImGui::GetWindowDrawList();
    dl->PushClipRectFullScreen();
    dl->AddLine(ImVec2(side_w - 0.5f, 0), ImVec2(side_w - 0.5f, static_cast<float>(display_h)), ImGui::GetColorU32(kit::theme::kLine));
    dl->PopClipRect();
  }

  // Task tree (leave minimal space for compact icon bar)
  ImGui::BeginChild("TaskList", ImVec2(0, -ImGui::GetTextLineHeightWithSpacing() * 1.2f), false);
  const int task0 = tree.selected, tab0 = tree.tasks[task0].selected_tab;

  for (int i = 0; i < (int)tree.tasks.size(); i++) {
    kit::TaskHandle &t = tree.tasks[i];

    if (t.tabs.empty()) {
      // 无子项: 直接作为叶子
      bool enabled = t.enabled ? t.enabled(data, -1) : true;
      bool is_selected = (tree.selected == i);
      char name_label[256];
      snprintf(name_label, sizeof(name_label), "%s###Task_%d", t.name.c_str(), i);
      if (!enabled)
        ImGui::BeginDisabled();
      // 与有子项的任务行同形 (同一缩进 / 行高), 叶子不带箭头
      ImGui::TreeNodeEx(name_label, ImGuiTreeNodeFlags_Leaf | ImGuiTreeNodeFlags_NoTreePushOnOpen | ImGuiTreeNodeFlags_FramePadding | ImGuiTreeNodeFlags_SpanAvailWidth |
                                        (is_selected ? ImGuiTreeNodeFlags_Selected : 0));
      if (ImGui::IsItemClicked())
        tree.select(i, -1);
      if (is_selected)
        kit::accent();
      if (!enabled)
        ImGui::EndDisabled();
      draw_row_status(data, t, -1);
    } else {
      // 有子项: 父节点可展开 (本身不可选), 子项为叶子 (按 '/' 分组的收进组节点, 组节点同样只折叠不可选)
      char header_label[256];
      snprintf(header_label, sizeof(header_label), "%s###TaskHeader_%d", t.name.c_str(), i);
      // 父节点选中态: 任一子项被选中时名字提亮 (不铺底, 底只给选中的叶子)
      ImGui::PushStyleColor(ImGuiCol_Text, tree.selected == i ? kit::theme::kHi : kit::theme::kText);
      const bool opened = ImGui::TreeNodeEx(header_label, ImGuiTreeNodeFlags_DefaultOpen | ImGuiTreeNodeFlags_FramePadding | ImGuiTreeNodeFlags_SpanAvailWidth);
      ImGui::PopStyleColor();
      draw_row_status(data, t, -1);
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
            ImGui::PushStyleColor(ImGuiCol_Text, tree.selected == i && t.selected_tab >= j && t.selected_tab < hi ? kit::theme::kHi : kit::theme::kText);
            if (ImGui::Selectable(group_label, false))
              st->SetBool(key, !open);
            ImGui::PopStyleColor();
            any = true;
            draw_status(span_status(data, t, j, hi));
            if (open)
              ImGui::Indent(), ++shown;
          }
          if (shown != path.size())
            continue;
          const std::string_view leaf = name.substr(groups.empty() ? 0 : groups.back().size());
          bool enabled = t.enabled ? t.enabled(data, j) : true;
          bool is_selected = (tree.selected == i && t.selected_tab == j);
          char child_label[256];
          snprintf(child_label, sizeof(child_label), "  %.*s###%d_%d", (int)leaf.size(), leaf.data(), i, j);
          if (!enabled)
            ImGui::BeginDisabled();
          if (ImGui::Selectable(child_label, is_selected)) {
            tree.select(i, j);
          }
          if (is_selected)
            kit::accent();
          any = true;
          if (!enabled) {
            if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
              kit::tip("未就绪");
            ImGui::EndDisabled();
          }
          draw_row_status(data, t, j);
        }
        for (; shown > 0; --shown)
          ImGui::Unindent();
        if (any)
          ImGui::GetWindowDrawList()->AddLine(ImVec2(gx, g0.y), ImVec2(gx, ImGui::GetItemRectMax().y), ImGui::GetColorU32(kit::theme::kLine));
        ImGui::TreePop();
      }
    }
  }
  if (data.reinit.on_leave && (tree.selected != task0 || tree.tasks[tree.selected].selected_tab != tab0))
    data.reinit.requested = true; // 下一帧首重启, 留在新选中的页

  ImGui::EndChild();

  // 底部图标栏
  ImGui::Separator();
  iconbar::draw();

  ImGui::End();

  // Right panel: Selected leaf content (full height)
  ImGui::SetNextWindowPos(ImVec2(side_w, 0));
  ImGui::SetNextWindowSize(ImVec2(display_w - side_w, display_h));
  ImGui::PushStyleVar(ImGuiStyleVar_WindowBorderSize, 0.0f);
  ImGui::Begin("Panel", nullptr, kMainFlags);
  ImGui::PopStyleVar();

  if (tree.selected >= 0 && tree.selected < (int)tree.tasks.size()) {
    kit::TaskHandle &t = tree.tasks[tree.selected];
    int idx = t.selected_tab;
    if (!t.tabs.empty() && (idx < 0 || idx >= (int)t.tabs.size()))
      idx = 0;
    assert(t.draw && "task must provide draw");
    if (t.enabled && !t.enabled(data, idx)) // 选中后才变不可用 (进程内重启回到原页, 输入 / 流程还没就绪)
      ImGui::TextDisabled("未就绪");
    else
      t.draw(data, idx);
  }

  ImGui::End();
  draw_toasts(tree);
}

} // namespace shell::gui
