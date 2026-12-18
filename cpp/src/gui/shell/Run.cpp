// GUI 主循环 (两后端同一份): GLFW 窗口 + ImGui 上下文 + 帧节拍; 渲染只经 gui/shell/Backend.hpp 的五件

#include "gui/shell/Backend.hpp"
#include "gui/shell/Config.hpp"
#include "gui/shell/Gui.hpp"
#include "gui/shell/Tasks.hpp"
#include "gui/shell/IconBar.hpp"
#include "imgui.h"
#include "implot.h"
#include "app/state/SharedData.hpp"

#define GLFW_INCLUDE_NONE
#include <GLFW/glfw3.h>
#include <cassert>
#include <cfloat>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <string>
#include <thread>
#include <utility>

namespace shell::gui {

int RunGUI() {
  // 建共享数据 (全部状态)
  state::SharedData data;

  // 建任务 (Init 在其中按顺序立即触发, 后台检查无需等待手动打开页面; 选中态在 TaskTree 内, 默认选中并展开首个任务)
  auto tree = shell::CreateAllTasks(data);

  // 建图标栏 (含网络探测)
  shell::iconbar::Init(backend::kName);

  // 起 GLFW + 建窗口 (失败的原因由错误回调打出)
  glfwSetErrorCallback([](int error, const char *description) { std::fprintf(stderr, "GLFW Error %d: %s\n", error, description); });
  [[maybe_unused]] const int up = glfwInit();
  assert(up && "GLFW 起不来: 查 DISPLAY 与 X Server");
  backend::hint();
  GLFWwindow *window = glfwCreateWindow(WINDOW_WIDTH, WINDOW_HEIGHT, kAppName, nullptr, nullptr);
  assert(window && "建不了窗口: 查显卡驱动与 X Server");

  // 建 ImGui 上下文: 按物理像素 (DisplaySize = 帧缓冲, FramebufferScale = 1), DPI 缩放 = 帧缓冲 / 窗口
  IMGUI_CHECKVERSION();
  ImGui::CreateContext();
  ImPlot::CreateContext();
  int fb_w, fb_h, win_w, win_h;
  glfwGetFramebufferSize(window, &fb_w, &fb_h);
  glfwGetWindowSize(window, &win_w, &win_h);
  const float dpi_scale = static_cast<float>(fb_w) / static_cast<float>(win_w);
  ImGuiIO &io = ImGui::GetIO();
  io.DisplaySize = ImVec2(static_cast<float>(fb_w), static_cast<float>(fb_h));
  io.DisplayFramebufferScale = ImVec2(1.0f, 1.0f);
  LoadFonts(dpi_scale);
  ApplyTheme(dpi_scale);
  backend::init(window);

  // 主循环
  std::string title; // 上次设的窗口标题
  while (!glfwWindowShouldClose(window)) {
    double frame_start = 0.0;
    const double frame_time = data.high_performance_mode ? COMPUTE_FRAME_TIME : FRAME_TIME;

    // 进程内重启 (配置 / 池表变了 / 就绪后写库): 拆了重建全部任务与状态
    if (data.reinit.requested) {
      std::cout << "=== Reinitializing GUI ===" << std::endl;
      shell::ReinitAllTasks(tree, data);
      std::cout << "GUI reinitialized successfully" << std::endl;
    }

    if constexpr (HIGH_FPS_ON_EVENTS) {
      glfwWaitEventsTimeout(frame_time);
    } else {
      frame_start = glfwGetTime();
      glfwPollEvents();
    }

    // 最小化 (帧缓冲为空): 不画, 歇一拍
    glfwGetFramebufferSize(window, &fb_w, &fb_h);
    if (glfwGetWindowAttrib(window, GLFW_ICONIFIED) || fb_w <= 0 || fb_h <= 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      continue;
    }

    // 开帧
    backend::begin(window);
    // 后端在有焦点时即使光标不在客户区 (拖标题栏) 也轮询 glfwGetCursorPos 喂给 ImGui,
    // 快速拖窗时窗口位置滞后 → 坐标瞬间落进客户区误触 hover. 未按键时出客户区即视为鼠标离开
    // (按着键放行: 窗内起手的拖拽拖出窗外仍要跟手)
    if (!glfwGetWindowAttrib(window, GLFW_HOVERED) && !ImGui::IsAnyMouseDown())
      ImGui::GetIO().AddMousePosEvent(-FLT_MAX, -FLT_MAX);
    ImGui::NewFrame();

    // 画界面
    shell::DrawGUILayout(data, tree);
    if (std::string t = shell::WindowTitle(tree); t != title) {
      title = std::move(t);
      glfwSetWindowTitle(window, title.c_str());
    }

    // 交帧
    ImGui::Render();
    backend::present(window, ImGui::GetDrawData());

    // 定帧率 (只在 HIGH_FPS_ON_EVENTS 关时)
    if constexpr (!HIGH_FPS_ON_EVENTS) {
      const double elapsed = glfwGetTime() - frame_start;
      if (elapsed < frame_time)
        std::this_thread::sleep_for(std::chrono::duration<double>(frame_time - elapsed));
    }
  }

  // 收尾
  shell::iconbar::Cleanup();
  backend::shutdown(window);
  ImPlot::DestroyContext();
  ImGui::DestroyContext();
  glfwDestroyWindow(window);
  glfwTerminate();
  return 0;
}

} // namespace shell::gui
