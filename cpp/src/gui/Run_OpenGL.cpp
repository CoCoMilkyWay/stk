// GUI 的 OpenGL 后端入口: 只有 OpenGL 专属的渲染; 界面逻辑在 Gui.cpp (与 Vulkan 后端同一份)

#include "gui/Config.hpp"
#include "gui/Gui.hpp"
#include "gui/Tasks.hpp"
#include "gui/icon_bar/IconBar.hpp"
#include "imgui.h"
#include "imgui_impl_glfw.h"
#include "imgui_impl_opengl3.h"
#include "implot.h"
#include "shared/SharedData.hpp"
#include <GLFW/glfw3.h>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <thread>
#include <utility>

namespace GUI {

// GLFW 错误回调
void glfw_error_callback(int error, const char *description) {
  std::fprintf(stderr, "GLFW Error %d: %s\n", error, description);
}

int RunGUI() {
  // 建共享数据 (全部状态)
  SharedData data;

  // Create GUI tasks (Init 在其中按顺序立即触发, 后台检查无需等待手动打开页面;
  // 选中态在 TaskTree 内, 默认选中并展开首个任务)
  auto tree = GUI::CreateAllTasks(data);

  // 建图标栏 (含网络探测)
  IconBar::Init("OpenGL");

  // 装错误回调
  glfwSetErrorCallback(glfw_error_callback);

  // 起 GLFW
  if (!glfwInit()) {
    const char *err_desc = nullptr;
    int err_code = glfwGetError(&err_desc);
    if (err_desc) {
      fprintf(stderr, "ERROR: Failed to initialize GLFW (code %d): %s\n", err_code, err_desc);
    } else {
      fprintf(stderr, "ERROR: Failed to initialize GLFW (code %d)\n", err_code);
    }
    fprintf(stderr, "Hint: Check DISPLAY environment variable and X Server status\n");
    return 1;
  }

  // 定 OpenGL 版本
  // GL 3.0 + GLSL 130
  const char *glsl_version = "#version 130";
  glfwWindowHint(GLFW_CONTEXT_VERSION_MAJOR, 3);
  glfwWindowHint(GLFW_CONTEXT_VERSION_MINOR, 0);

  // 建窗口
  GLFWwindow *window = glfwCreateWindow(WINDOW_WIDTH, WINDOW_HEIGHT, kAppName, nullptr, nullptr);
  if (!window) {
    const char *err_desc = nullptr;
    int err_code = glfwGetError(&err_desc);
    if (err_desc) {
      fprintf(stderr, "ERROR: Failed to create GLFW window (code %d): %s\n", err_code, err_desc);
    } else {
      fprintf(stderr, "ERROR: Failed to create GLFW window (code %d)\n", err_code);
    }
    fprintf(stderr, "Hint: Check OpenGL drivers and X Server compatibility\n");
    glfwTerminate();
    return 1;
  }
  glfwMakeContextCurrent(window);
  glfwSwapInterval(VSYNC_ENABLE ? 1 : 0);

  // 建 ImGui 上下文
  IMGUI_CHECKVERSION();
  ImGui::CreateContext();
  ImPlot::CreateContext();

  // 取实际帧缓冲尺寸与窗口尺寸
  int fb_width, fb_height;
  int win_width, win_height;
  glfwGetFramebufferSize(window, &fb_width, &fb_height);
  glfwGetWindowSize(window, &win_width, &win_height);

  // 由帧缓冲 / 窗口尺寸比算实际 DPI 缩放
  float dpi_scale = (float)fb_width / (float)win_width;

  // 按物理像素: DisplaySize = 帧缓冲, FramebufferScale = 1.0
  ImGuiIO &io = ImGui::GetIO();
  io.DisplaySize = ImVec2((float)fb_width, (float)fb_height);
  io.DisplayFramebufferScale = ImVec2(1.0f, 1.0f);
  LoadFonts(dpi_scale);
  ApplyTheme(dpi_scale);

  // 装后端
  ImGui_ImplGlfw_InitForOpenGL(window, true);
  ImGui_ImplOpenGL3_Init(glsl_version);

  // 主循环
  std::string title; // 上次设的窗口标题
  while (!glfwWindowShouldClose(window)) {
    double frame_start = 0.0;
    const double frame_time = data.high_performance_mode ? COMPUTE_FRAME_TIME : FRAME_TIME;

    // 进程内重启 (配置 / 池表变了 / 就绪后写库)
    if (data.reinit.requested) {
      std::cout << "=== Reinitializing GUI ===" << std::endl;

      // 拆了重建全部任务与状态
      GUI::ReinitAllTasks(tree, data);

      std::cout << "GUI reinitialized successfully" << std::endl;
    }

    if constexpr (HIGH_FPS_ON_EVENTS) {
      glfwWaitEventsTimeout(frame_time);
    } else {
      frame_start = glfwGetTime();
      glfwPollEvents();
    }

    // 开帧
    ImGui_ImplOpenGL3_NewFrame();
    ImGui_ImplGlfw_NewFrame();
    // 后端在有焦点时即使光标不在客户区 (拖标题栏) 也轮询 glfwGetCursorPos 喂给 ImGui,
    // 快速拖窗时窗口位置滞后 → 坐标瞬间落进客户区误触 hover. 未按键时出客户区即视为鼠标离开
    // (按着键放行: 窗内起手的拖拽拖出窗外仍要跟手)
    if (!glfwGetWindowAttrib(window, GLFW_HOVERED) && !ImGui::IsAnyMouseDown())
      ImGui::GetIO().AddMousePosEvent(-FLT_MAX, -FLT_MAX);
    ImGui::NewFrame();

    // 画界面 (共享的界面逻辑)
    GUI::DrawGUILayout(data, tree);
    if (std::string t = GUI::WindowTitle(tree); t != title) {
      title = std::move(t);
      glfwSetWindowTitle(window, title.c_str());
    }

    // 渲染
    ImGui::Render();
    int display_w, display_h;
    glfwGetFramebufferSize(window, &display_w, &display_h);
    glViewport(0, 0, display_w, display_h);
    glClearColor(0.1f, 0.1f, 0.1f, 1.0f);
    glClear(GL_COLOR_BUFFER_BIT);
    ImGui_ImplOpenGL3_RenderDrawData(ImGui::GetDrawData());

    // 换缓冲
    glfwSwapBuffers(window);

    // 定帧率 (只在 HIGH_FPS_ON_EVENTS 关时)
    if constexpr (!HIGH_FPS_ON_EVENTS) {
      double frame_end = glfwGetTime();
      double elapsed = frame_end - frame_start;
      if (elapsed < frame_time) {
        auto sleep_duration = std::chrono::duration<double>(frame_time - elapsed);
        std::this_thread::sleep_for(sleep_duration);
      }
    }
  }

  // 收尾
  IconBar::Cleanup();
  ImGui_ImplOpenGL3_Shutdown();
  ImGui_ImplGlfw_Shutdown();
  ImPlot::DestroyContext();
  ImGui::DestroyContext();
  glfwDestroyWindow(window);
  glfwTerminate();

  return 0;
}

} // namespace GUI
