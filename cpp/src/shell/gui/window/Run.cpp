// GUI 主循环 (两后端同一份): GLFW 窗口 + ImGui 上下文 + 帧节拍; 渲染只经 shell/gui/backend/Backend.hpp 的五件

#include "imgui.h"
#include "implot.h"
#include "shared/app/SharedData.hpp"
#include "shell/gui/backend/Backend.hpp"
#include "shell/gui/window/Frame.hpp"
#include "shell/gui/window/Gui.hpp"
#include "shell/gui/window/IconBar.hpp"
#include "shell/gui/window/Tasks.hpp"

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

#ifdef __linux__
#include <fcntl.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace shell::gui {

#ifdef __linux__
static bool open_quietly(ImGuiContext *, const char *path) {
  const auto check = []([[maybe_unused]] int rc) { assert(rc == 0); };
  posix_spawn_file_actions_t actions;
  check(posix_spawn_file_actions_init(&actions));
  check(posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, "/dev/null", O_WRONLY, 0));
  check(posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO));
  char cmd[] = "xdg-open";
  char *args[] = {cmd, const_cast<char *>(path), nullptr};
  pid_t pid;
  const int rc = posix_spawnp(&pid, cmd, &actions, nullptr, args, environ);
  check(posix_spawn_file_actions_destroy(&actions));
  assert(rc == 0);
  int status;
  return rc == 0 && waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}
#endif

int run_gui() {
  // 建共享数据 (全部状态)
  state::SharedData data;

  // 建任务 (init 在其中按顺序立即触发, 后台检查无需等待手动打开页面; 选中态在 TaskTree 内, 默认选中并展开首个任务)
  auto tree = create_all_tasks(data);

  // 建图标栏 (含网络探测)
  iconbar::init(backend::kName);

  // 起 GLFW + 建窗口 (失败的原因由错误回调打出)
  glfwSetErrorCallback([](int err, const char *desc) { std::fprintf(stderr, "GLFW Error %d: %s\n", err, desc); });
  [[maybe_unused]] const int up = glfwInit();
  assert(up && "GLFW 起不来: 查 DISPLAY 与 X Server");
  backend::hint();
  GLFWwindow *window = glfwCreateWindow(kWindowWidth, kWindowHeight, kAppName, nullptr, nullptr);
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
  load_fonts(dpi_scale);
  apply_theme(dpi_scale);
  backend::init(window, kVsyncEnable);
#ifdef __linux__
  ImGui::GetPlatformIO().Platform_OpenInShellFn = open_quietly;
#endif

  // 主循环
  std::string title; // 上次设的窗口标题
  while (!glfwWindowShouldClose(window)) {
    double frame_start = 0.0;
    const double frame_time = data.high_performance_mode ? kComputeFrameTime : kFrameTime;

    // 进程内重启 (配置 / 池表变了 / 就绪后写库): 拆了重建全部任务与状态
    if (data.reinit.requested) {
      std::cout << "=== Reinitializing GUI ===" << std::endl;
      reinit_all_tasks(tree, data);
      std::cout << "GUI reinitialized successfully" << std::endl;
    }

    if constexpr (kHighFpsOnEvents) {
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
    draw_gui_layout(data, tree);
    if (std::string t = window_title(tree); t != title) {
      title = std::move(t);
      glfwSetWindowTitle(window, title.c_str());
    }

    // 交帧
    ImGui::Render();
    backend::present(window, ImGui::GetDrawData());

    // 定帧率 (只在 kHighFpsOnEvents 关时)
    if constexpr (!kHighFpsOnEvents) {
      const double elapsed = glfwGetTime() - frame_start;
      if (elapsed < frame_time)
        std::this_thread::sleep_for(std::chrono::duration<double>(frame_time - elapsed));
    }
  }

  // 收尾
  iconbar::cleanup();
  backend::shutdown(window);
  ImPlot::DestroyContext();
  ImGui::DestroyContext();
  glfwDestroyWindow(window);
  glfwTerminate();
  return 0;
}

} // namespace shell::gui
