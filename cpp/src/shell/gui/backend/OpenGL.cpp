// OpenGL 渲染后端 (shell/gui/backend/Backend.hpp 的五件): 上下文 = 窗口自带的 GL 3.0 上下文; 一帧 = 视口随帧缓冲 → 清屏 → 画 ImGui 图元 → 交换缓冲

#include "imgui.h"
#include "imgui_impl_glfw.h"
#include "imgui_impl_opengl3.h"
#include "shell/gui/Frame.hpp"
#include "shell/gui/backend/Backend.hpp"

#include <GLFW/glfw3.h>

namespace shell::gui::backend {

const char *const kName = "OpenGL";

namespace {

// 上下文 (open 建 ⇄ close 拆)
struct Ctx {
  const char *glsl = "#version 130"; // ImGui 渲染后端的着色器版本 (GL 3.0)
} g;

// 建: 窗口的上下文设为当前 + 垂直同步 + 底色
void open(GLFWwindow *window) {
  glfwMakeContextCurrent(window);
  glfwSwapInterval(kVsyncEnable ? 1 : 0);
  glClearColor(kClear[0], kClear[1], kClear[2], kClear[3]);
}
// 拆: 放下当前上下文 (上下文本身随窗口拆)
void close() { glfwMakeContextCurrent(nullptr); }
// 等在途的帧做完
void idle() { glFinish(); }
// 帧缓冲随窗口: 视口 = 帧缓冲
void fit(GLFWwindow *window) {
  int w, h;
  glfwGetFramebufferSize(window, &w, &h);
  glViewport(0, 0, w, h);
}
// 画: 清屏 + ImGui 图元
void draw(ImDrawData *data) {
  glClear(GL_COLOR_BUFFER_BIT);
  ImGui_ImplOpenGL3_RenderDrawData(data);
}
// 交换: 前后缓冲对调
void swap(GLFWwindow *window) { glfwSwapBuffers(window); }

} // namespace

void hint() {
  glfwWindowHint(GLFW_CONTEXT_VERSION_MAJOR, 3);
  glfwWindowHint(GLFW_CONTEXT_VERSION_MINOR, 0);
}

void init(GLFWwindow *window) {
  open(window);
  ImGui_ImplGlfw_InitForOpenGL(window, true);
  ImGui_ImplOpenGL3_Init(g.glsl);
}

void begin(GLFWwindow *window) {
  fit(window);
  ImGui_ImplOpenGL3_NewFrame();
  ImGui_ImplGlfw_NewFrame();
}

void present(GLFWwindow *window, ImDrawData *data) {
  draw(data);
  swap(window);
}

void shutdown(GLFWwindow *) {
  idle();
  ImGui_ImplOpenGL3_Shutdown();
  ImGui_ImplGlfw_Shutdown();
  close();
}

} // namespace shell::gui::backend
