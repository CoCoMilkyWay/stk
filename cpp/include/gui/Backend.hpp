#pragma once

// 渲染后端 (GUI_BACKEND 选一份入链: OpenGL / Vulkan): 窗口 / ImGui 上下文 / 主循环在 Run.cpp, 后端只写渲染的五件
//   hint     建窗前的 GLFW 提示
//   init     建渲染上下文 + 装 ImGui 的平台 / 渲染后端 (ImGui 上下文已建)
//   begin    开帧 (渲染 / 平台后端 NewFrame); false = 本帧不画 (最小化)
//   present  交一帧 (ImGui::Render 之后)
//   shutdown 拆 (init 的逆序)

struct GLFWwindow;
struct ImDrawData;

namespace GUI::backend {

extern const char *const kName; // 图标栏显示的后端名

inline constexpr float kClear[4] = {0.1f, 0.1f, 0.1f, 1.0f}; // 底色

void hint();
void init(GLFWwindow *window);
bool begin(GLFWwindow *window);
void present(GLFWwindow *window, ImDrawData *draw);
void shutdown(GLFWwindow *window);

} // namespace GUI::backend
