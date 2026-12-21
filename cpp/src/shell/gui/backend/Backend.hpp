#pragma once

// 渲染后端 (GUI_BACKEND 选一份入链: OpenGL / Vulkan): 窗口 / ImGui 上下文 / 主循环 (含最小化不画) 在 Run.cpp, 后端只写渲染的五件
//   hint     建窗前的 GLFW 提示
//   init     建渲染上下文 (垂直同步 vsync 由外壳的帧配置给) + 装 ImGui 的平台 / 渲染后端 (ImGui 上下文已建)
//   begin    开帧: 帧缓冲随窗口 + 渲染 / 平台后端 NewFrame
//   present  交一帧 (ImGui::Render 之后): 清屏 + 画 ImGui 图元 + 交换
//   shutdown 拆 (init 的逆序)
// 两份实现同一形: 上下文 Ctx g + 六件 open (建, 收 vsync) ⇄ close (拆) / idle (等在途的帧做完) / fit (帧缓冲随窗口) / draw (清屏 + ImGui 图元) ⇄ swap (交换);
//   五件只经它们与 ImGui 后端碰图形 API, 两份的五件逐行同形 (只差 API 名)

struct GLFWwindow;
struct ImDrawData;

namespace shell::gui::backend {

extern const char *const kName; // 图标栏显示的后端名

inline constexpr float kClear[4] = {0.1f, 0.1f, 0.1f, 1.0f}; // 底色

void hint();
void init(GLFWwindow *window, bool vsync);
void begin(GLFWwindow *window);
void present(GLFWwindow *window, ImDrawData *draw);
void shutdown(GLFWwindow *window);

} // namespace shell::gui::backend
