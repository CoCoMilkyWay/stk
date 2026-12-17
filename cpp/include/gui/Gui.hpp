#pragma once

#include <string>

struct SharedData;

namespace GUI {

struct TaskTree;

// 程序名 (窗口标题的头); 窗口标题 = 程序名 — 当前页 (任务 › 页, 分组的 '/' 同写 ›), 两 pipeline 每帧取, 变了才设
inline constexpr const char *kAppName = "STK";
std::string WindowTitle(const TaskTree &tree);

// Main entry point (called by different pipeline implementations)
// Returns 0 on success, non-zero on error
int RunGUI();

// Shared business logic: Draw GUI layout (used by both OpenGL and Vulkan)
void DrawGUILayout(SharedData &data, TaskTree &tree);

// 界面字体 (两 pipeline 共用): 主字体 MapleMono 缺的字形逐字落到合并的后备字体 DroidSansFallback
// (CJK 全集 / 全角字母 / 各类符号), 任何来源的文本都不出豆腐块; dpi_scale = framebuffer / window
void LoadFonts(float dpi_scale);
// 主题 (两 pipeline 共用, 字体之后设): 色板见 gui/util/Theme.hpp, ImPlot 随 ImGui 的色 (图底透明); 圆角按 dpi_scale
void ApplyTheme(float dpi_scale);

} // namespace GUI
