#pragma once

#include <string>

namespace state {
struct SharedData;
}

namespace shell::gui {

struct TaskTree;

// 程序名 (窗口标题的头); 窗口标题 = 程序名 — 当前页 (任务 › 页, 分组的 '/' 同写 ›), 主循环每帧取, 变了才设
inline constexpr const char *kAppName = "STK";
std::string window_title(const TaskTree &tree);

// 主入口 (Run.cpp: 窗口 + 主循环, 渲染经 shell/gui/backend/Backend.hpp); 0 = 正常退出
int run_gui();

// 画整页
void draw_gui_layout(state::SharedData &data, TaskTree &tree);

// 界面字体: 主字体 MapleMono 缺的字形逐字落到合并的后备字体 DroidSansFallback
// (CJK 全集 / 全角字母 / 各类符号), 任何来源的文本都不出豆腐块; dpi_scale = framebuffer / window
void load_fonts(float dpi_scale);
// 主题 (字体之后设, ImPlot 上下文之后): 色板见 shared/gui/theme/Theme.hpp; ImPlot 随之 (图底淡衬 / 网格淡 / 图例同悬停卡 / 缺省色表 = 行色环 kit::ring); 尺寸 (边距 / 间距 / 圆角) 整体按 dpi_scale 缩放
void apply_theme(float dpi_scale);

} // namespace shell::gui
