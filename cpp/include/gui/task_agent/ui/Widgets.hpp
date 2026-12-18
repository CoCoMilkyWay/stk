#pragma once

// =============================================================================
// Widgets — Agent 各页的界面公共件: Mine / Tools / Config 页与各工具的展示 (ui/<类>/<工具>.cpp) 共用
// =============================================================================
//   版式: 尺寸一律按字宽 (em); 表单 = 左列项名 + 右列控件 (三页同一列宽), 节标题 = 名 · 说明 (分隔线标题);
//     按钮: 一行控件里的用 Button (定宽 btn), 嵌在文字行 / 表格行里的用 SmallButton
//   文本: 输入框 / 悬浮提示 / 换行文本 / 可折叠的长文框 (按段排版缓存, 每帧只画看得见的段)
//   看不见不算 (逐帧现算看不见的东西是帧时间杀手, 各页同一套): 悬浮的全文悬停时才成文 / 过滤的检索面有过滤词才成串 /
//     列表一律等高行 (长文只画首行, 悬浮看全), 只填视野内的行 / 变高的块 (过程页一步一块) 记上帧的高, 视野外只占位
//   量: 用时 / 千位 / 字数 / 状态色
//   作用域行: 池 · 层 · 持有期 · lob · 评估年数 (只在 Mine 页; Tools 页随它)
//   展示: 节标题 / 数格 (涨红跌绿) / 表 / 20 组柱 / 折线 / 分箱柱
// =============================================================================

#include "gui/Tasks.hpp"
#include "gui/task_agent/Desk.hpp"

#include "imgui.h"

#include <concepts>
#include <cstddef>
#include <functional>
#include <initializer_list>
#include <string>
#include <vector>

struct SharedData;

namespace GUI::Agent {
struct Asked;
}

namespace GUI::Agent::ui {

inline constexpr ImVec4 kColHead(0.4f, 0.8f, 1.0f, 1.0f);
inline constexpr ImVec4 kColExpr(0.9f, 0.8f, 0.55f, 1.0f);
inline constexpr float kThinkLines = 12.0f, kBoxLines = 20.0f; // 思考 / 在收正文框 · 其余文本框的最大行高

// ---- 版式 (字宽) ----
inline constexpr float kLabelW = 5.0f;   // 表单左列
inline constexpr float kBtnW = 5.0f;     // 定宽按钮 (容四字)
inline constexpr float kNumW = 7.0f;     // 数框
inline constexpr float kBarW = 7.0f;     // 进度条
inline constexpr float kFilterW = 14.0f; // 过滤框
inline constexpr float kGap = 1.5f;      // 同行两组之间
inline float em(float n) { return ImGui::GetFontSize() * n; }
inline ImVec2 btn() { return ImVec2(em(kBtnW), 0.0f); }
void gap();                                               // 同行下一组 (隔 kGap)
void section(const char *title, const char *when);        // 节标题: 名 · 说明 (同 GUI::section 的分隔线标题)
void label(const char *name, const char *hint = nullptr); // 表单行首项名 (悬浮看 hint, 字对齐控件框); 光标移到右列
void cont(bool frame = false);                            // 表单续行: 光标移到右列; frame = 该行有控件
void filter_bar(ImGuiTextFilter &f, const char *id);      // 表上的过滤框

// ---- 文本 ----
bool input_text(const char *id, std::string &s, const char *hint = nullptr);
bool input_multiline(const char *id, std::string &s, ImVec2 size);
void tip(const char *s);
void tip_long(const std::string &s);
template <std::invocable F>
void tip_long(F &&text) { // 全文悬停时才成文
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip_long(std::invoke(text));
}
void wrapped(const std::string &s);
void wrapped(const ImVec4 &c, const std::string &s);
void wrapped_dim(const std::string &s);
void copy_button(const char *id, const std::string &s);
void box(const std::string &body, bool dim, float lines, bool tail);
bool fold(const char *id, ImGuiTreeNodeFlags flags, const std::string &label, const std::string &body, bool dim, float lines, bool tail);

// ---- 量 ----
std::string dur(double sec);
std::string kilo(double n);
std::string chars(const std::string &s);
ImVec4 color(TaskStatus::Kind k);
std::string stamp_text(const std::string &st);

// ---- 表 (随页宽: 前列 FixedFit, 末列吃剩下的宽; 可滚) ----
inline constexpr ImGuiTableFlags kTableFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY;
bool begin_table(const char *id, std::initializer_list<const char *> heads, float h = -1.0f);

// ---- 看不见不算 ----
// 过滤: 检索面 hay() 只在过滤框有字时成串
template <std::invocable F>
bool passes(const ImGuiTextFilter &f, F &&hay) {
  return !f.IsActive() || f.PassFilter(std::invoke(hay).c_str());
}
// 等高行的表体: 只填视野内的行, row(i) 填第 i 行 (TableNextRow 已调); 行内只许单行内容
template <class F>
void rows(size_t n, F &&row) {
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(n));
  while (clip.Step())
    for (int i = clip.DisplayStart; i < clip.DisplayEnd; ++i) {
      ImGui::TableNextRow();
      row(static_cast<size_t>(i));
    }
}
// 等高行里的长文: 只画首行 (列宽外裁掉), 悬浮看全文
void one_line(const ImVec4 &c, const std::string &s);
void one_line(const std::string &s);
// 变高的块: h = 它上帧的高 (0 = 没量过); 整块在视野外且不必画 (keep = false) → 只占位, 否则画 draw() 并重量
template <class F>
void culled(float &h, bool keep, F &&draw) {
  const float sp = ImGui::GetStyle().ItemSpacing.y;
  if (h > sp && !keep && !ImGui::IsRectVisible(ImVec2(ImGui::GetContentRegionAvail().x, h))) {
    ImGui::Dummy(ImVec2(0.0f, h - sp));
    return;
  }
  const float y0 = ImGui::GetCursorPosY();
  draw();
  h = ImGui::GetCursorPosY() - y0;
}

// ---- 作用域行 ----
void scope_row(SharedData &data, Scope &o, std::vector<catalog::PoolRow> &rows, const Desk &desk, bool locked); // 表单三行: 池 · 层 · 持有期 / 持有期说明 / 来源 · 评估期

// ---- ask_human 的逐题点选 (在问它时; 返回按了交答案; 答完的展示 = 结果的版式) ----
bool edit_asked(Asked &a);

// ---- 工具展示 ----
void heading(const std::string &s);                               // 节标题
bool grid(const char *id, const std::vector<std::string> &heads); // 自适应高的表 (不滚; 末列不伸)
void cell(const std::string &s);
void cell_num(double v, const char *fmt, bool tint = false);                                        // tint: 正红负绿
void cell_tint(const std::string &s, double tint);                                                  // 成文的格: tint 有限 = 按它的号着色 (正红负绿); "—" 暗显
void groups_plot(const char *id, const std::vector<double> &grp, float h, const char *unit = "bp"); // 20 组柱 G1 → G20 (收益按 bp 画)
void line_plot(const char *id, const std::vector<double> &ys, float h, const char *label, const std::vector<std::string> *ticks = nullptr);
void hist_plot(const char *id, const std::vector<double> &hist, double lo, double hi, float h);
void bars_plot(const char *id, const std::vector<std::string> &names, const std::vector<double> &vals, float h); // 横条 (名 → 值)

} // namespace GUI::Agent::ui
