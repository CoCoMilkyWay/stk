#pragma once

#include <string>
#include <string_view>

namespace alpha::gui {

// ============================================================================
// 表达式显示 (s = 解析通过的规范串; 按语法着色, 写法见 ExprCard.cpp)
// ============================================================================
// 一行 (根式, 复用的子式写名): 接在当前行后占满剩余宽, 过宽截断补 …; 悬停 = 卡片, 点击 = 卡片常驻 (点外面关)
void expr_line(std::string_view s);
// 卡片 (缩进树 + 复用子式的定义「其中」), 画在当前窗口 (调用方开 tooltip / popup); tips = 词上悬停给说明 (常驻卡片才开)
void expr_card(std::string_view s, bool tips);
// 多行缩进的源串 (编辑器载入 / 整理): 绑定一条一行起 ("$k = …;"), 末为根式; 放得下一行 (含缩进 72 字符) 的子式就地一行,
// 否则 "名(" 换行, 各项多缩进两格一行一项, ")" 独占一行. 解析同规范串
std::string expr_pretty(std::string_view s);

} // namespace alpha::gui
