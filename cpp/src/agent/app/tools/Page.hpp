#pragma once

// =============================================================================
// Page — 工具结果的版式 (原文 ⇄ 展示同一份): 各工具只往 Page 里填, 原文 text() 与界面 draw() 都照它逐块出
// =============================================================================
//   结构: 节点 Node (级 0 = 标题之前的头 / 3 = ### 部分 / 4 = #### 节) × 块 Block (要点树 / 表 / 原样行 / 图)
//   原文规则: 标题前空一行, 标题后紧接首块; 块间空一行 (相邻要点块并成一块); 交给 agent 的原文表不补位 (text(false); 按显示宽对齐的只给人读的 README); 图块只在界面上画
//   展示: 部分 / 节标题 → 要点树 → 表 (数格按 tint 的号着色) → 原样行 → 图 (Res::plot 按编号画)
//   张量头 tensor (结果的首块, 观察 / 调参 / 盘口同一写法): "<名>: 维 数 × 维 数 … = N 格" + 每维一行 "- 维 数: 说明"
//   读数规则 (全部工具同一写法): 节首先 how_of (口径: 怎么算的, 列 / 术语的定义可嵌套) 再 read_of (读法: 数怎么读), 只写规则 ——
//     同一工具 / 模式 / 作用域下逐字不变 (不写本次调用算出的数); 本次的数一律写在规则之后的要点、表或原样行里;
//     对话里同一规则块逐字重复时, 后来的只写 "口径: 同 [#N]" (turns_of 去重, Prompt.hpp), 规则里混进本次的数会让它去不了重
// =============================================================================

#include <cmath>
#include <cstdint>
#include <functional>
#include <string>
#include <utility>
#include <vector>

namespace agent::app {

struct Cell { // 表的一格: 原文 = s; 展示 = s, tint 有限时按它的号着色 (正红负绿)
  std::string s;
  double tint = NAN;
  Cell(std::string x, double t = NAN) : s(std::move(x)), tint(t) {}
  Cell(const char *x) : s(x) {}
};
struct Tab {
  std::vector<std::string> head; // 空 = 没有表
  std::vector<std::vector<Cell>> rows;
  int mark = -1; // 展示: 底色标出的一行 (-1 = 无)
};
struct Item { // 要点: 一行 + 子要点
  std::string s;
  std::vector<Item> kids;
  Item(std::string x, std::vector<Item> k = {}) : s(std::move(x)), kids(std::move(k)) {}
  Item(const char *x) : s(x) {}
};
struct Dim { // 张量的一维: 名 · 长 · 说明
  std::string name;
  double n = 0;
  std::string note;
};

enum class BlockKind : uint8_t { Bullets,
                                 Table,
                                 Lines,
                                 Plot };
struct Block {
  BlockKind kind = BlockKind::Lines;
  std::vector<Item> items;
  Tab tab;
  std::vector<std::string> lines;
  int plot = -1;
};
struct Node {
  int level = 0;
  std::string title;
  std::vector<Block> blocks;
};

struct Page {
  std::vector<Node> nodes{Node{}};
  Page &h3(std::string t);
  Page &h4(std::string t);
  Page &bullets(std::vector<Item> v); // 接在上一块要点后 (相邻并成一块)
  Page &table(Tab t);
  Page &lines(std::vector<std::string> v);
  Page &line(std::string s) { return lines({std::move(s)}); }
  Page &tensor(const std::string &name, const std::vector<Dim> &dims);
  Page &plot(int i);
  std::string text(bool aligned = true) const;           // aligned 假 = 表不按显示宽补空格 (超长时省字)
  void draw(const std::function<void(int)> &plot) const; // agent/gui/tools/Page.cpp
};

// 带子要点的一项 (要点 / 规则里的定义)
inline Item nest(std::string label, std::vector<Item> kids) { return {std::move(label), std::move(kids)}; }
// 读数规则的两块 (节首, 先口径后读法; 只写规则, 见文件头)
inline constexpr const char *kHow = "口径", *kRead = "读法";
inline Item how_of(std::vector<Item> kids) { return nest(kHow, std::move(kids)); }
inline Item read_of(std::vector<Item> kids) { return nest(kRead, std::move(kids)); }
// 火花线表的一行: 线 | 字符线 | [f(最低), f(最高)] (没有有限值: "— (无值)")
std::vector<Cell> spark_row(const std::string &name, const std::vector<double> &v, std::string (*f)(double));

} // namespace agent::app
