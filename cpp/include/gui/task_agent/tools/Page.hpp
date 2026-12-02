#pragma once

// =============================================================================
// Page — 工具结果的版式 (原文 ⇄ 展示同一份): 各工具只往 Page 里填, 原文 text() 与界面 draw() 都照它逐块出
// =============================================================================
//   结构: 节点 Node (级 0 = 标题之前的头 / 3 = ### 部分 / 4 = #### 节) × 块 Block (要点树 / 表 / 原样行 / 图)
//   原文规则 (与 new 样例逐字对仗): 标题前空一行, 标题后紧接首块; 块间空一行 (相邻要点块并成一块); 表按显示宽对齐; 图块只在界面上画
//   展示: 部分 / 节标题 → 要点树 → 表 (数格按 tint 的号着色) → 原样行 → 图 (Res::plot 按编号画)
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <cmath>
#include <cstdint>
#include <functional>
#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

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
  Page &plot(int i);
  std::string text() const;
  void draw(const std::function<void(int)> &plot) const; // ui/Page.cpp
};

// 版式型结果: 结构化数据算进 Page, 原文 / 展示照它
struct PageRes : Res {
  Page pg;
  std::string text() const override { return pg.text(); }
  void draw() const override {
    pg.draw([this](int i) { plot(i); });
  }
  virtual void plot(int) const {}
};

// 列表型结果 (find / doc / note 各子操作): 折叠后只留调用一行 + 一句关键数 gist; none = 无命中
struct ListRes : PageRes {
  std::string gist;
  bool none = false;
  std::string fold(const Call &c) const override { return c.text() + " — " + gist; }
  std::string verdict() const override { return none ? "无命中" : ""; }
  std::string title() const override { return gist; }
};

// "- 口径" / "- 读法" 等带子要点的一项 (子要点全为一句时写成 "- 名: 句")
inline Item Sub(std::string label, std::vector<Item> kids) { return {std::move(label), std::move(kids)}; }
inline Item Inline(const std::string &label, const std::string &s) { return {label + ": " + s}; }

} // namespace GUI::Agent
