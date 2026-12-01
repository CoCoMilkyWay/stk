#pragma once

// =============================================================================
// 检索 (find.*) 的结果: 每个子工具一个 Res; 计算与原文在 tools/find/<工具>.cpp, 展示在 ui/find/<工具>.cpp (find.help 的结果见 tools/Misc.hpp)
// =============================================================================
//   全部当场 (Sync 形): 读候选台 Desk 的上下文与候选 / 全局记录
//   全是列表: query 筛 → 排序 → 跳过 skip 个列 n 个; 首行命中数 ⇄ 末尾分页尾同一写法 (text::page_head / page_tail, Text.hpp)
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <string>
#include <vector>

namespace GUI::Agent {

struct LeavesRes : Res {
  std::string query;
  size_t hit = 0;
  int groups = 0, skip = 0; // groups = 命中的叶合成的组数 (分页按组)
  bool loose = false;       // 没有同时含全部词的, 放宽为含任一词
  std::string alone;        // 各词单独命中数 (放宽 / 零命中时报)
  struct Row {
    std::string leaf, name_cn, formula, desc, value;
  };
  std::vector<Row> rows;
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

struct TriedRes : Res {
  std::string query;
  std::vector<Result> rows;
  int all = 0, skip = 0; // all = 命中 query 的个数
  Gate gate;
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

struct LibraryRes : Res {
  std::string query;
  std::vector<Result> rows;
  int all = 0, skip = 0, none = 0; // all = 命中 query 的个数; none = 其中本持有期无统计 (不列) 的个数
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

struct NotesRes : Res {
  std::string kind;
  bool here = false, query = false;
  int skip = 0;
  struct Item {
    std::string id, time, scope, title, relation;
    std::vector<std::string> body;
  };
  struct Group {
    NoteKind kind = NoteKind::Insight;
    int hit = 0;
    std::vector<Item> items;
  };
  std::vector<Group> groups; // kind 空 = 各类一组; 否则只那一类
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

} // namespace GUI::Agent
