#pragma once

// =============================================================================
// 研报 (doc.*) 的结果: 每个子工具一个 Res; 计算与原文在 tools/doc/<工具>.cpp, 展示在 ui/doc/<工具>.cpp (doc.help 的结果见 tools/Misc.hpp)
// =============================================================================
//   全部纯后台 (Pure 形): 只看台面 Bay 的取消旗, 不看作用域; 研报库见 Docs.hpp
//   查的两个 (reports / factors) 同一形: 条件 → 分面 → 跳过 skip 个列 n 个; 读一篇 (read) 的 skip = 跳过已读的 (card 按因子, text 按字)
// =============================================================================

#include "gui/task_agent/tools/Kit.hpp"

#include <string>
#include <utility>
#include <vector>

namespace GUI::Agent {

using Ranks = std::vector<std::pair<std::string, int>>; // 计数降序

struct ReportsRes : Res {
  std::string cond, alone;
  bool full = false, loose = false;
  int hit = 0, skip = 0;
  struct Stage {
    std::string name;
    int n = 0;
    Ranks sub; // 流派
  };
  std::vector<Stage> tree;
  Ranks brokers, years, values;
  struct Doc {
    std::string id, value, primary, approaches, finding;
    size_t factors = 0;
    int hits = 0;
    std::vector<std::string> snippets;
  };
  std::vector<Doc> docs;
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

struct FactorsRes : Res {
  std::string cond, alone;
  bool loose = false;
  int hit = 0, skip = 0;
  size_t docs = 0;
  Ranks families, approaches;
  std::vector<std::string> rows, cols; // 数据周期 × 预测期
  std::vector<int> cells;              // [rows × cols]
  struct Row {
    std::string name, family, direction, period, horizon, stats, doc, formula;
  };
  std::vector<Row> list;
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

struct ReadRes : Res {
  std::string id, part;
  size_t skip = 0; // 跳过的: card = 前几个因子 (0 = 整卡), text = 该节开头的字数
  // part = card
  size_t total = 0; // 因子总数 (outline: 节数)
  std::string meta; // 体裁 · 资产 · 主阶段 · 价值 · 所在
  std::vector<std::string> stages, findings, pre_in, pre_out, cited;
  struct Factor {
    size_t no = 0;
    std::string head, formula, evidence;
  };
  std::vector<Factor> factors; // 跳过 skip 个之后的全部 (原文按字数上限列到哪算哪)
  // part = outline
  size_t chars = 0;
  struct Sec {
    size_t k = 0, chars = 0;
    std::string title;
  };
  std::vector<Sec> secs;
  // part = text
  size_t sec = 0, next_sec = 0, next_skip = 0;
  std::string body;
  bool end = false;
  std::string text() const override;
  std::string title() const override;
  void draw() const override;
};

} // namespace GUI::Agent
