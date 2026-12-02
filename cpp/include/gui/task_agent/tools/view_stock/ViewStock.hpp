#pragma once

// =============================================================================
// view_stock — 看个股: 纯后台 (Pure 形), 读台面 Bay 的观察口径, 一只票在流式观察核上 (tools/Stream.hpp) 取它的列
// =============================================================================
//   两种模式 (给不给 date): 一天 = 当日 · 火花线 · 分段 · 逐行 (给 rows) ⇄ 多日 = 火花线 · 逐日; factor 叠因子分位与组, exprs 叠表达式
//   原文 ⇄ 展示同一份 Page; 展示另画逐行 / 逐日图 (ui/view_stock/ViewStock.cpp); 说明 tools/view_stock/README.md
// =============================================================================

#include "gui/task_agent/tools/Page.hpp"

#include <string>
#include <vector>

namespace GUI::Agent {

struct StockRes final : PageRes {
  bool day = true;                           // 一天 / 多日
  std::vector<std::string> fold_lines;       // 折叠后留的几行
  std::string gist;                          // 时间线一行
  std::vector<std::string> ticks;            // 横轴刻度 (行末时刻 / 日期)
  std::vector<double> close, high, low, vol; // 逐行 (一天) / 逐日 (多日; high / low 空)
  std::vector<double> rank;                  // 因子分位 (没给 factor = 空)
  std::vector<std::vector<double>> fv;       // [式子][点]
  std::string fold(const Call &c) const override;
  std::string title() const override { return gist; }
  void plot(int) const override;
};

} // namespace GUI::Agent
