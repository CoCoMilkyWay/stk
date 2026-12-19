#pragma once

// =============================================================================
// view_stock — 看个股: 纯后台 (Pure 形), 读台面 Bay 的观察口径, 一只票在流式观察核上 (tools/Stream.hpp) 取它的列
// =============================================================================
//   两种模式 (给不给 date): 一天 = 当日 · 火花线 · 分段 · 逐行 (给 rows) ⇄ 多日 = 火花线 · 逐日; factor 叠因子分位与组, exprs 叠表达式
//   原文 ⇄ 展示同一份 Page; 展示另画逐行 / 逐日图 (agent/gui/tools/view_stock/ViewStock.cpp); 说明 tools/view_stock/README.md
// =============================================================================

#include "agent/app/tools/Rig.hpp"

#include <string>
#include <vector>

namespace agent::app {

struct StockRes final : Res {                   // 模式 = 一天 StockDay / 多日 StockDays
  std::vector<std::string> ticks;               // 横轴刻度 (行末时刻 / 日期)
  std::vector<double> close, high, low, volume; // 逐行 (一天) / 逐日 (多日; high / low 空)
  std::vector<double> rank;                     // 因子分位 (没给 factor = 空)
  std::vector<std::vector<double>> fv;          // [式子][点]
  void plot(int) const override;
};

} // namespace agent::app
