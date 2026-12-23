#pragma once

#include "beta/gui/tab/TabStyle.hpp"
#include "imgui.h"
#include "shared/gui/table/Sheet.hpp" // SheetSort

#include <cstdint>
#include <vector>

namespace beta::gui::detail {

using features::pool::Spec;

inline constexpr ImVec4 kBenchCol(0.6f, 0.6f, 0.6f, 1.0f), kNoneCol(0.5f, 0.5f, 0.5f, 1.0f);
inline constexpr ImVec4 kPairCol[2] = {{0.30f, 0.65f, 1.00f, 1.0f}, {1.00f, 0.55f, 0.15f, 1.0f}}; // 二元维的两色

using Mark = TabStyleState::Mark;
using enum TabStyleState::Mark;

// 绩效列 [StyleCol]: 表头 / 悬停 / 格式 / 显示倍数 / 好的方向 (+1 = 高好)
enum StyleCol : int { kColAnn,
                      kColAnnMed,
                      kColSharpe,
                      kColSharpeMed,
                      kColSharpePct,
                      kColMdd,
                      kColTurn,
                      kStyleCols };
struct ColDef {
  const char *name, *tip, *fmt;
  double scale;
  int better;
  float app::StyleStat::*field;
};
// 各列只算回测区间内; 滚动窗 = 以每日收尾的满一年; 年 = 基日 (窗起前一日) 到收尾日的日历跨度 / 365.25
inline constexpr ColDef kCols[kStyleCols] = {
    {"年化平均", "年化平均 = 各滚动窗对数年化 ln(收尾日净值 / 基日净值) / 年 的平均, 换回简单收益 (≈ 区间年化复合)", "%+.1f%%", 100.0, 1, &app::StyleStat::ann},
    {"年化中位", "年化中位 = 各滚动窗年化收益的中位", "%+.1f%%", 100.0, 1, &app::StyleStat::ann_med},
    {"夏普平均", "夏普平均 = 各滚动窗夏普的平均: 窗内日收益 均值 / 标准差 × √每年交易日 (无风险 0)", "%.2f", 1.0, 1, &app::StyleStat::sharpe},
    {"夏普中位", "夏普中位 = 各滚动窗夏普的中位 (= 图上累计中位夏普的末日值)\n• 线的缺省色 = 它的组内名次 (绿 = 好 → 红 = 差)", "%.2f", 1.0, 1, &app::StyleStat::sharpe_med},
    {"夏普分位",
     "夏普分位 = 区间内逐日的截面分位的平均: 每日把各线 (全部组, 含晚起) 的累计中位夏普 (图上的线) 排名, 最高 = 100% / 最低 = 0%, 再对该线有值的日取平均\n"
     "• 一直靠前的高, 只在末段冲上来的低; 区间条选近 N 年 = 看近 N 年是否一直靠前\n• 打分: 缺省按它降序",
     "%.0f%%", 100.0, 1, &app::StyleStat::sharpe_pct},
    {"最大回撤", "最大回撤 = 区间内净值自前高 (含区间起点) 的最大跌幅", "%.1f%%", 100.0, -1, &app::StyleStat::mdd},
    {"年换手", "年换手 = 区间内年化单边换手 (倍/年): 每次调仓 Σ (目标权 − 漂移后的权)⁺ 累计 / 年\n• 建仓 (在区间内) 计 1; 日频每日回到目标权, 周频两次调仓之间权随价漂移",
     "%.1f", 1.0, -1, &app::StyleStat::turn},
};
inline constexpr int kColBase = 1; // 表列 = 名 + 绩效列

inline double col_val(const app::StyleLine &line, int col) { return line.stat.*kCols[col].field; }

bool has(const std::vector<Spec> &v, const Spec &p);
void flip(TabStyleState &ui, const Spec &p);
ImVec4 mark_col(Mark m);
ImVec4 dim_col(uint16_t bits, int v);
void line_tip(const TabStyleState &ui, const app::StyleResult &r, size_t i);
void derive(TabStyleState &ui, const app::StyleResult &r);
void sort_lines(TabStyleState &ui, const app::StyleResult &r, const kit::SheetSort &so);

void grid_bar(TabStyleState &ui);
bool changes(TabStyleState &ui);
void plot(TabStyleState &ui, const app::StyleResult &r, const ImVec2 &size);
void range(TabStyleState &ui, const app::StyleResult &r, const ImVec2 &size);
void sheet(TabStyleState &ui, const app::StyleResult *r);

} // namespace beta::gui::detail
