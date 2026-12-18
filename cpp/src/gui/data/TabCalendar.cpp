// Tab Calendar — 交易日历格: 一年一行, 一月一格阵 (稠密排布)

#include "gui/data/TabCalendar.hpp"
#include "gui/kit/Kit.hpp"
#include "imgui.h"
#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <map>
#include <set>

namespace data::gui {

// 填色
constexpr ImVec4 COLOR_YELLOW = ImVec4(1.0f, 0.95f, 0.2f, 1.0f); // 黄: 除权除息
constexpr ImVec4 COLOR_BLUE = ImVec4(0.3f, 0.7f, 1.0f, 1.0f);    // 蓝: 有 L2
constexpr ImVec4 COLOR_GREEN = ImVec4(0.3f, 0.95f, 0.4f, 1.0f);  // 绿: 回测交易日
constexpr ImVec4 COLOR_PURPLE = ImVec4(0.7f, 0.3f, 0.9f, 1.0f);  // 紫: 节假日
constexpr ImVec4 COLOR_GRAY = ImVec4(0.3f, 0.3f, 0.3f, 1.0f);    // 灰: 其余
constexpr ImVec4 COLOR_HOVER = ImVec4(1.0f, 0.95f, 0.3f, 1.0f);  // 悬停高亮

// 边框色: 完整度
constexpr ImVec4 BORDER_GREEN = ImVec4(0.2f, 0.9f, 0.3f, 1.0f);   // 100%
constexpr ImVec4 BORDER_YELLOW = ImVec4(0.95f, 0.9f, 0.2f, 1.0f); // 95-99%
constexpr ImVec4 BORDER_RED = ImVec4(0.95f, 0.2f, 0.2f, 1.0f);    // <95%

constexpr float CELL_SIZE = 12.0f;       // 格边长 (px)
constexpr float BORDER_THICKNESS = 2.0f; // 边框粗 (px)
constexpr float MONTH_SPACING = 15.0f;   // 月间距

// ============================================================================
// 日期工具
// ============================================================================

// 星期几 (0 = 周日, 1 = 周一, …, 6 = 周六)
int GetDayOfWeek(base::Ymd date) { return (base::weekday_of(date) + 1) % 7; }

bool IsLeapYear(int year) {
  return (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
}

int DaysInMonth(int year, int month) {
  assert(month >= 1 && month <= 12);

  static constexpr int days_by_month[] = {
      31, 28, 31, 30, 31, 30,
      31, 31, 30, 31, 30, 31};

  if (month == 2 && IsLeapYear(year)) {
    return 29;
  }

  return days_by_month[month - 1];
}

// ============================================================================
// 汇各数据源的逐日统计
// ============================================================================

std::map<base::Ymd, DailyStats> BuildDailyStats(
    const asset::AssetInfo &info,
    const asset::Asset &asset_data,
    base::Ymd backtest_start,
    base::Ymd backtest_end) {

  std::map<base::Ymd, DailyStats> stats_map;

  // 1. 由 info.days (交易日历) 起
  for (const asset::CalendarDay &day : info.days) {
    const base::Ymd date = day.date;

    DailyStats &stats = stats_map[date];
    stats.date = date;
    stats.is_trading_day = day.trading;

    // 节假日: 不交易的工作日 (周一至周五)
    int dow = GetDayOfWeek(date);
    if (!stats.is_trading_day && dow >= 1 && dow <= 5) {
      stats.is_holiday = true;
    }

    // 标回测区间
    if (date >= backtest_start && date <= backtest_end) {
      stats.is_in_backtest_range = true;
    }
  }

  // 2. L2 统计取 asset::Asset::date_stats (已预算)
  for (const auto &[date, date_stat] : asset_data.date_stats) {
    auto it = stats_map.find(date);
    if (it != stats_map.end()) {
      it->second.total_assets = date_stat.total_assets;
      it->second.assets_with_orders = date_stat.assets_with_orders;
    }
  }

  // 3. 由 info.factors 探除权除息
  // factor[i] / factor[i − 1] ≠ 1 即有事件
  for (size_t id = 0; id < info.factors.size(); ++id) {
    const std::span<const asset::FactorPoint> points = info.factors[id];
    for (size_t i = 1; i < points.size(); ++i) {
      // 复权因子有实变 (除权除息)
      const float ratio = points[i].factor / points[i - 1].factor;
      if (std::abs(ratio - 1.0) > 0.0001) { // 事件判据阈值
        auto it = stats_map.find(points[i].date);
        if (it != stats_map.end())
          it->second.dividend_events.push_back({info.codes[id], info.stocks[id].name, ratio});
      }
    }
  }

  return stats_map;
}

// ============================================================================
// 由 AssetInfo::days 建日历结构
// ============================================================================

struct CalendarData {
  std::map<int, std::map<int, std::set<int>>> trading_days; // 年 → 月 → 日
  int start_year = 0;
  int end_year = 0;

  void Build(const std::vector<asset::CalendarDay> &days) {
    trading_days.clear();

    for (const asset::CalendarDay &day : days)
      if (day.trading)
        trading_days[base::year_of(day.date)][base::month_of(day.date)].insert(base::mday_of(day.date));

    // 年份范围
    if (!trading_days.empty()) {
      start_year = trading_days.begin()->first;
      end_year = trading_days.rbegin()->first;
    }
  }

  bool IsTradingDay(int year, int month, int day) const {
    auto year_it = trading_days.find(year);
    if (year_it == trading_days.end())
      return false;

    auto month_it = year_it->second.find(month);
    if (month_it == year_it->second.end())
      return false;

    return month_it->second.find(day) != month_it->second.end();
  }
};

// ============================================================================
// 画一个月的格阵
// ============================================================================

void RenderMonthGrid(
    int year,
    int month,
    const std::map<base::Ymd, DailyStats> &daily_stats,
    CalendarState &state) {
  const char *month_names[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun",
                               "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};

  ImGui::BeginGroup();

  // 月名与星期头同一行
  ImGui::Text("%s 一...日", month_names[month - 1]);

  // 本月 1 日是星期几
  int first_dow = GetDayOfWeek(year * 10000 + month * 100 + 1); // 0 = 周日, 1 = 周一, …, 6 = 周六

  // 换成周一 = 0: 周日 = 6, 周一 = 0
  int first_col = (first_dow + 6) % 7;

  // 格阵起点
  ImVec2 grid_start = ImGui::GetCursorScreenPos();

  // 绘制列表 (循环外取一次)
  ImDrawList *draw_list = ImGui::GetWindowDrawList();

  // 颜色先转 U32 (免重复转换)
  const ImU32 color_bg_weekday = ImGui::GetColorU32(COLOR_GRAY);
  const ImU32 color_bg_weekend = ImGui::GetColorU32(ImVec4(0.15f, 0.15f, 0.15f, 1.0f));
  const ImU32 color_purple = ImGui::GetColorU32(COLOR_PURPLE);
  const ImU32 color_green = ImGui::GetColorU32(COLOR_GREEN);
  const ImU32 color_blue = ImGui::GetColorU32(COLOR_BLUE);
  const ImU32 color_hover = ImGui::GetColorU32(COLOR_HOVER);
  const ImU32 color_border_green = ImGui::GetColorU32(BORDER_GREEN);
  const ImU32 color_border_yellow = ImGui::GetColorU32(BORDER_YELLOW);
  const ImU32 color_border_red = ImGui::GetColorU32(BORDER_RED);
  const ImU32 color_border_dark = ImGui::GetColorU32(ImVec4(0.15f, 0.15f, 0.15f, 1.0f));

  // 记最大行号 (算高度)
  int max_row = 0;

  const int days_in_month = DaysInMonth(year, month);

  // 日格 (只本月有效日, 每行 7 格, 按星期对齐)
  for (int day = 1; day <= days_in_month; ++day) {
    const base::Ymd date_key = year * 10000 + month * 100 + day;

    int dow = GetDayOfWeek(date_key);

    // 格位
    int total_offset = first_col + day - 1;
    int col = total_offset % 7;
    int row = total_offset / 7;
    if (row > max_row)
      max_row = row;

    // 当日统计
    auto stats_it = daily_stats.find(date_key);
    const DailyStats *stats = (stats_it != daily_stats.end()) ? &stats_it->second : nullptr;

    // 稠密排布的坐标
    ImVec2 cell_pos = ImVec2(
        grid_start.x + col * CELL_SIZE,
        grid_start.y + row * CELL_SIZE);

    // 底色: 周末 / 工作日
    const ImU32 bg_color = (dow == 0 || dow == 6) ? color_bg_weekend : color_bg_weekday;

    // 像素对齐的坐标 (复用)
    const float x0 = floorf(cell_pos.x);
    const float y0 = floorf(cell_pos.y);
    const float x1 = floorf(cell_pos.x + CELL_SIZE);
    const float y1 = floorf(cell_pos.y + CELL_SIZE);

    // 1. 边框色 (total_assets > 0 才显完整度)
    ImU32 border_color = color_border_dark; // 缺省深灰

    // 有资产且开完整度的交易日: 绿 / 黄 / 红
    // total_assets == 0 = 该日在库外, 保持灰
    if (state.layers.show_completeness && stats && stats->is_trading_day && stats->total_assets > 0) {
      const float completeness = stats->completeness_orders();

      border_color = (completeness >= 0.9999f) ? color_border_green
                     : (completeness >= 0.95f) ? color_border_yellow
                                               : color_border_red;
    }

    // 2. 画边框 (先整格)
    draw_list->AddRectFilled(ImVec2(x0, y0), ImVec2(x1, y1), border_color);

    // 3. 按优先级定填色 (最高的可见层胜)
    // 优先级: 紫 > 绿 > 蓝 > 底色 (除权除息是叠加层, 见 5.)
    ImU32 fill_color = bg_color;

    if (stats) {
      // 自低到高逐层查 (后中的胜)
      if (state.layers.show_l2_data && stats->assets_with_orders > 0) {
        fill_color = color_blue;
      }

      if (state.layers.show_backtest_range && stats->is_in_backtest_range && stats->is_trading_day) {
        fill_color = color_green;
      }

      if (state.layers.show_holiday && stats->is_holiday) {
        fill_color = color_purple;
      }
    }

    // 4. 画内填 (四边各缩 BORDER_THICKNESS)
    const ImVec2 inner_min(x0 + BORDER_THICKNESS, y0 + BORDER_THICKNESS);
    const ImVec2 inner_max(x1 - BORDER_THICKNESS, y1 - BORDER_THICKNESS);
    draw_list->AddRectFilled(inner_min, inner_max, fill_color);

    // 5. 除权除息叠一层黄, alpha 按当日事件数给 (见 kDividendSaturationCount).
    // 不是替换 fill 而是叠加 —— 否则这一层一开就把节假日/回测区间/L2 全盖掉.
    if (state.layers.show_dividend_split && stats && !stats->dividend_events.empty()) {
      const float t = std::min(
          static_cast<float>(stats->dividend_events.size()) / kDividendSaturationCount, 1.0f);
      const float alpha = kDividendAlphaFloor + (1.0f - kDividendAlphaFloor) * t;
      draw_list->AddRectFilled(
          inner_min, inner_max,
          ImGui::GetColorU32(ImVec4(COLOR_YELLOW.x, COLOR_YELLOW.y, COLOR_YELLOW.z, alpha)));
    }

    // 6. 悬停与提示
    const ImVec2 cell_max(x1, y1);
    if (ImGui::IsMouseHoveringRect(cell_pos, cell_max)) {
      state.hover_date = date_key;
      draw_list->AddRect(cell_pos, cell_max, color_hover, 0.0f, 0, 2.0f);

      // 提示
      if (stats) {
        static const char *dow_names[] = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"};
        const char *dow_name = (dow >= 0 && dow <= 6) ? dow_names[dow] : "?";

        const float completeness = stats->completeness_orders() * 100.0f;

        ImGui::BeginTooltip();
        ImGui::Text("Date: %s (%s)%s", base::dash(state.hover_date).c_str(), dow_name,
                    stats->is_trading_day ? " [Trading Day]" : "");
        ImGui::Separator();
        ImGui::Text("Backtest Range: %s", stats->is_in_backtest_range ? "YES" : "NO");
        ImGui::Separator();
        ImGui::Text("L2 Data Coverage: (BJ / 当日停牌 不计入分母)");
        ImGui::Text("  Total Stocks: %zu", stats->total_assets);
        ImGui::Text("  With Orders: %zu (%.1f%%)", stats->assets_with_orders, completeness);
        ImGui::Separator();
        ImGui::Text("Dividend/Split Events: %zu stocks", stats->dividend_events.size());
        // 明细: 代码 + 简称 + 复权因子比值 (>1 = 除权除息, 因子被上调)
        constexpr size_t kMaxListed = 30;
        const size_t listed = std::min(stats->dividend_events.size(), kMaxListed);
        if (listed > 0) {
          // 固定列宽, 避免中文简称 3/4 字宽度不同导致错位
          ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 1.0f));
          if (ImGui::BeginTable(
                  "##dividend_events", 3,
                  ImGuiTableFlags_PadOuterX | ImGuiTableFlags_Resizable |
                      ImGuiTableFlags_NoSavedSettings)) {
            ImGui::TableSetupColumn("code", ImGuiTableColumnFlags_WidthFixed, 90.0f);
            ImGui::TableSetupColumn("name", ImGuiTableColumnFlags_WidthFixed, 90.0f);
            ImGui::TableSetupColumn("ratio", ImGuiTableColumnFlags_WidthFixed, 80.0f);
            for (size_t k = 0; k < listed; ++k) {
              const DividendEvent &ev = stats->dividend_events[k];
              ImGui::TableNextRow();
              ImGui::TableSetColumnIndex(0);
              ImGui::TextUnformatted(ev.code.c_str());
              ImGui::TableSetColumnIndex(1);
              ImGui::TextUnformatted(ev.name.empty() ? "-" : ev.name.c_str());
              ImGui::TableSetColumnIndex(2);
              ImGui::Text("x%.6f", ev.ratio);
            }
            ImGui::EndTable();
          }
          ImGui::PopStyleVar();
        }
        if (stats->dividend_events.size() > listed) {
          ImGui::TextDisabled("  ... +%zu more",
                              stats->dividend_events.size() - listed);
        }
        ImGui::EndTooltip();
      } else {
        kit::tip("%s (No data)", base::dash(state.hover_date).c_str());
      }

      // 点击
      if (ImGui::IsMouseClicked(0)) {
        state.selected_year = year;
        state.selected_month = month;
        state.selected_day = day;
      }
    }
  }

  // 为格阵占位
  float total_height = (max_row + 1) * CELL_SIZE;
  ImGui::SetCursorScreenPos(ImVec2(grid_start.x, grid_start.y + total_height));
  ImGui::Dummy(ImVec2(7 * CELL_SIZE, 0));

  ImGui::EndGroup();
}

// ============================================================================
// 画一年 (12 个月)
// ============================================================================

void RenderYearRow(
    int year,
    const std::map<base::Ymd, DailyStats> &daily_stats,
    CalendarState &state) {
  ImGui::Text("%d", year);
  ImGui::SameLine(0, 20);

  ImGui::BeginGroup();
  for (int month = 1; month <= 12; ++month) {
    if (month > 1) {
      ImGui::SameLine(0, MONTH_SPACING);
    }
    RenderMonthGrid(year, month, daily_stats, state);
  }
  ImGui::EndGroup();
}

// ============================================================================
// Calendar 页入口
// ============================================================================

void RenderTabCalendar(
    const asset::AssetInfo &info,
    const asset::Asset &asset_data,
    base::Ymd backtest_start,
    base::Ymd backtest_end,
    CalendarState &calendar_state) {

  // 由 info.days 建日历
  CalendarData calendar;
  calendar.Build(info.days);

  if (calendar.start_year == 0) {
    ImGui::TextColored(kit::theme::kWarn,
                       "No trading calendar data available. Please sync fundamental first.");
    return;
  }

  // 逐日统计: 建或复用缓存
  if (calendar_state.generation != asset_data.generation) {
    calendar_state.generation = asset_data.generation;
    calendar_state.daily_stats_cache = BuildDailyStats(info, asset_data, backtest_start, backtest_end);
  }

  if (ImGui::Button("Refresh Data")) {
    calendar_state.daily_stats_cache.clear();
    calendar_state.daily_stats_cache = BuildDailyStats(info, asset_data, backtest_start, backtest_end);
  }

  // 图层开关
  ImGui::Text("Layers:");
  ImGui::SameLine();

  // 除权除息层 (黄)
  ImVec4 yellow_btn = calendar_state.layers.show_dividend_split ? COLOR_YELLOW : ImVec4(0.3f, 0.3f, 0.1f, 1.0f);
  ImGui::PushStyleColor(ImGuiCol_Button, yellow_btn);
  if (ImGui::SmallButton("除权除息")) {
    calendar_state.layers.show_dividend_split = !calendar_state.layers.show_dividend_split;
  }
  ImGui::PopStyleColor();
  ImGui::SameLine();

  // 节假日层 (紫)
  ImVec4 purple_btn = calendar_state.layers.show_holiday ? COLOR_PURPLE : ImVec4(0.2f, 0.1f, 0.3f, 1.0f);
  ImGui::PushStyleColor(ImGuiCol_Button, purple_btn);
  if (ImGui::SmallButton("节假日")) {
    calendar_state.layers.show_holiday = !calendar_state.layers.show_holiday;
  }
  ImGui::PopStyleColor();
  ImGui::SameLine();

  // 回测区间层 (绿)
  ImVec4 green_btn = calendar_state.layers.show_backtest_range ? COLOR_GREEN : ImVec4(0.1f, 0.3f, 0.1f, 1.0f);
  ImGui::PushStyleColor(ImGuiCol_Button, green_btn);
  if (ImGui::SmallButton("回测区间")) {
    calendar_state.layers.show_backtest_range = !calendar_state.layers.show_backtest_range;
  }
  ImGui::PopStyleColor();
  ImGui::SameLine();

  // L2 层 (蓝)
  ImVec4 blue_btn = calendar_state.layers.show_l2_data ? COLOR_BLUE : ImVec4(0.1f, 0.1f, 0.3f, 1.0f);
  ImGui::PushStyleColor(ImGuiCol_Button, blue_btn);
  if (ImGui::SmallButton("L2数据")) {
    calendar_state.layers.show_l2_data = !calendar_state.layers.show_l2_data;
  }
  ImGui::PopStyleColor();
  ImGui::SameLine();

  // 完整度边框开关
  if (ImGui::SmallButton(calendar_state.layers.show_completeness ? "完整性边框✓" : "完整性边框✗")) {
    calendar_state.layers.show_completeness = !calendar_state.layers.show_completeness;
  }

  ImGui::Spacing();
  ImGui::Separator();
  ImGui::Spacing();

  // 汇总统计
  int total_trading_days = 0;
  int total_dividend_events = 0;
  float avg_completeness = 0.0f;
  int backtest_days = 0;

  for (const auto &[date, stats] : calendar_state.daily_stats_cache) {
    if (stats.is_trading_day) {
      total_trading_days++;
    }
    if (stats.is_in_backtest_range && stats.is_trading_day) {
      backtest_days++;
      avg_completeness += stats.completeness_orders();
    }
    total_dividend_events += static_cast<int>(stats.dividend_events.size());
  }

  if (backtest_days > 0) {
    avg_completeness = (avg_completeness / backtest_days) * 100.0f;
  }

  // 汇总条
  ImGui::Text("[%d-%d] %d trading days | Backtest: [%s to %s] %d days",
              calendar.start_year, calendar.end_year, total_trading_days,
              base::dash(backtest_start).c_str(), base::dash(backtest_end).c_str(),
              backtest_days);
  ImGui::SameLine();
  ImGui::TextColored(kit::kHead,
                     " | Avg Completeness: %.1f%% | Dividend Events: %d",
                     avg_completeness, total_dividend_events);

  ImGui::Spacing();

  // 图例: 多层 (左 → 右)
  ImGui::Text("Layers (Left → Right):");
  ImGui::SameLine();
  ImGui::TextColored(COLOR_YELLOW, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("除权除息(≥%d只满黄)", static_cast<int>(kDividendSaturationCount));
  ImGui::SameLine(0, 10);
  ImGui::TextColored(COLOR_PURPLE, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("节假日");
  ImGui::SameLine(0, 10);
  ImGui::TextColored(COLOR_GREEN, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("回测区间");
  ImGui::SameLine(0, 10);
  ImGui::TextColored(COLOR_BLUE, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("L2数据");

  // 图例: 边框色
  ImGui::Text("Border:");
  ImGui::SameLine();
  ImGui::TextColored(BORDER_GREEN, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("100%%");
  ImGui::SameLine(0, 10);
  ImGui::TextColored(BORDER_YELLOW, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("95-99%%");
  ImGui::SameLine(0, 10);
  ImGui::TextColored(BORDER_RED, "■");
  ImGui::SameLine(0, 2);
  ImGui::Text("<95%%");

  ImGui::Spacing();
  ImGui::Separator();
  ImGui::Spacing();

  // 日历格阵 (可滚动)
  kit::begin_panel("CalendarScroll", kit::Tone::Mid, ImVec2(0, 0), ImGuiWindowFlags_HorizontalScrollbar);

  // 一年一行
  for (int year = calendar.start_year; year <= calendar.end_year; ++year) {
    RenderYearRow(year, calendar_state.daily_stats_cache, calendar_state);
    ImGui::Spacing();
    ImGui::Separator();
    ImGui::Spacing();
  }

  kit::end_panel();
}

} // namespace data::gui
