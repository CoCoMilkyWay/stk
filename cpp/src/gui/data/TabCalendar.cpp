// Tab Calendar — 交易日历格: 一年一行, 一月一格阵 (稠密排布)

#include "gui/data/TabCalendar.hpp"
#include "base/Format.hpp"
#include "gui/kit/Kit.hpp"
#include "imgui.h"
#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <map>
#include <set>

namespace data::gui {

namespace theme = kit::theme;

// 图层色 (主题色): 除权除息 黄 (叠加) / L2 蓝 / 回测交易日 绿 / 节假日 紫; 底 = 工作日亮一档、周末暗一档; 悬停描亮白
constexpr ImVec4 kDivCol = theme::kWarn, kL2Col = theme::kGrab, kRangeCol = theme::kOk, kHolidayCol = theme::kBusy;
constexpr ImVec4 kWeekdayBg = theme::kFrameOn, kWeekendBg = theme::kFrame, kHoverCol = theme::kHi;
// 边框色 = 完整度: 100% 好 / 95–99% 提醒 / < 95% 坏 (库外 = 周末底色)
constexpr ImVec4 kFullCol = theme::kOk, kNearCol = theme::kWarn, kLackCol = theme::kBad;

// 尺寸 [字宽]: 格边长 / 边框粗 / 月间距 / 年号后间距
constexpr float kCellEm = 0.75f, kBorderEm = 0.125f, kMonthGapEm = 0.95f, kYearGapEm = 1.25f;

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
    const asset::Info &info,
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
// 由 asset::Info::days 建日历结构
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
  const float CELL_SIZE = kit::em(kCellEm), BORDER_THICKNESS = std::max(1.0f, std::round(kit::em(kBorderEm)));

  ImGui::BeginGroup();

  // 月名与星期头同一行 (列序 一 … 日)
  ImGui::TextDisabled("%2d月 一…日", month);

  // 本月 1 日是星期几
  int first_dow = GetDayOfWeek(year * 10000 + month * 100 + 1); // 0 = 周日, 1 = 周一, …, 6 = 周六

  // 换成周一 = 0: 周日 = 6, 周一 = 0
  int first_col = (first_dow + 6) % 7;

  // 格阵起点
  ImVec2 grid_start = ImGui::GetCursorScreenPos();

  // 绘制列表 (循环外取一次)
  ImDrawList *draw_list = ImGui::GetWindowDrawList();

  // 颜色先转 U32 (免重复转换)
  const ImU32 color_bg_weekday = ImGui::GetColorU32(kWeekdayBg);
  const ImU32 color_bg_weekend = ImGui::GetColorU32(kWeekendBg);
  const ImU32 color_purple = ImGui::GetColorU32(kHolidayCol);
  const ImU32 color_green = ImGui::GetColorU32(kRangeCol);
  const ImU32 color_blue = ImGui::GetColorU32(kL2Col);
  const ImU32 color_hover = ImGui::GetColorU32(kHoverCol);
  const ImU32 color_border_green = ImGui::GetColorU32(kFullCol);
  const ImU32 color_border_yellow = ImGui::GetColorU32(kNearCol);
  const ImU32 color_border_red = ImGui::GetColorU32(kLackCol);
  const ImU32 color_border_dark = color_bg_weekend;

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
    ImU32 border_color = color_border_dark; // 缺省 = 周末底色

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
          ImGui::GetColorU32(theme::fade(kDivCol, alpha)));
    }

    // 6. 悬停与提示
    const ImVec2 cell_max(x1, y1);
    if (ImGui::IsMouseHoveringRect(cell_pos, cell_max)) {
      state.hover_date = date_key;
      draw_list->AddRect(cell_pos, cell_max, color_hover, 0.0f, 0, 2.0f);

      // 提示: 日期 · 星期 · 交易日; 回测区间 / L2 覆盖 / 除权除息只数 + 逐只 (代码 简称 → 复权因子比值, >1 = 除权除息, 因子被上调)
      if (stats) {
        static const char *const kDowNames[] = {"周日", "周一", "周二", "周三", "周四", "周五", "周六"};
        constexpr size_t kMaxListed = 30;
        kit::Card card{base::strf("%s %s%s", base::dash(state.hover_date).c_str(), kDowNames[dow], stats->is_trading_day ? " · 交易日" : "")};
        card.row("回测区间", stats->is_in_backtest_range ? "是" : "否")
            .row("L2 覆盖", base::strf("%zu / %zu (%.1f%%)", stats->assets_with_orders, stats->total_assets, stats->completeness_orders() * 100.0f))
            .row("除权除息", base::strf("%zu 只", stats->dividend_events.size()));
        const size_t listed = std::min(stats->dividend_events.size(), kMaxListed);
        for (size_t k = 0; k < listed; ++k) {
          const DividendEvent &ev = stats->dividend_events[k];
          card.row(ev.code + "  " + (ev.name.empty() ? std::string("-") : ev.name), base::strf("×%.6f", ev.ratio));
        }
        if (stats->dividend_events.size() > listed)
          card.note(base::strf("… 另 %zu 只", stats->dividend_events.size() - listed));
        card.note("L2 覆盖的分母不计北交所与当日停牌").show();
      } else {
        kit::tip("%s 无数据", base::dash(state.hover_date).c_str());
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
  ImGui::TextColored(theme::kAcc, "%d", year);
  ImGui::SameLine(0, kit::em(kYearGapEm));

  ImGui::BeginGroup();
  for (int month = 1; month <= 12; ++month) {
    if (month > 1) {
      ImGui::SameLine(0, kit::em(kMonthGapEm));
    }
    RenderMonthGrid(year, month, daily_stats, state);
  }
  ImGui::EndGroup();
}

// ============================================================================
// Calendar 页入口
// ============================================================================

void RenderTabCalendar(
    const asset::Info &info,
    const asset::Asset &asset_data,
    base::Ymd backtest_start,
    base::Ymd backtest_end,
    CalendarState &calendar_state) {

  // 由 info.days 建日历
  CalendarData calendar;
  calendar.Build(info.days);

  if (calendar.start_year == 0) {
    ImGui::TextColored(theme::kWarn, "无交易日历: 先在 Sync 页同步基本面");
    return;
  }

  // 逐日统计: 建或复用缓存
  if (calendar_state.generation != asset_data.generation) {
    calendar_state.generation = asset_data.generation;
    calendar_state.daily_stats_cache = BuildDailyStats(info, asset_data, backtest_start, backtest_end);
  }

  // 工具行: 刷新 · 图层开关 (色块 = 该层的填色) · 完整度边框开关
  if (ImGui::Button("刷新", kit::btn_size()))
    calendar_state.daily_stats_cache = BuildDailyStats(info, asset_data, backtest_start, backtest_end);
  const auto layer = [](const char *label, const ImVec4 &col, bool &on, const char *hint) {
    ImGui::SameLine(0, kit::em(0.8f));
    ImGui::TextColored(on ? col : theme::kDim, "■");
    ImGui::SameLine(0, kit::em(0.25f));
    if (kit::toggle_button(label, on))
      on = !on;
    if (ImGui::IsItemHovered())
      kit::tip("%s", hint);
  };
  LayerVisibility &ly = calendar_state.layers;
  const std::string div_hint = base::strf("除权除息\n叠加层: 当日事件越多越黄, ≥ %d 只满黄", static_cast<int>(kDividendSaturationCount));
  layer("除权除息", kDivCol, ly.show_dividend_split, div_hint.c_str());
  layer("节假日", kHolidayCol, ly.show_holiday, "节假日\n不交易的工作日");
  layer("回测区间", kRangeCol, ly.show_backtest_range, "回测区间\n区间内的交易日");
  layer("L2 数据", kL2Col, ly.show_l2_data, "L2 数据\n当日有逐笔的资产 > 0");
  layer("完整度边框", kFullCol, ly.show_completeness, "完整度边框\n• 绿 = 100%  黄 = 95–99%  红 = < 95%\n• 库外的日子不描");
  ImGui::TextDisabled("填色优先 节假日 > 回测区间 > L2 数据, 除权除息叠在最上");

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
  kit::section(base::strf("%d–%d  ·  交易日 %d  ·  回测 %s ~ %s (%d 天)  ·  平均完整度 %.1f%%  ·  除权除息 %d 次", calendar.start_year, calendar.end_year, total_trading_days,
                          base::dash(backtest_start).c_str(), base::dash(backtest_end).c_str(), backtest_days, avg_completeness, total_dividend_events)
                   .c_str());

  // 日历格阵 (可滚动)
  kit::begin_panel("CalendarScroll", kit::Tone::Mid, ImVec2(0, 0), ImGuiWindowFlags_HorizontalScrollbar);

  // 一年一行
  for (int year = calendar.start_year; year <= calendar.end_year; ++year) {
    if (year > calendar.start_year)
      ImGui::Separator();
    RenderYearRow(year, calendar_state.daily_stats_cache, calendar_state);
  }

  kit::end_panel();
}

} // namespace data::gui
