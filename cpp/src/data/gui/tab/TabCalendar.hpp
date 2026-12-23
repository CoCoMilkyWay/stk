// TabCalendar — 交易日历格 (由 asset::Info::days 建): 除权除息 / 节假日 / 回测区间 / L2 覆盖

#pragma once

#include "data/engine/asset/Asset.hpp"
#include "data/engine/asset/Info.hpp"
#include <map>
#include <string>
#include <vector>

namespace data::gui {

// 单只资产的一次除权除息 (复权因子变点)
struct DividendEvent {
  std::string code;  // "000001.SZ"
  std::string name;  // 简称, 基本面查不到时为空
  float ratio = 0.0; // factor_curr / factor_prev
};

// Daily statistics aggregated for a single date. L2 覆盖率只有一个口径 (逐笔).
struct DailyStats {
  base::Ymd date = 0;
  bool is_trading_day = false;
  bool is_holiday = false; // 非周末的不交易日
  bool is_in_backtest_range = false;

  // L2 覆盖
  size_t total_assets = 0; // 当日在市只数
  size_t assets_with_orders = 0;

  // Dividend/split events (按全局 id 升序; 数量即 .size())
  std::vector<DividendEvent> dividend_events;

  // 完整度 (0 ~ 1)
  float completeness_orders() const {
    return total_assets > 0 ? (float)assets_with_orders / total_assets : 0.0f;
  }
};

// 图层开关
struct LayerVisibility {
  bool show_dividend_split = true; // 第 1 层: 黄 (半透明叠加, 见 kDividendSaturationCount)
  bool show_holiday = true;        // 第 2 层: 紫
  bool show_backtest_range = true; // 第 3 层: 绿
  bool show_l2_data = true;        // 第 4 层: 蓝
  bool show_completeness = true;   // 边框: 绿 / 黄 / 红
};

// 黄色达到满饱和度所需的当日除权除息资产数.
//
// 全市场口径下几乎每个交易日都有除权除息, 铺成实心黄会把下面三层全盖掉,
// 所以黄色是按当日事件数定 alpha 的叠加层: 到这个数就是满黄, 越少越透.
inline constexpr float kDividendSaturationCount = 50.0f;

// 只有 1~2 个资产时 alpha 趋 0 会彻底看不见, 给条下限
inline constexpr float kDividendAlphaFloor = 0.15f;

// 页面态
struct TabCalendarState {
  int selected_year = -1;
  int selected_month = -1;
  int selected_day = -1;
  base::Ymd hover_date = 0;
  std::map<base::Ymd, DailyStats> daily_stats_cache; // 日 → 统计
  uint64_t generation = 0;                           // 缓存对应的 asset::Asset::generation
  LayerVisibility layers;
};

// Calendar 页: 日历格阵
void render_tab_calendar(
    const asset::Info &info,
    const asset::Asset &asset_data,
    base::Ymd backtest_start,
    base::Ymd backtest_end,
    TabCalendarState &ui);

} // namespace data::gui
