#pragma once

// =============================================================================
// bar1m 日截面 (output/data/fundamental/YYYY-MM/bar1m/YYYY-MM-DD.parquet) → 稠密 [A][255] 分钟 K: Bar 档 TS 的输入
// =============================================================================
//   bar1m: 每资产每日 241 根 (09:25 撮合 + 09:31..11:30 + 13:01..15:00), 时间戳 = bar 结束时刻, 价格不复权.
//   时间戳 → L_1min 行: 09:25 → 行 10 (撮合 bar 本身), 其余 hh:mm → 分钟 hh:mm−1 的行 (09:31 → 15, 11:30 → 134,
//   13:01 → 135, 15:00 → 254). 14:58 / 14:59 两根 (收盘竞价期, volume 0) 照填, 无成交.
//   无 bar 的行全 0 (volume 0 = 无成交; core::Bar 携带日内最近成交价).
//   有成交 bar 的 amount 夹到 [volume · low, volume · high] (源数据有 amount = 0 / 整数元截断 / 与 OHLC 不同口径的 bar; 缺 → 下界):
//   amount / volume (VWAP: 标签 entry / Trade / Tod) 恒落在本 bar 价格区间内.
//   两源同一写法 reset → put(a, stamp_row(时间戳), bar): bar1m 分片 (load, parquet 时间戳) ⇄ 实盘新浪当日 (live/app/LiveFactorService.cpp, 槽标号 + 9:25 撮合).
//   读盘经 fundamental::daily (与基本面表同一读侧); 代码 → ids (A 轴码表, id = 轴下标), 不在 ids 的代码跳过.
//   分片缺失 → assert (日期轴不越过末个 bar1m 日, 见 features/compute/FeedBar.cpp).
// 本 TU (Bar1mDay.cpp) precise-math: parquet 缺失值是 NaN.
// =============================================================================

#include "base/Date.hpp"
#include "features/TimeIndex.hpp"
#include <cstddef>
#include <cstdint>
#include <vector>

namespace data::fundamental {
class Catalog;
class Ids;
class Scratch;
} // namespace data::fundamental
namespace features::core {

struct Bar1m {
  float open = 0.0f, high = 0.0f, low = 0.0f, close = 0.0f; // [元] 不复权
  float amount = 0.0f;                                      // [元]
  uint32_t volume = 0;                                      // [股]; 0 = 本分钟无成交
  bool operator==(const Bar1m &) const = default;
};

inline constexpr int kAuctionStamp = rule::aclock::kOpenMatch / 60; // 09:25 撮合 bar 的时间戳 (墙钟分钟)
// bar 结束时间戳 (墙钟分钟) → L_1min 行; 不在交易时段 → TRADE_MINUTES_PER_DAY
size_t stamp_row(int stamp);

struct Bar1mDay {
  base::Ymd date = 0;
  size_t A = 0;              // 资产轴前缀长度 (= Bar 档张量 A)
  std::vector<Bar1m> rows;   // [A][TRADE_MINUTES_PER_DAY]
  std::vector<uint8_t> has;  // [A] 本资产当日有任一 bar
  size_t n_assets = 0;       // has 计数 (日志)
  size_t n_skipped_rows = 0; // 不在 ids 的代码的行数 (日志)

  // 资产 a 当日 255 行; 无 bar → nullptr (零事件日)
  const Bar1m *asset(size_t a) const { return has[a] ? rows.data() + a * TRADE_MINUTES_PER_DAY : nullptr; }
  // 资产 a 两日 [0, n) 行首个不同的行 (无 bar = 255 根空 bar); 全同 → n
  size_t diff(const Bar1mDay &o, size_t a, size_t n) const;

  // 开写日 d (A 只, 全无 bar; 缓冲跨日复用)
  void reset(base::Ymd d, size_t A);
  // 资产 a 的 L_1min 行 m 写入一根 (有成交的额夹到 [量 · 低, 量 · 高])
  void put(size_t a, size_t m, Bar1m b);
  // 解码 d 的分片; A = ids.size(); x = 本格暂存
  void load(const data::fundamental::Catalog &cat, const data::fundamental::Ids &ids, data::fundamental::Scratch &x, base::Ymd d);
};

} // namespace features::core
