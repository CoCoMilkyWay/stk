#include "features/Bar1mDay.hpp"

#include "fundamental/Scan.hpp"
#include "misc/parquet.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

namespace {

constexpr int kAuctionStamp = 9 * 60 + 25; // 09:25 撮合 bar

// bar 结束时间戳 (墙钟分钟) → L_1min 行; 不在交易时段 → TRADE_MINUTES_PER_DAY
size_t stamp_to_min(int stamp) {
  const int m = stamp == kAuctionStamp ? stamp : stamp - 1;
  if (m >= MORNING_START_MIN && m < MORNING_END_MIN)
    return static_cast<size_t>(m - MORNING_START_MIN);
  if (m >= AFTERNOON_START_MIN && m < AFTERNOON_START_MIN + static_cast<int>(TRADE_MINUTES_PER_DAY - MORNING_MINUTES))
    return MORNING_MINUTES + static_cast<size_t>(m - AFTERNOON_START_MIN);
  return TRADE_MINUTES_PER_DAY;
}

static_assert(MORNING_START_MIN + 10 == kAuctionStamp);

} // namespace

void clamp_amount(Bar1m &b) {
  if (b.volume == 0 || !(b.close > 0.0f))
    return;
  const double lo = static_cast<double>(b.volume) * b.low, hi = static_cast<double>(b.volume) * b.high, amt = b.amount;
  b.amount = static_cast<float>(!(amt >= lo) ? lo : amt > hi ? hi
                                                             : amt);
}

void Bar1mDay::load(const fundamental::Catalog &cat, const fundamental::Ids &ids, fundamental::Scratch &x, misc::Ymd d) {
  static const fundamental::Spec &kSpec = fundamental::spec("bar1m");
  static const std::vector<std::string> kCols = {"open", "high", "low", "close", "volume", "amount"};
  date = d;
  A = ids.size();
  assert(A > 0);
  rows.resize(A * TRADE_MINUTES_PER_DAY);
  has.assign(A, 0);
  n_assets = 0;
  n_skipped_rows = 0;

  [[maybe_unused]] const bool present = fundamental::daily(cat, ids, kSpec, d, kCols, x, [&](const fundamental::Rows &r) {
    const misc::pq::Col c_date = r.col("date"), c_open = r.col("open"), c_high = r.col("high"), c_low = r.col("low"),
                        c_close = r.col("close"), c_vol = r.col("volume"), c_amt = r.col("amount");
    std::int64_t hit = 0;
    r.each([&](std::int64_t i, std::uint32_t id, misc::Ymd day) {
      const fundamental::At at{.d = d, .code = ids.code(id)};
      fundamental::expect(day == d, kSpec, at, "分片内日期与文件名不符");
      const size_t a = id;
      const float vol = c_vol.f32(i);
      fundamental::expect(vol >= 0.0f && vol <= static_cast<float>(std::numeric_limits<uint32_t>::max()), kSpec, at, "volume 越界");
      const size_t m = stamp_to_min(c_date.minute_of_day(i));
      fundamental::expect(m < TRADE_MINUTES_PER_DAY, kSpec, at, "时间戳不在交易时段");
      if (!has[a]) {
        std::fill_n(rows.data() + a * TRADE_MINUTES_PER_DAY, TRADE_MINUTES_PER_DAY, Bar1m{});
        has[a] = 1;
        ++n_assets;
      }
      Bar1m &b = rows[a * TRADE_MINUTES_PER_DAY + m];
      b.open = c_open.f32(i);
      b.high = c_high.f32(i);
      b.low = c_low.f32(i);
      b.close = c_close.f32(i);
      b.amount = c_amt.f32(i);
      b.volume = static_cast<uint32_t>(vol);
      if (b.volume > 0 && b.close > 0.0f) // 有成交 (同 ResamplerBar2Min 收 bar 判据)
        fundamental::expect(b.open > 0.0f && b.low > 0.0f && b.high >= b.low, kSpec, at, "有成交 bar 的 open / low 须 > 0 且 high ≥ low");
      clamp_amount(b);
      ++hit;
    });
    n_skipped_rows = static_cast<size_t>(r.size() - hit);
  });
  assert(present && "bar1m: 分片缺失");
}
