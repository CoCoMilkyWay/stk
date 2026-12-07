#include "features/Bar1mDay.hpp"

#include "fundamental/Scan.hpp"
#include "misc/parquet.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

static_assert(MORNING_START_MIN + 10 == kAuctionStamp);

size_t stamp_row(int stamp) {
  const int m = stamp == kAuctionStamp ? stamp : stamp - 1;
  if (m >= MORNING_START_MIN && m < MORNING_END_MIN)
    return static_cast<size_t>(m - MORNING_START_MIN);
  if (m >= AFTERNOON_START_MIN && m < AFTERNOON_START_MIN + static_cast<int>(TRADE_MINUTES_PER_DAY - MORNING_MINUTES))
    return MORNING_MINUTES + static_cast<size_t>(m - AFTERNOON_START_MIN);
  return TRADE_MINUTES_PER_DAY;
}

bool Bar1mDay::same(const Bar1mDay &o, size_t n) const {
  assert(A == o.A && n <= TRADE_MINUTES_PER_DAY);
  static constexpr Bar1m kNone{};
  for (size_t a = 0; a < A; ++a) {
    const Bar1m *x = asset(a), *y = o.asset(a);
    for (size_t m = 0; m < n; ++m)
      if (!((x ? x[m] : kNone) == (y ? y[m] : kNone)))
        return false;
  }
  return true;
}

void Bar1mDay::reset(misc::Ymd d, size_t A_) {
  assert(A_ > 0);
  date = d;
  A = A_;
  rows.resize(A * TRADE_MINUTES_PER_DAY);
  has.assign(A, 0);
  n_assets = 0;
  n_skipped_rows = 0;
}

void Bar1mDay::put(size_t a, size_t m, Bar1m b) {
  assert(a < A && m < TRADE_MINUTES_PER_DAY);
  if (!has[a]) {
    std::fill_n(rows.data() + a * TRADE_MINUTES_PER_DAY, TRADE_MINUTES_PER_DAY, Bar1m{});
    has[a] = 1;
    ++n_assets;
  }
  if (b.volume > 0 && b.close > 0.0f) { // 有成交 (同 ResamplerBar2Min 收 bar 判据)
    const double lo = static_cast<double>(b.volume) * b.low, hi = static_cast<double>(b.volume) * b.high, amt = b.amount;
    b.amount = static_cast<float>(!(amt >= lo) ? lo : amt > hi ? hi
                                                               : amt);
  }
  rows[a * TRADE_MINUTES_PER_DAY + m] = b;
}

void Bar1mDay::load(const fundamental::Catalog &cat, const fundamental::Ids &ids, fundamental::Scratch &x, misc::Ymd d) {
  static const fundamental::Spec &kSpec = fundamental::spec("bar1m");
  static const std::vector<std::string> kCols = {"open", "high", "low", "close", "volume", "amount"};
  reset(d, ids.size());

  [[maybe_unused]] const bool present = fundamental::daily(cat, ids, kSpec, d, kCols, x, [&](const fundamental::Rows &r) {
    const misc::pq::Col c_date = r.col("date"), c_open = r.col("open"), c_high = r.col("high"), c_low = r.col("low"),
                        c_close = r.col("close"), c_vol = r.col("volume"), c_amt = r.col("amount");
    std::int64_t hit = 0;
    r.each([&](std::int64_t i, std::uint32_t id, misc::Ymd day) {
      const fundamental::At at{.d = d, .code = ids.code(id)};
      fundamental::expect(day == d, kSpec, at, "分片内日期与文件名不符");
      const float vol = c_vol.f32(i);
      fundamental::expect(vol >= 0.0f && vol <= static_cast<float>(std::numeric_limits<uint32_t>::max()), kSpec, at, "volume 越界");
      const size_t m = stamp_row(c_date.minute_of_day(i));
      fundamental::expect(m < TRADE_MINUTES_PER_DAY, kSpec, at, "时间戳不在交易时段");
      const Bar1m b{c_open.f32(i), c_high.f32(i), c_low.f32(i), c_close.f32(i), c_amt.f32(i), static_cast<uint32_t>(vol)};
      if (b.volume > 0 && b.close > 0.0f)
        fundamental::expect(b.open > 0.0f && b.low > 0.0f && b.high >= b.low, kSpec, at, "有成交 bar 的 open / low 须 > 0 且 high ≥ low");
      put(id, m, b);
      ++hit;
    });
    n_skipped_rows = static_cast<size_t>(r.size() - hit);
  });
  assert(present && "bar1m: 分片缺失");
}
