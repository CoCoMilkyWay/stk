#include "features/bar/Bar1mDay.hpp"

#include "base/file/Parquet.hpp"
#include "data/fundamental/Scan.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

namespace features::bar {

size_t stamp_row(int stamp) {
  const int c = (stamp == kAuctionStamp ? stamp : stamp - 1) * 60;
  return rule::aclock::trading(c) ? static_cast<size_t>(rule::aclock::fold(c, rule::aclock::kOpenCall) / 60) : kTradeMinutesPerDay;
}

size_t Bar1mDay::diff(const Bar1mDay &o, size_t a, size_t n) const {
  assert(A == o.A && a < A && n <= kTradeMinutesPerDay);
  static constexpr Bar1m kNone{};
  const Bar1m *x = asset(a), *y = o.asset(a);
  size_t m = 0;
  while (m < n && (x ? x[m] : kNone) == (y ? y[m] : kNone))
    ++m;
  return m;
}

void Bar1mDay::reset(base::Ymd d, size_t A_) {
  assert(A_ > 0);
  date = d;
  A = A_;
  rows.resize(A * kTradeMinutesPerDay);
  has.assign(A, 0);
  n_assets = 0;
  n_skipped_rows = 0;
}

void Bar1mDay::put(size_t a, size_t m, Bar1m b) {
  assert(a < A && m < kTradeMinutesPerDay);
  if (!has[a]) {
    std::fill_n(rows.data() + a * kTradeMinutesPerDay, kTradeMinutesPerDay, Bar1m{});
    has[a] = 1;
    ++n_assets;
  }
  if (b.volume > 0 && b.close > 0.0f) { // 有成交 (同 ResamplerBar2Min 收 bar 判据)
    const double lo = static_cast<double>(b.volume) * b.low, hi = static_cast<double>(b.volume) * b.high, amount = b.amount;
    b.amount = static_cast<float>(!(amount >= lo) ? lo : amount > hi ? hi
                                                                     : amount);
  }
  rows[a * kTradeMinutesPerDay + m] = b;
}

void Bar1mDay::load(const data::fundamental::Catalog &cat, const data::fundamental::Ids &ids, data::fundamental::Scratch &x, base::Ymd d) {
  static const data::fundamental::Spec &kSpec = data::fundamental::spec("bar1m");
  static const std::vector<std::string> kCols = {"open", "high", "low", "close", "volume", "amount"};
  reset(d, ids.size());

  [[maybe_unused]] const bool present = data::fundamental::daily(cat, ids, kSpec, d, kCols, x, [&](const data::fundamental::Rows &r) {
    const base::parquet::Col c_date = r.col("date"), c_open = r.col("open"), c_high = r.col("high"), c_low = r.col("low"),
                             c_close = r.col("close"), c_volume = r.col("volume"), c_amount = r.col("amount");
    std::int64_t hit = 0;
    r.each([&](std::int64_t i, std::uint32_t id, base::Ymd day) {
      const data::fundamental::At at{.d = d, .code = ids.code(id)};
      data::fundamental::expect(day == d, kSpec, at, "分片内日期与文件名不符");
      const float volume = c_volume.f32(i);
      data::fundamental::expect(volume >= 0.0f && volume <= static_cast<float>(std::numeric_limits<uint32_t>::max()), kSpec, at, "volume 越界");
      const size_t m = stamp_row(c_date.minute_of_day(i));
      data::fundamental::expect(m < kTradeMinutesPerDay, kSpec, at, "时间戳不在交易时段");
      const Bar1m b{c_open.f32(i), c_high.f32(i), c_low.f32(i), c_close.f32(i), c_amount.f32(i), static_cast<uint32_t>(volume)};
      if (b.volume > 0 && b.close > 0.0f)
        data::fundamental::expect(b.open > 0.0f && b.low > 0.0f && b.high >= b.low, kSpec, at, "有成交 bar 的 open / low 须 > 0 且 high ≥ low");
      put(id, m, b);
      ++hit;
    });
    n_skipped_rows = static_cast<size_t>(r.size() - hit);
  });
  assert(present && "bar1m: 分片缺失");
}

} // namespace features::bar
