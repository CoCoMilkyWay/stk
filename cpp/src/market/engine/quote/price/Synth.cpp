#include "market/engine/quote/price/Synth.hpp"

#include "data/engine/fund/Scan.hpp"
#include "features/engine/pool/Select.hpp"
#include "features/engine/tier/bar/minute/Bar1mDay.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <span>
#include <utility>
#include <vector>

namespace market::quote {

namespace {

float val(const features::store::Reader::DayColumns &dc, size_t t, size_t i, size_t a) {
  const float x = dc.at(t, i, a);
  return std::isfinite(x) ? x : 0.f;
}

// 两份列集: 日行前 kQuoteCols 列 ⇄ L_1min K 线列 (KCol 序)
const std::vector<size_t> &row_cols() {
  static const std::vector<size_t> c = features::pool::day_cols(features::pool::kQuoteCols);
  return c;
}
const std::vector<size_t> &minute_cols() {
  static const std::vector<size_t> c = features::kline_cols(features::L_1min);
  return c;
}

} // namespace

void row_bind(features::store::Reader::DayColumns &dc, size_t A) { dc.bind(A, features::L_1day, row_cols()); }

void minute_bind(features::store::Reader::DayColumns &mc, size_t A) { mc.bind(A, features::L_1min, minute_cols()); }

void read_row(const features::store::Reader &rd, base::Ymd d, features::store::Reader::DayColumns &dc, Row &r) {
  rd.read(d, dc);
  const size_t A = dc.A;
  for (std::vector<float> &v : r.price)
    v.resize(A);
  r.amount.resize(A), r.pre.resize(A), r.trade.resize(A);
  for (size_t a = 0; a < A; ++a) {
    r.trade[a] = val(dc, 0, features::pool::kColTs, a) > 0.5f;
    for (size_t j = 0; j < 4; ++j)
      r.price[j][a] = val(dc, 0, features::pool::kColOpen + j, a);
    r.amount[a] = std::expm1(val(dc, 0, features::pool::kColAmount, a));
    r.pre[a] = val(dc, 0, features::pool::kColPre, a);
  }
}

const Bars &MinuteBlock::of(const features::store::Reader::DayColumns &mc, size_t a) {
  assert(a < mc.A);
  if (mc.date != date_ || a < a0_ || a >= a0_ + kWidth) {
    assert(mc.fields == minute_cols());
    date_ = mc.date, a0_ = a / kWidth * kWidth;
    const size_t n = std::min(kWidth, mc.A - a0_);
    for (size_t j = 0; j < n; ++j)
      bars_[j].has.reset();
    const features::FeatureFloat *col[features::kKCols];
    for (size_t i = 0; i < features::kKCols; ++i)
      col[i] = mc.col(i);
    const auto v = [&](size_t i, size_t o) {
      const float x = static_cast<float>(col[i][o]);
      return std::isfinite(x) ? x : 0.f;
    };
    for (size_t t = 0; t < features::level_valid_rows(features::L_1min); ++t) {
      const int s = row_slot(t);
      for (size_t j = 0, o = t * mc.A + a0_; j < n; ++j, ++o)
        if (v(features::kKTs, o) > 0.5f)
          if (const Cell c = cell(v(features::kKOpen, o), v(features::kKHigh, o), v(features::kKLow, o), v(features::kKClose, o), std::expm1(v(features::kKAmount, o))); traded(c))
            bars_[j].add(s, c);
    }
  }
  return bars_[a - a0_];
}

void each_daily(data::fund::Scratch &xs, const data::fund::Shard &sh, const data::fund::Ids &ids,
                const std::function<void(uint32_t, const Candle &)> &f) {
  static const data::fund::Spec &kDaily = data::fund::spec(kBar1d);
  static const std::vector<std::string> kCols = {"open", "high", "low", "close", "amount", "pre_close"};
  const data::fund::Rows r = xs.open(sh, kDaily, kCols, ids);
  base::parquet::Col c[6];
  for (size_t j = 0; j < kCols.size(); ++j)
    c[j] = r.col(kCols[j]);
  r.each([&](std::int64_t i, std::uint32_t id, base::Ymd d) {
    f(id, {cell(c[0].f32(i), c[1].f32(i), c[2].f32(i), c[3].f32(i), c[4].f32(i)), d, c[5].f32(i)});
  });
}

void bars_of(const features::bar::Bar1m *m, Bars &b) {
  b.has.reset();
  if (!m)
    return;
  for (size_t t = 0; t < features::kTradeMinutesPerDay; ++t)
    if (const Cell c = cell(m[t].open, m[t].high, m[t].low, m[t].close, m[t].amount); traded(c))
      b.add(row_slot(t), c);
}

StockRow LibDay::row(size_t j, Cell &c, Bars &) const {
  const float x = cur.price[3][j];
  c = cell(cur.price[0][j], cur.price[1][j], cur.price[2][j], x, cur.amount[j]);
  return {prev.pre[j], traded_row(cur, j) ? &c : nullptr, mb.of(mc, j)};
}

StockRow FundDay::row(size_t j, Cell &, Bars &b) const {
  const Candle &c = price[j];
  bars_of(bd.asset(j), b);
  return {c.ref, traded(c) ? &c : nullptr, b};
}

StockRow SinaDay::row(size_t j, Cell &, Bars &) const {
  const Candle &c = price[j];
  return {c.ref, traded(c) ? &c : nullptr, bars[j]};
}

Census census(const rule::Members &m, size_t K) {
  Census t;
  t.members.assign(K, 0), t.weight.assign(K, 0.0), t.cap.assign(K, 0.0);
  std::vector<double> dot(K * K);
  std::vector<std::pair<size_t, Constituent>> cs; // (篮子, 成分)
  for (size_t r = 0; r < m.size(); ++r) {
    const std::span<const rule::Members::Weight> ws = m.of(r);
    for (size_t u = 0; u < ws.size(); ++u) {
      const rule::Members::Weight &x = ws[u];
      assert(x.key < K);
      ++t.members[x.key], t.weight[x.key] += x.w, t.cap[x.key] += m.cap[r];
      cs.push_back({x.key, {m.id[r], x.w}});
      dot[x.key * K + x.key] += static_cast<double>(x.w) * x.w;
      for (size_t v = u + 1; v < ws.size(); ++v) {
        const rule::Members::Weight &y = ws[v];
        const double p = static_cast<double>(x.w) * y.w;
        dot[x.key * K + y.key] += p, dot[y.key * K + x.key] += p;
      }
    }
  }
  std::stable_sort(cs.begin(), cs.end(), [](const auto &p, const auto &q) { return p.second.w > q.second.w; });
  t.cons = base::bucket(K, cs, [](const auto &p) { return p.first; }, [](const auto &p) { return p.second; });
  t.overlap.resize(K * K);
  for (size_t i = 0; i < K; ++i)
    for (size_t j = 0; j < K; ++j) {
      const double nn = dot[i * K + i] * dot[j * K + j];
      t.overlap[i * K + j] = nn > 0 ? static_cast<float>(dot[i * K + j] / std::sqrt(nn)) : 0.f;
    }
  return t;
}

} // namespace market::quote
