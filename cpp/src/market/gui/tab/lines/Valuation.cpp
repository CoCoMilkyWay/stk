#include "lib/math/stat/Stat.hpp"
#include "market/gui/tab/lines/View.hpp"

#include <cassert>
#include <cmath>

namespace market::gui {

namespace {

// ---- 估值口径 (滚动窗 = lib/rule/ValRoll.hpp, 键 = 贵度; roll_of 逐日 / last_pct 末日, 同按日并集轴日) ----
// 收益率 ↔ 贵度 (取负; 自逆, 贵度升 = 贵): 窗内排序 / band 档一律在贵度上
float dear_of(float x) { return -x; }
// 估值分位 = 窗内键 ≤ 当日的权重和 le / 窗内可算点权重和 w (%)
float pct_of(double le, double w) { return static_cast<float>(100.0 * le / w); }

// 一腿一口的估值 v [D] 在估值账日轴上的滚动窗 (可算 = 有限, ≤ 0 照排, 在最贵端);
// 当日分位: 估值口 = 贵度 ≤ 当日的权重 (高 = 贵), 两融口 (up) = 贵度 ≥ 当日 = 占比 ≤ 当日的权重 (高 = 占比高)
struct ValSeries {
  alpha::app::LedgerColumn v;
  bool up;
  std::vector<float> dear;
  rule::valroll::Roll r;
  ValSeries(const rule::valroll::Axis &ax, const LinesLeg &lg, int m) : v(leg_val(lg, m)), up(margin_val(m)), dear(static_cast<size_t>(ax.size())), r(ax) {
    assert(lg.b->dates.size() == dear.size());
    for (size_t t = 0; t < dear.size(); ++t)
      dear[t] = dear_of(v[t]);
    r.reset(dear.data());
  }
  size_t size() const { return dear.size(); }
  // 日 t 的分位 (to(t) 之后, 当日可算)
  float pct(int t) const {
    const float m = dear[static_cast<size_t>(t)];
    return pct_of(up ? r.w() - r.lt(m) : r.le(m), r.w());
  }
};

// 收益率序列 v[0, n) 中 v > 0 的点的倍数 1 / v, 取 [kContourTrim, 1 − kContourTrim] 分位为区间, 首尾含在内 kContours 等分 (升序); 不足两个不同倍数 → 空
std::vector<double> levels_of(alpha::app::LedgerColumn v, size_t n) {
  std::vector<double> m;
  for (size_t i = 0; i < n; ++i)
    if (v[i] > 0.f)
      m.push_back(1.0 / v[i]);
  const double lo = math::quantile(m, kContourTrim), hi = math::quantile(m, 1.0 - kContourTrim);
  if (!(hi > lo))
    return {};
  std::vector<double> lv(kContours);
  for (int k = 0; k < kContours; ++k)
    lv[static_cast<size_t>(k)] = lo + (hi - lo) * k / (kContours - 1);
  return lv;
}

// 估值 s 在日并集轴各日 (at = 轴日 → 账行, −1 = 无; 有效的升序) 上的滚动分位 → o [轴日]: 各档 = 贵度加权 kBandQs 分位处的收益率,
// 当日估值分位 = ValSeries::pct; 等值线档按全史
void roll_of(ValSeries &s, const std::vector<int32_t> &at, LinesRoll &o) {
  const size_t D = at.size();
  o.levels = levels_of(s.v, s.size());
  for (std::vector<float> &q : o.q)
    q.assign(D, kNaN);
  o.pct.assign(D, kNaN);
  o.band.assign(D, 0);
  for (size_t k = 0; k < D; ++k) {
    const int t = at[k];
    if (t < 0 || !s.r.to(t))
      continue;
    for (int j = 0; j < rule::valroll::kBandQ; ++j)
      o.q[j][k] = s.v[s.r.at(rule::valroll::kBandQs[j])];
    o.band[k] = s.r.n_lt(0.f) == s.r.n(); // 窗内收益率全 > 0
    if (s.r.ok(t))
      o.pct[k] = s.pct(t);
  }
}

// 末点只查一个窗。估值按贵度升序, 两融按余额占比升序, 两者都含并列。
LinesLastPct last_pct(const rule::valroll::Axis &axis, const LinesLeg &leg, int m, const std::vector<int32_t> &at, int end) {
  const auto v = leg_val(leg, m);
  const bool up = margin_val(m);
  assert(leg.b->dates.size() == axis.dates.size());
  for (int k = end; k-- > 0;) {
    const int t = at[static_cast<size_t>(k)];
    if (t < 0 || !std::isfinite(v[t]))
      continue;
    const auto p = rule::valroll::percentile(axis, t, [&](int i) { return up ? v[i] : dear_of(v[i]); });
    return p ? LinesLastPct{k, static_cast<float>(100.0 * *p)} : LinesLastPct{};
  }
  return {};
}

} // namespace

void make_lines_roll(const LinesRollKey &key, LinesRolls &r) {
  r = {};
  if (!key.leg.b)
    return;
  const rule::valroll::Axis ax(key.axis->quotes[quote::kBasket]->dates, key.years);
  for (int b = key.lo; b < key.hi; ++b) {
    ValSeries s(ax, key.leg, b);
    roll_of(s, key.axis->val_at, r[b]);
  }
}

void make_lines_pct(const LinesPctKey &key, const LinesDerived &d, LinesPcts &p) {
  p.assign(d.rows.size(), {});
  if (key.vals->empty())
    return;
  const rule::valroll::Axis ax(key.axis->quotes[quote::kBasket]->dates, key.years);
  for (const std::pair<int, LinesLeg> &v : *key.vals) {
    const LinesLeg lg = val_leg(d.row(v.first), key.flip);
    for (int b = key.lo; b < key.hi; ++b)
      p[static_cast<size_t>(v.first)][b] = last_pct(ax, lg, b, key.axis->val_at, key.d1);
  }
}

} // namespace market::gui
