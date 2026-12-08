#include "cost/Fit.hpp"
#include "cost/Sample.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "features/TimeIndex.hpp" // Clock_to_L_sec
#include "fundamental/AssetAxis.hpp"
#include "misc/exec.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <span>
#include <utility>
#include <vector>

namespace cost {

namespace {

using misc::Ymd;
constexpr std::size_t kPerDay = kSampleStocks * (120 + 117);      // 一日样本数上限: 只数 × 连续竞价分钟
constexpr double kFixed = 1e-3;                                   // 对照: 固定千 1
constexpr double kNaN = std::numeric_limits<double>::quiet_NaN(); //

// ---------------------------------------------------------------- all.bar 库

// 时刻 T (自零点的秒) → 交易秒 (L_sec)
size_t sec_of(int32_t T) { return Clock_to_L_sec(static_cast<uint8_t>(T / 3600), static_cast<uint8_t>(T / 60 % 60), static_cast<uint8_t>(T % 60)); }
// 交易秒 s 已走完的最后一个 L_1min 行 = 秒行 s 上 L_1min 列的 as-of (与装载读计划同一投影 level_asof)
size_t row_at(size_t s) {
  const std::ptrdiff_t r = level_asof(L_1min, false, L_sec, false, s);
  assert(r >= 0 && "T 须在当日首个分钟行收行之后");
  return static_cast<size_t>(r);
}

// all.bar 的读侧: 前一交易日 (D−1) 的 L_1day (kDayCols 后接两侧涨跌停) + 全市场 (market) ⇄ 样本日 D 的 L_1min (kRowCols)
constexpr const char *kLimCols[kSides] = {"lim_up", "lim_dn"}; // [侧] 全簿吃不完的余额的成交价 (前一日行的涨跌停 = 当日适用)
struct Bar {
  const FeatureLib &lib;
  FeatureRead rd;
  std::vector<uint32_t> sub; // 全局 id → 库轴下标 (不在轴上 = ~0u)
  std::vector<size_t> day_f = bar_cols(L_1day, kDayCols), row_f = bar_cols(L_1min, kRowCols);
  FeatureRead::DayColumns dc, rc;
  double mret = kNaN;

  explicit Bar(const FeatureLib &l) : lib(l), rd(l), sub(asset_axis().size(), ~0u) {
    for (size_t s = 0; s < lib.axis.size(); ++s)
      sub[lib.axis.global(s)] = static_cast<uint32_t>(s);
    for (const size_t f : bar_cols(L_1day, kLimCols))
      day_f.push_back(f);
    dc.preallocate(lib.axis.size(), L_1day, day_f.size());
    rc.preallocate(lib.axis.size(), L_1min, row_f.size());
  }
  float at(const FeatureRead::DayColumns &c, size_t t, size_t i, uint32_t a) const { return static_cast<float>(c.get(t, i, a)); }
  // D 与前一交易日都落了盘 → 读入; 否则 false
  bool load(Ymd d) {
    const auto it = std::lower_bound(lib.dates.begin(), lib.dates.end(), d);
    if (it == lib.dates.end() || *it != d || it == lib.dates.begin() || !rd.has_date(d) || !rd.has_date(it[-1]))
      return false;
    rd.load_day_columns(it[-1], day_f, dc);
    rd.load_day_columns(d, row_f, rc);
    mret = market(std::span<const Ymd>(&d, 1))[0];
    return true;
  }
};

// ---------------------------------------------------------------- 观测

struct Obs {
  float in[kInputs];
  float h;         // 半价差 (比例)
  float y[kForms]; // 各式的目标: 0 = 价差跳数 − 1, form(s, k) = 走簿 e
  int16_t year;
  Inputs inputs() const {
    Inputs o;
    for (int j = 0; j < kInputs; ++j)
      o[j] = in[j];
    return o;
  }
};

// 一条样本 → 观测; 不合 (单边 / 不在库轴 / 输入不可用) → 无
std::optional<Obs> obs_of(const Record &r, const Bar &b) {
  const uint32_t a = r.asset < b.sub.size() ? b.sub[r.asset] : ~0u;
  if (r.flags != (kHasBid | kHasAsk) || !(r.mid > 0) || a == ~0u)
    return std::nullopt;
  const double mid = r.mid, n_tick = std::rint((r.ask1 - r.bid1) / kTick), h = (r.ask1 - r.bid1) / (2.0 * mid);
  const size_t s = sec_of(r.clock), t = row_at(s);
  float dy[kDayN], rw[kRowN];
  for (size_t i = 0; i < kDayN; ++i)
    dy[i] = b.at(b.dc, 0, i, a);
  for (size_t i = 0; i < kRowN; ++i)
    rw[i] = b.at(b.rc, t, i, a);
  Inputs in{};
  double pre = 0;
  if (!(n_tick >= 1) || !day_of(dy, b.mret, in, pre) || !row_of(rw, pre, s, in))
    return std::nullopt;
  Obs o;
  for (int j = 0; j < kInputs; ++j)
    o.in[j] = static_cast<float>(in[j]);
  o.h = static_cast<float>(h), o.y[0] = static_cast<float>(n_tick - 1), o.year = static_cast<int16_t>(r.date / 10000);
  for (int s = 0; s < kSides; ++s) {
    const double lim = b.at(b.dc, 0, kDayN + static_cast<size_t>(s), a);
    for (int k = 0; k < kAmts; ++k) {
      const double Q = kWan[k] * 1e4, v = r.vwap[s][k], left = r.left[s][k];
      const double sh = (v > 0 ? (Q - left) / v : 0.0) + (left > 0 ? left / lim : 0.0), avg = Q / sh;
      const double c = s == kBuy ? avg / mid - 1.0 : 1.0 - avg / mid;
      if (!std::isfinite(c))
        return std::nullopt;
      o.y[form(s, k)] = static_cast<float>(std::clamp(c - h, 0.0, kCap));
    }
  }
  return o;
}

// ---------------------------------------------------------------- PPML

using Vec = std::array<double, kExpos>;

// (H + ridge) x = g, H 对称正定 (Cholesky)
Vec solve(std::array<Vec, kExpos> H, Vec g) {
  double tr = 0;
  for (int i = 0; i < kExpos; ++i)
    tr += H[i][i];
  for (int i = 0; i < kExpos; ++i)
    H[i][i] += 1e-10 * tr / static_cast<double>(kExpos);
  for (int j = 0; j < kExpos; ++j) {
    for (int k = 0; k < j; ++k)
      H[j][j] -= H[j][k] * H[j][k];
    assert(H[j][j] > 0 && "PPML: Hessian 非正定");
    H[j][j] = std::sqrt(H[j][j]);
    for (int i = j + 1; i < kExpos; ++i) {
      for (int k = 0; k < j; ++k)
        H[i][j] -= H[i][k] * H[j][k];
      H[i][j] /= H[j][j];
    }
  }
  for (int i = 0; i < kExpos; ++i) {
    for (int k = 0; k < i; ++k)
      g[i] -= H[i][k] * g[k];
    g[i] /= H[i][i];
  }
  for (int i = kExpos - 1; i >= 0; --i) {
    for (int k = i + 1; k < kExpos; ++k)
      g[i] -= H[k][i] * g[k];
    g[i] /= H[i][i];
  }
  return g;
}

// E[y] = exp(B·θ) 的泊松伪极大似然 (Newton, 泊松下 Fisher 信息即 Hessian); B 行主序 n × kExpos, 首列常数, 初值置 ln ȳ
Vec ppml(const std::vector<double> &B, const std::vector<double> &y) {
  const std::size_t n = y.size();
  Vec th{};
  double ybar = 0;
  for (const double v : y)
    ybar += v;
  th[0] = std::log(std::max(ybar / static_cast<double>(n), 1e-12));
  for (int it = 0; it < 60; ++it) {
    std::array<Vec, kExpos> H{};
    Vec g{};
    for (std::size_t i = 0; i < n; ++i) {
      const double *x = B.data() + i * kExpos;
      double z = 0;
      for (int j = 0; j < kExpos; ++j)
        z += x[j] * th[j];
      const double mu = std::exp(std::clamp(z, -50.0, 30.0)), r = y[i] - mu;
      for (int j = 0; j < kExpos; ++j) {
        g[j] += r * x[j];
        const double w = mu * x[j];
        for (int k = 0; k <= j; ++k)
          H[j][k] += w * x[k];
      }
    }
    for (int j = 0; j < kExpos; ++j)
      for (int k = j + 1; k < kExpos; ++k)
        H[j][k] = H[k][j];
    const Vec step = solve(H, g);
    double m = 0;
    for (const double s : step)
      m = std::max(m, std::abs(s));
    for (int j = 0; j < kExpos; ++j)
      th[j] += step[j] * std::min(1.0, 2.0 / std::max(m, 1e-300));
    if (m < 1e-8)
      break;
  }
  return th;
}

// 观测 obs[idx] 上拟合各式 (一式一任务)
void fit(Model &m, const std::vector<Obs> &obs, std::span<const uint32_t> idx, misc::exec::ForkJoin &ex) {
  std::vector<double> B(idx.size() * kExpos);
  for (std::size_t i = 0; i < idx.size(); ++i) {
    const Expos x = m.x(obs[idx[i]].inputs());
    std::copy(x.begin(), x.end(), B.begin() + static_cast<std::ptrdiff_t>(i * kExpos));
  }
  ex.tasks(kForms, [&](int f, int) {
    std::vector<double> y(idx.size());
    for (std::size_t i = 0; i < idx.size(); ++i)
      y[i] = obs[idx[i]].y[f];
    const Vec th = ppml(B, y);
    std::copy(th.begin(), th.end(), m.coef[f]);
  });
}

// 至多 n 个下标 (定种子抽, 升序)
std::vector<uint32_t> pick(std::vector<uint32_t> idx, std::size_t n) {
  if (idx.size() > n) {
    std::shuffle(idx.begin(), idx.end(), std::mt19937_64(kSeed));
    idx.resize(n);
    std::sort(idx.begin(), idx.end());
  }
  return idx;
}

double quantile(std::vector<double> v, double q) {
  assert(!v.empty());
  const auto at = v.begin() + static_cast<std::ptrdiff_t>(q * static_cast<double>(v.size() - 1));
  std::nth_element(v.begin(), at, v.end());
  return *at;
}

// (日, 资产, 时刻) → [0, 1) 哈希
double unit_hash(const Record &r) {
  uint64_t z = (static_cast<uint64_t>(r.date) << 32 | r.asset) * 0x9E3779B97F4A7C15ull + static_cast<uint64_t>(r.clock);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
  return static_cast<double>((z ^ (z >> 31)) >> 11) * 0x1.0p-53;
}

// 全部观测上的实测关系 (可视化): 各输入按分布格分箱的实测 / 模型 (逐条预测) 成本均值; 各金额档的实测 / 模型均值 + 分位
void relations(Model &m, const std::vector<Obs> &obs) {
  constexpr std::size_t kSK = kSides * kAmts;
  std::vector<float> pred(obs.size() * kSK); // [观测][侧 · 金额档] 模型预测
  double n[kInputs][kHistBins] = {}, act[kInputs][kSides][kAmts][kHistBins] = {}, fit[kInputs][kSides][kAmts][kHistBins] = {};
  double edge[kInputs][kHistBins + 1];
  for (int j = 0; j < kInputs; ++j)
    for (int b = 0; b <= kHistBins; ++b)
      edge[j][b] = hist_edge(m.q[j], j, b);
  for (std::size_t i = 0; i < obs.size(); ++i) {
    const Obs &o = obs[i];
    const Curve c = m.curve(o.inputs());
    double y[kSides][kAmts];
    for (int s = 0; s < kSides; ++s)
      for (int k = 0; k < kAmts; ++k) {
        y[s][k] = o.h + o.y[form(s, k)];
        m.amt_act[s][k] += y[s][k], m.amt_fit[s][k] += c.c[s][k];
        pred[i * kSK + static_cast<std::size_t>(s * kAmts + k)] = static_cast<float>(c.c[s][k]);
      }
    for (int j = 0; j < kInputs; ++j) {
      const double x = o.in[j];
      if (!(x >= edge[j][0] && x <= edge[j][kHistBins]))
        continue;
      const int b = std::min<int>(kHistBins - 1, static_cast<int>(std::upper_bound(edge[j], edge[j] + kHistBins + 1, x) - edge[j]) - 1);
      ++n[j][b];
      for (int s = 0; s < kSides; ++s)
        for (int k = 0; k < kAmts; ++k)
          act[j][s][k][b] += y[s][k], fit[j][s][k][b] += c.c[s][k];
    }
  }
  const double N = static_cast<double>(obs.size());
  for (int s = 0; s < kSides; ++s)
    for (int k = 0; k < kAmts; ++k)
      m.amt_act[s][k] /= N, m.amt_fit[s][k] /= N;
  for (int j = 0; j < kInputs; ++j)
    for (int s = 0; s < kSides; ++s)
      for (int k = 0; k < kAmts; ++k)
        for (int b = 0; b < kHistBins; ++b) {
          m.rel[j].act[s][k][b] = n[j][b] > 0 ? act[j][s][k][b] / n[j][b] : NAN;
          m.rel[j].fit[s][k][b] = n[j][b] > 0 ? fit[j][s][k][b] / n[j][b] : NAN;
        }
  std::vector<double> v(obs.size());
  const auto quantiles = [&](double (&out)[kNQ], const auto &val) {
    for (std::size_t i = 0; i < obs.size(); ++i)
      v[i] = val(i);
    std::ranges::sort(v);
    for (int q = 0; q < kNQ; ++q)
      out[q] = v[static_cast<std::size_t>(kQs[q] * static_cast<double>(v.size() - 1))];
  };
  for (int s = 0; s < kSides; ++s)
    for (int k = 0; k < kAmts; ++k) {
      quantiles(m.amt_q[s][k], [&](std::size_t i) { return static_cast<double>(obs[i].h) + obs[i].y[form(s, k)]; });
      quantiles(m.amt_fq[s][k], [&](std::size_t i) { return static_cast<double>(pred[i * kSK + static_cast<std::size_t>(s * kAmts + k)]); });
    }
}

} // namespace

std::optional<Model> train(Progress &p, const std::atomic<bool> &cancel) {
  const std::vector<Ymd> days = sample_days();
  assert(!days.empty() && "本地没有逐笔日文件");
  drop_stale(days);
  const FeatureLib lib = load_lib(kAllBar);
  assert(lib.ready() && "all.bar 特征库未建 (先 Beta → Compute)");
  Bar bar(lib);
  p.begin(Phase::Loading, days.size());

  // 样本日 → 观测 (留 kKeep 条)
  const double keep = std::min(1.0, static_cast<double>(kKeep) / static_cast<double>(days.size() * kPerDay));
  Sampler sampler;
  std::vector<Obs> obs;
  Model m;
  for (const Ymd d : days) {
    if (cancel.load(std::memory_order_relaxed))
      return std::nullopt;
    const std::vector<Record> recs = sampler.day(d);
    if (bar.load(d)) {
      const std::size_t n0 = obs.size();
      for (const Record &r : recs)
        if (unit_hash(r) < keep)
          if (const std::optional<Obs> o = obs_of(r, bar))
            obs.push_back(*o);
      if (obs.size() > n0) {
        m.sample.first = m.sample.first ? m.sample.first : d, m.sample.last = d;
        ++m.sample.days;
      }
    }
    p.publish(1);
  }
  assert(!obs.empty() && "样本日都不在 all.bar 库的落盘日里");
  m.sample.rows = obs.size();

  // 变换: 连续暴露的缩尾界 (0.1% / 99.9%) + lp 中位; 输入分位
  {
    std::vector<Expos> raws(obs.size());
    for (std::size_t i = 0; i < obs.size(); ++i)
      raws[i] = raw(obs[i].inputs());
    std::vector<double> v(obs.size());
    for (int j = 0; j < kExpos; ++j)
      if (kWinsor[j]) {
        for (std::size_t i = 0; i < obs.size(); ++i)
          v[i] = raws[i][j];
        m.lo[j] = quantile(v, 0.001), m.hi[j] = quantile(v, 0.999);
      }
    for (std::size_t i = 0; i < obs.size(); ++i)
      v[i] = std::clamp(raws[i][kLp], m.lo[kLp], m.hi[kLp]);
    m.lp_center = quantile(v, 0.5);
    for (int j = 0; j < kInputs; ++j) {
      std::vector<double> w;
      for (const Obs &o : obs)
        if (std::isfinite(o.in[j]))
          w.push_back(o.in[j]);
      for (int q = 0; q < kNQ; ++q)
        m.q[j][q] = quantile(w, kQs[q]);
      for (const double v : w)
        m.mean[j] += v / static_cast<double>(w.size());
      double edge[kHistBins + 1];
      for (int b = 0; b <= kHistBins; ++b)
        edge[b] = hist_edge(m.q[j], j, b);
      for (const double v : w)
        if (v >= edge[0] && v <= edge[kHistBins])
          m.hist[j][std::min<int>(kHistBins - 1, static_cast<int>(std::upper_bound(edge, edge + kHistBins + 1, v) - edge) - 1)] += 1.0 / static_cast<double>(w.size());
    }
  }

  misc::exec::ForkJoin ex(misc::exec::fit(kForms));
  p.begin(Phase::Running, 2);
  // 留出最后一年: 之前各年拟合 → 留出年各侧各档 R² / MAE 的均值 (总成本 = h + e)
  const int test = std::ranges::max(obs, {}, &Obs::year).year;
  std::vector<uint32_t> tr, te;
  for (uint32_t i = 0; i < obs.size(); ++i)
    (obs[i].year < test ? tr : te).push_back(i);
  if (!tr.empty()) {
    if (cancel.load(std::memory_order_relaxed))
      return std::nullopt;
    Model a = m;
    fit(a, obs, pick(tr, kFitRows), ex);
    double sse[kSides][kAmts] = {}, sst[kSides][kAmts] = {}, ab[kSides][kAmts] = {}, fx[kSides][kAmts] = {}, mean[kSides][kAmts] = {};
    const auto total = [&](uint32_t i, int s, int k) { return static_cast<double>(obs[i].h) + obs[i].y[form(s, k)]; };
    for (const uint32_t i : te)
      for (int s = 0; s < kSides; ++s)
        for (int k = 0; k < kAmts; ++k)
          mean[s][k] += total(i, s, k);
    for (int s = 0; s < kSides; ++s)
      for (int k = 0; k < kAmts; ++k)
        mean[s][k] /= static_cast<double>(te.size());
    for (const uint32_t i : te) {
      const Curve c = a.curve(obs[i].inputs());
      for (int s = 0; s < kSides; ++s)
        for (int k = 0; k < kAmts; ++k) {
          const double y = total(i, s, k), d = c.c[s][k] - y;
          sse[s][k] += d * d, sst[s][k] += (y - mean[s][k]) * (y - mean[s][k]), ab[s][k] += std::abs(d), fx[s][k] += std::abs(kFixed - y);
        }
    }
    for (int s = 0; s < kSides; ++s)
      for (int k = 0; k < kAmts; ++k) {
        m.test.r2 += (1.0 - sse[s][k] / sst[s][k]) / (kSides * kAmts);
        m.test.mae += ab[s][k] / static_cast<double>(te.size()) / (kSides * kAmts);
        m.test.mae_fixed += fx[s][k] / static_cast<double>(te.size()) / (kSides * kAmts);
      }
    m.test.year = test, m.test.rows = te.size();
  }
  p.publish(1);
  if (cancel.load(std::memory_order_relaxed))
    return std::nullopt;
  std::vector<uint32_t> all(obs.size());
  for (uint32_t i = 0; i < all.size(); ++i)
    all[i] = i;
  fit(m, obs, pick(std::move(all), kFitRows), ex);
  relations(m, obs);
  p.publish(1);
  return m;
}

} // namespace cost
