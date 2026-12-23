#pragma once

// 估值史滚动分位 (全仓唯一一份): 特征 fund::Panel 估值史 (<口>_pct5y / <口>_lo_curv) ⇄ Market VAL / MARGIN 页 band 与当日分位 ⇄ CTA PB band 同一个核
//   窗 = (日 − N 自然年, 日] 内的可算点 (键有限); 点 u 在日 t 的权 = 1 − exp(−kK · s / T): s = u 距窗起点的日历天,
//   窗起点 = max(N 年前, 首个可算日), 窗跨度 T = 日 − 窗起点 (史不足 N 年 → 按实际史长缩放): 窗内前 ~3/4 ≈ 等权, 窗尾快速降到 0 (出窗时权已 ≈ 0, 分位不跳);
//   首个可算日起史满 kReady 年才出
//   查询 (键序 = (键, 日)): 总权 w / 键 ≤ m 的权 le / 键 < m 的权 lt / 窗内点数 n / 键 < m 的点数 n_lt / 键序累计权首个 ≥ q · w 的点 at (加权 q 分位)
//   档表 kBandQs: VAL / MARGIN 的 band 各档 = 键序加权分位; 首档 = 特征估值史的最低档线
//   推进 to(t) 只许升序 (可跳日); 两段:
//     扩张期 (窗起点 = 首个可算日: T 逐日变, 窗内点只进不出): 有序窗 (二分插入) + 当日 q = exp(−kK / T) 的幂表 → 键序累计权, 查询 O(log 窗长)
//     满窗期 (T = N 年日历天, 只随闰日变): q^s = q^(点距锚) · q^(锚距窗起点) 可分离 ⇒ 窗内点按键序排名进树状数组 (个数 | q^(点距锚)), 查询 O(log 史长);
//       T 变或锚距今超 T / 4 → 以当日为锚重建 (q 的幂恒在 [e^−kK, e^kK])
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <optional>
#include <span>
#include <vector>

namespace rule::valroll {

inline constexpr double kK = 10.0; // 窗尾降权速率
inline constexpr int kReady = 1;   // 最短史 (自然年)
inline constexpr int kBandQ = 7;
inline constexpr double kBandQs[kBandQ] = {0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95};

// 自然年平移: 窗 = (years_before(日, N), 日]
constexpr base::Ymd years_before(base::Ymd day, int years) { return day - years * 10000; }
inline int days_of(base::Ymd d) { return static_cast<int>(base::to_days(d).time_since_epoch().count()); }

// 日轴 (升序) × 窗长 N 年: 各日的日历天 / 窗内首日 / N 年前的日历天; 同一日轴同一窗长的各序列共用一份
struct Axis {
  std::span<const base::Ymd> dates;
  int years;
  std::vector<int> dd, lo, d0; // [D] 日历天 / 窗内首日 (#{≤ N 年前}) / N 年前的日历天
  Axis(std::span<const base::Ymd> ds, int n) : dates(ds), years(n), dd(ds.size()), lo(ds.size()), d0(ds.size()) {
    assert(n >= kReady);
    for (std::size_t d = 0; d < ds.size(); ++d) {
      const base::Ymd b = years_before(ds[d], n);
      dd[d] = days_of(ds[d]);
      lo[d] = static_cast<int>(base::upper(ds, b));
      d0[d] = days_of(b);
    }
  }
  int size() const { return static_cast<int>(dates.size()); }
  bool ready(int first, int t) const { return dates[static_cast<size_t>(first)] <= years_before(dates[static_cast<size_t>(t)], kReady); }
  int start(int first, int t) const { return std::max(d0[static_cast<size_t>(t)], dd[static_cast<size_t>(first)]); }
};

// 只问一天的含并列分位: 直接按日累加, 无需给整条历史排名。key(t) 须有效。
template <class Key>
std::optional<double> percentile(const Axis &ax, int t, const Key &key) {
  assert(t >= 0 && t < ax.size());
  const float last = key(t);
  assert(std::isfinite(last));
  int first = 0;
  while (first < t && !std::isfinite(key(first)))
    ++first;
  if (!ax.ready(first, t))
    return std::nullopt;
  const int start = ax.start(first, t);
  const double scale = -kK / (ax.dd[static_cast<size_t>(t)] - start);
  double total = 0, le = 0;
  for (int i = std::max(first, ax.lo[static_cast<size_t>(t)]); i <= t; ++i) {
    const float x = key(i);
    if (!std::isfinite(x))
      continue;
    const double w = 1.0 - std::exp(scale * (ax.dd[static_cast<size_t>(i)] - start));
    total += w;
    if (x <= last)
      le += w;
  }
  assert(total > 0);
  return le / total;
}

// 一条序列的滚动窗 (缓冲跨序列复用: reset 换序列)
class Roll {
public:
  explicit Roll(const Axis &ax) : ax_(ax), rank_(z(ax.size())), fv_(z(ax.size())) {}

  // 换序列: key [D] (非有限 = 不可算)
  void reset(const float *key) {
    k_ = key;
    ord_.clear();
    for (int u = 0; u < ax_.size(); ++u)
      if (ok(u))
        ord_.push_back(u);
    first_ = ord_.empty() ? -1 : ord_[0];
    std::sort(ord_.begin(), ord_.end(), [&](int i, int j) { return k_[i] < k_[j] || (k_[i] == k_[j] && i < j); });
    N_ = static_cast<int>(ord_.size());
    skey_.resize(z(N_));
    for (int r = 0; r < N_; ++r) {
      rank_[z(ord_[z(r)])] = r;
      skey_[z(r)] = k_[ord_[z(r)]];
    }
    fc_.assign(z(N_) + 1, 0);
    ff_.assign(z(N_) + 1, 0.0);
    top_ = N_ > 0 ? static_cast<int>(std::bit_floor(static_cast<unsigned>(N_))) : 0;
    win_.clear();
    t_ = -1, t0_ = 0, n_ = 0, fen_ = false;
  }

  bool ok(int u) const { return std::isfinite(k_[u]); }

  // 推进到日 t (升序, 可跳日); true = 可出 (窗非空 ∧ 史满 kReady 年), 之后各查询都对日 t
  bool to(int t) {
    assert(t > t_ && t < ax_.size());
    if (first_ < 0 || first_ > t) {
      t_ = t;
      return false;
    }
    const int dt = ax_.dd[z(t)], df = ax_.dd[z(first_)];
    ramp_ = ax_.d0[z(t)] < df;
    T_ = dt - ax_.start(first_, t);
    const bool keep = fen_ && !ramp_ && T_ == fen_T_ && dt - ref_ <= T_ / 4;
    for (int u = t_ + 1; u <= t; ++u)
      if (ok(u)) {
        ++n_;
        if (ramp_) {
          const Pt p{k_[u], ax_.dd[z(u)] - df, u};
          win_.insert(std::upper_bound(win_.begin(), win_.end(), p, [](const Pt &a, const Pt &b) { return a.k < b.k; }), p);
        } else if (keep) {
          fv_[z(u)] = std::exp(-kK * (ax_.dd[z(u)] - ref_) / T_);
          fen_add(u, 1);
        }
      }
    for (; t0_ < ax_.lo[z(t)]; ++t0_)
      if (ok(t0_)) {
        assert(!ramp_ && "扩张期窗内点只进不出");
        --n_;
        if (keep)
          fen_add(t0_, -1);
      }
    fen_ = keep;
    t_ = t;
    if (n_ == 0 || !ax_.ready(first_, t))
      return false;
    assert(T_ > 0);
    if (ramp_)
      ramp_cw();
    else
      fen_at(t);
    return true;
  }

  double w() const { return W_; }
  int n() const { return n_; }
  double le(float m) const {
    return ramp_ ? ramp_w(std::upper_bound(win_.begin(), win_.end(), m, [](float x, const Pt &p) { return x < p.k; }) - win_.begin()) : fen_w(upper(m));
  }
  double lt(float m) const {
    return ramp_ ? ramp_w(std::lower_bound(win_.begin(), win_.end(), m, [](const Pt &p, float x) { return p.k < x; }) - win_.begin()) : fen_w(lower(m));
  }
  int n_lt(float m) const {
    if (ramp_)
      return static_cast<int>(std::lower_bound(win_.begin(), win_.end(), m, [](const Pt &p, float x) { return p.k < x; }) - win_.begin());
    int c;
    double f;
    fen_sum(lower(m), c, f);
    return c;
  }
  // 键序累计权首个 ≥ q · w 的点 (日下标; 浮点余量落空 → 末点)
  int at(double q) const {
    if (ramp_)
      return win_[std::min(z(std::lower_bound(cw_.begin(), cw_.end(), q * W_) - cw_.begin()), win_.size() - 1)].u;
    int pos = 0, c_lo = 0; // 前缀权重 < 阈的最长排名前缀 (含 c_lo 个窗内点) → 窗内第 c_lo + 1 点
    double rem = q * W_;
    for (int step = top_; step > 0; step >>= 1)
      if (pos + step <= N_) {
        const double w = fc_[z(pos + step)] - E_ * ff_[z(pos + step)];
        if (w < rem)
          pos += step, rem -= w, c_lo += fc_[z(pos)];
      }
    int need = std::min(c_lo + 1, n_), i = 0;
    for (int step = top_; step > 0; step >>= 1)
      if (i + step <= N_ && fc_[z(i + step)] < need)
        i += step, need -= fc_[z(i)];
    assert(i < N_);
    return ord_[z(i)];
  }

private:
  struct Pt {
    float k; // 键
    int s;   // 距首个可算日的日历天
    int u;   // 日下标
  };
  static std::size_t z(auto i) { return static_cast<std::size_t>(i); }

  int upper(float m) const { return static_cast<int>(std::upper_bound(skey_.begin(), skey_.end(), m) - skey_.begin()); }
  int lower(float m) const { return static_cast<int>(std::lower_bound(skey_.begin(), skey_.end(), m) - skey_.begin()); }
  double ramp_w(std::ptrdiff_t i) const { return i > 0 ? cw_[z(i - 1)] : 0.0; }
  double fen_w(int r) const {
    int c;
    double f;
    fen_sum(r, c, f);
    return c - E_ * f;
  }
  void fen_add(int u, int c) { // c = +1 进窗 / −1 出窗
    for (int i = rank_[z(u)] + 1; i <= N_; i += i & -i)
      fc_[z(i)] += c, ff_[z(i)] += c * fv_[z(u)];
  }
  void fen_sum(int r, int &c, double &f) const { // 排名前 r 位里的窗内点: 个数 / Σ q^(点距锚)
    c = 0, f = 0.0;
    for (int i = r; i > 0; i -= i & -i)
      c += fc_[z(i)], f += ff_[z(i)];
  }
  // 扩张期: 当日 q 的幂表 → 有序窗的键序累计权
  void ramp_cw() {
    const double q = std::exp(-kK / T_);
    pw_.resize(z(T_) + 1);
    pw_[0] = 1.0;
    for (int i = 1; i <= std::min(T_, 3); ++i)
      pw_[z(i)] = pw_[z(i - 1)] * q;
    if (T_ >= 4) {
      const double q4 = pw_[2] * pw_[2];
      for (int i = 4; i <= T_; ++i)
        pw_[z(i)] = pw_[z(i - 4)] * q4;
    }
    cw_.resize(win_.size());
    double c = 0.0;
    for (std::size_t i = 0; i < win_.size(); ++i)
      cw_[i] = c += 1.0 - pw_[z(win_[i].s)];
    W_ = c;
  }
  // 满窗期: 树状数组失效即以日 t 为锚重建; 当日 q^(锚距窗起点) + 总权
  void fen_at(int t) {
    if (!fen_) {
      ref_ = ax_.dd[z(t)], fen_T_ = T_, fen_ = true;
      std::fill(fc_.begin(), fc_.end(), 0);
      std::fill(ff_.begin(), ff_.end(), 0.0);
      for (int u = t0_; u <= t; ++u)
        if (ok(u)) {
          const int i = rank_[z(u)] + 1;
          fc_[z(i)] = 1;
          ff_[z(i)] = fv_[z(u)] = std::exp(-kK * (ax_.dd[z(u)] - ref_) / T_);
        }
      for (int i = 1; i <= N_; ++i)
        if (const int j = i + (i & -i); j <= N_)
          fc_[z(j)] += fc_[z(i)], ff_[z(j)] += ff_[z(i)];
    }
    E_ = std::exp(-kK * (ref_ - ax_.d0[z(t)]) / T_);
    int c;
    double f;
    fen_sum(N_, c, f);
    assert(c == n_);
    W_ = c - E_ * f;
  }

  const Axis &ax_;
  const float *k_ = nullptr;
  int first_ = -1, N_ = 0, top_ = 0;
  std::vector<int> ord_, rank_; // 可算点按 (键, 日) 排名 → 日 / 日 → 排名
  std::vector<float> skey_;     // 排名上的键
  // 推进态: 已入窗 [0, t_] / 未出窗的首日 / 窗内点数 / 本日段与窗跨度
  int t_ = -1, t0_ = 0, n_ = 0, T_ = 0;
  bool ramp_ = false;
  double W_ = 0.0;
  // 扩张期: 有序窗 (按键) / 键序累计权 / 当日 q 的幂表
  std::vector<Pt> win_;
  std::vector<double> cw_, pw_;
  // 满窗期: 树状数组 (个数 | q^(点距锚)) / 窗内点的 q^(点距锚) / 有效与否 · 窗跨度 · 锚 (日历天) / 当日 q^(锚距窗起点)
  std::vector<int> fc_;
  std::vector<double> ff_, fv_;
  bool fen_ = false;
  int fen_T_ = 0, ref_ = 0;
  double E_ = 0.0;
};

} // namespace rule::valroll
