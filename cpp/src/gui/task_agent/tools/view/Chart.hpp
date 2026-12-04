#pragma once

// view 的例图 (两种模式共用, 只给 tools/view/*.cpp): 一只票一段窗口 → 价 (text::kline) + 下方细线 (一列一字) + 右侧标签; 按键留前几张
//   因子模式: 本会话持有期净多头最优的缓冲本逐票滞回出持仓段, 段长近目标段长 (一年行数 ÷ 该本年换手) 的权重大 ⇄ 特征模式: 在池有值的格均匀抽
//   键 = ln(u) / 权重 (加权无放回抽样 A-Res; 均匀时一块里前 k 大的键按次序统计直接生成), 跨块只留全局键最大的几张, 不排序挑

#include "gui/task_agent/tools/Stream.hpp"

#include "define/Annual.hpp"
#include "factor/Stat/Book.hpp"

#include <random>

namespace GUI::Agent::view {

using namespace look;

inline constexpr int kCharts = 10;         // 例图张数 (因子模式两端各半)
inline constexpr int kChartCols = 36;      // 至多几列 (窗口宽了每列并几行)
inline constexpr int kChartRows = 3;       // 价几行 (每行上下两档)
inline constexpr double kChartTail = 0.02; // 因子模式: 段内秩分位到过两端最极端的这一截才入选
inline constexpr double kChartSigma = 0.5; // 因子模式: ln(段长 / 目标段长) 按此 σ 高斯衰减成权重

// (0, 1) 均匀数: splitmix64 终混, 同一输入恒同一个数 (与线程切分无关)
inline double unit_of(uint64_t x) {
  x += 0x9E3779B97F4A7C15ull;
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBull;
  x ^= x >> 31;
  return (static_cast<double>(x >> 11) + 0.5) / 9007199254740992.0;
}
// 抽样种子 (FNV-1a): 同一组表达式恒抽同一批, 换了式子换一批
inline uint64_t seed_of(std::string_view s) {
  uint64_t h = 0xCBF29CE484222325ull;
  for (const char ch : s)
    h = (h ^ static_cast<uint8_t>(ch)) * 0x100000001B3ull;
  return h;
}
// N 个均匀数里前 k 大的 ln 值 (降序): 次序统计逐个生成, 不必真抽 N 个
inline std::vector<double> top_keys(size_t N, size_t k, std::mt19937_64 &rng) {
  std::uniform_real_distribution<double> U(0.0, 1.0);
  std::vector<double> o;
  double lk = 0.0;
  for (size_t i = 0; i < std::min(N, k); ++i)
    o.push_back(lk += std::log(1.0 - U(rng)) / static_cast<double>(N - i));
  return o;
}

struct Chart {
  double key = 0;                 // 越大越先留
  int end = 0;                    // 因子模式: 0 = G20 / 1 = G1; 特征模式恒 0
  int u = 0;                      // 排序: 锚点行 (全局统计行)
  std::string head;               // 头行 (编号收尾时补在前面)
  std::vector<std::string> lines; // 价 + 细线 (带右侧标签)
};
// 留键最大的 cap 张 (降序)
struct Picks {
  size_t cap = 0;
  std::vector<Chart> v;
  bool want(double key) const { return v.size() < cap || key > v.back().key; }
  void put(Chart c) {
    assert(want(c.key));
    v.insert(std::upper_bound(v.begin(), v.end(), c.key, [](double k, const Chart &x) { return k > x.key; }), std::move(c));
    if (v.size() > cap)
      v.pop_back();
  }
  std::vector<Chart> by_time() const {
    std::vector<Chart> o = v;
    std::ranges::sort(o, {}, &Chart::u);
    return o;
  }
};

// 窗口: 块内行 [t0, t1) 的池轴列 a; 每列 bin 行 (列数 ≤ kChartCols)
struct Win {
  int a = 0, t0 = 0, t1 = 0, bin = 1;
  Win(int a_, int t0_, int t1_) : a(a_), t0(t0_), t1(t1_), bin((t1_ - t0_ + kChartCols - 1) / kChartCols) { assert(t0 < t1); }
  // 各列: 末行 (how 0) / 有限值之和 (1) / 有限值均值 (2); 列内没有有限值 = NaN
  template <class F>
  std::vector<double> fold(F &&f, int how) const {
    std::vector<double> o;
    for (int c0 = t0; c0 < t1; c0 += bin) {
      double s = 0.0, last = kNaN;
      int n = 0;
      for (int t = c0; t < std::min(t1, c0 + bin); ++t)
        if (const double x = f(t); std::isfinite(x))
          s += x, ++n, last = x;
      o.push_back(how == 0 ? last : !n     ? kNaN
                                : how == 1 ? s
                                           : s / n);
    }
    return o;
  }
  // 各列过半的行 on 为真记 mark, 否则空格
  template <class F>
  std::string marks(F &&on, char mark) const {
    std::string o;
    for (int c0 = t0; c0 < t1; c0 += bin) {
      int k = 0;
      const int c1 = std::min(t1, c0 + bin);
      for (int t = c0; t < c1; ++t)
        k += on(t) ? 1 : 0;
      o += 2 * k > c1 - c0 ? mark : ' ';
    }
    return o;
  }
};

// 图的各行: 字 + 右侧标签 (标签空的行去尾空格)
struct Lines {
  std::vector<std::string> g, lab;
  void add(std::string glyphs, std::string label = {}) { g.push_back(std::move(glyphs)), lab.push_back(std::move(label)); }
  std::vector<std::string> done() const {
    std::vector<std::string> o;
    for (size_t i = 0; i < g.size(); ++i) {
      std::string s = lab[i].empty() ? g[i] : g[i] + "  " + lab[i];
      s.erase(s.find_last_not_of(' ') + 1);
      o.push_back(std::move(s));
    }
    return o;
  }
};

// 有限值的秩分位 [0, 1] (并列取均秩; 非有限值照留 NaN)
inline std::vector<double> rank01(const std::vector<double> &v) {
  std::vector<double> xs, o(v.size(), kNaN), r;
  std::vector<size_t> ix;
  for (size_t i = 0; i < v.size(); ++i)
    if (std::isfinite(v[i]))
      xs.push_back(v[i]), ix.push_back(i);
  RankScratch rs;
  rs.rank_into(xs, r);
  for (size_t i = 0; i < ix.size(); ++i)
    o[ix[i]] = xs.size() > 1 ? r[i] / static_cast<double>(xs.size() - 1) : 0.5;
  return o;
}

// 窗口内后复权收盘 (首行 = 1): 日首行对昨收, 日内对上一个有价的行; 缺价的行持平
inline std::vector<double> path_of(const Px &px, const Win &w) {
  std::vector<double> p;
  double x = 1.0, ref = kNaN;
  for (int t = w.t0; t < w.t1; ++t) {
    const double c = px(Close, t, w.a), pc = px(PreClose, t, w.a);
    if (t % px.seg == 0 && pc > 0.0)
      ref = pc;
    if (t > w.t0 && c > 0.0 && ref > 0.0)
      x *= c / ref;
    if (c > 0.0)
      ref = c;
    p.push_back(x);
  }
  return p;
}
// 价 kChartRows 行 (列末价按窗口内的秩) + 右侧区间 (相对 ref 行); 返回逐行价 (path_of)
inline std::vector<double> add_price(Lines &L, const Px &px, const Win &w, int ref) {
  const std::vector<double> p = path_of(px, w), c = w.fold([&](int t) { return p[static_cast<size_t>(t - w.t0)]; }, 0);
  const double base = p[static_cast<size_t>(ref - w.t0)];
  const auto [lo, hi] = text::range(c);
  const std::vector<std::string> k = text::kline(c, kChartRows);
  L.add(k[0], "价 " + text::chg1(lo / base - 1.0) + " ~ " + text::chg1(hi / base - 1.0));
  for (size_t i = 1; i < k.size(); ++i)
    L.add(k[i]);
  return p;
}
inline void add_amount(Lines &L, const Px &px, const Win &w) {
  const std::vector<double> v = w.fold([&](int t) { return px(Amount, t, w.a); }, 1);
  const auto [lo, hi] = text::range(v);
  L.add(text::bars_in(rank01(v), 0.0, 1.0), lo <= hi ? "成交额 (秩) " + text::thou(lo / 1e4) + " ~ " + text::thou(hi / 1e4) + " 万" : std::string("成交额 — (窗口内无成交)"));
}
inline void add_expr(Lines &L, const std::string &tag, const factor::check::Plane &pl, const Win &w, int A) {
  const std::vector<double> v = w.fold([&](int t) { const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(w.a); return pl.m[k] ? static_cast<double>(pl.v[k]) : kNaN; }, 2);
  const auto [lo, hi] = text::range(v);
  L.add(text::bars(v, v.size()), lo <= hi ? tag + " " + text::num(lo) + " ~ " + text::num(hi) : tag + " — (窗口内无值)");
}
// 口径里的价一条 (两种模式同一写法; ref = 右侧区间的基准行)
inline std::string price_rule(const char *ref) {
  return "价 " + std::to_string(kChartRows) + " 行: 后复权收盘按窗口内的秩分 " + std::to_string(2 * kChartRows) + " 档, ▀ / ▄ = 格的上 / 下半, █ = 上下都占, 每列连到上一列; 涨跌幅度看右侧区间 (相对" + ref +
         "收盘)";
}
// 头行的时点: 日期 (日内层另写行末时刻)
inline std::string when_of(const ChunkView &cv, const ViewEnv &env, int u) {
  const int seg = cv.blk.s.g.S;
  assert(u >= 0 && static_cast<size_t>(u / seg) < cv.dates.size());
  return misc::dash(cv.dates[static_cast<size_t>(u / seg)]) + (seg > 1 ? " " + env.ctx->clock[static_cast<size_t>(u % seg)] : std::string());
}

// 因子模式的持仓口径: 一本缓冲本 (持仓率 M · 缓冲 N) 逐票逐行滞回 (不计满仓与封板) — 秩 ≥ 入场线开, 跌破留仓线平; G1 端按反秩镜像
struct HoldBook {
  int enter = 0, keep = 0; // r16 入场线 / 留仓线 (与 Stat 调仓缓冲同一式)
  double target = 1.0;     // 目标段长 (行) = 一年行数 ÷ 年换手
  int cap = 1;             // 段长上限 (行): 2 × 目标, 封顶日内层 5 日 / 日层 60 日 (前后带按它定)
  HoldBook(int r, int n, double turn, int seg) : enter(st::rank_thr(1.0 - st::kBufRatios[r])), keep(st::buf_keep(st::kBufRatios[r], n)) {
    const int most = seg > 1 ? 5 * seg : 60;
    target = turn > 0.0 ? static_cast<double>(kDaysPerYear) * seg / turn : most;
    cap = std::clamp(static_cast<int>(std::lround(2.0 * target)), 1, most);
  }
  static int pad(int n) { return std::max(n, (kChartCols - n) / 2); } // 窗口在持仓段两侧各留的行 (段短时补到不超 kChartCols 行, 一行一列; 段长 n ≤ cap 时至多 front)
  int front() const { return std::max(cap, pad(1)); }                     // 段首前要的行
  int back() const { return cap + 1 + front(); }                          // 段首后要的行
  double weight(int n) const {
    const double z = std::log(n / target) / kChartSigma;
    return std::exp(-0.5 * z * z);
  }
  static int side(uint16_t r, int end) { return r == st::kRankNone ? -1 : end == 0 ? r
                                                                                   : st::kRankMax - r; }
  // 一只票沿块内行 [0, T) 的持仓段 f(s, e, peak): 行 [s, e] 秩在线上 (持有 = 行 s + 1 … e + 1, 按上一行的秩), peak = 段内最强的 (反) 秩; 到块末仍在线上的段不完整, 不交
  template <class F>
  void segs(const uint16_t *rx, int T, int A, int a, int end, F &&f) const {
    int s = -1, peak = 0;
    for (int t = 0; t < T; ++t) {
      const int x = side(rx[static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a)], end);
      if (s >= 0 && x < keep)
        f(s, t - 1, peak), s = -1;
      else if (s >= 0)
        peak = std::max(peak, x);
      else if (x >= enter)
        s = t, peak = x;
    }
  }
  // 逐行是否在线上 (与 segs 同一滞回; 行 t 收盘持有 = in[t])
  std::vector<uint8_t> states(const uint16_t *rx, int T, int A, int a, int end) const {
    std::vector<uint8_t> in(static_cast<size_t>(T), 0);
    bool on = false;
    for (int t = 0; t < T; ++t) {
      const int x = side(rx[static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a)], end);
      in[static_cast<size_t>(t)] = on = on ? x >= keep : x >= enter;
    }
    return in;
  }
};

} // namespace GUI::Agent::view
