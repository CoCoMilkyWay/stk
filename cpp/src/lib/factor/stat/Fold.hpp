// Fold — Stat 的二级 / 三级 (契约 lib/factor/stat/Contract.hpp): 唯一累加单元 Sum → HoldStat + 净值记日 Realize + 派生量
//   【二级 Sum】一份 Row 的可合并和 (行序累加, 两后端逐位同; 逐统计日一份 = 建仓日 Hold::stat_day): 任一日段 = merge / 前缀相减,
//     全期 / 分年 / 滚动窗 / 观察分段同一 finish. 头 Head (GPU 核 lane 0 攒) + 组 group / n_held (lane q 攒组 q). 收益口径在折进时定 (add(r, ret), Row 恒绝对).
//   【净值 Realize】协议表 2【净值】【记日】: 每批资金 1/h̄, 逐行账线 ⇄ 逐日净值;
//     实现行 = 平仓行 Hold::exit (收益, 钱按平仓日) | 建仓行 (成本, 即付). 日净值 LS / 账线 / 选池账 / 净值探针同一份.
//     一期只收一个交易日开的批 (开仓行恒有 平仓日 = 建仓日 + hold_days) ⇒ 按日切线程直落期线无竞争; 按日的线直接平移 (ls_days)
//   【期线】LedgerLines [线][期]; 一组账线 BookLines 逐批收 BookRow = 收益 + 流水, 净 = 毛 − Fee::cost
//   【三级 HoldStat (每 hold)】只用 ok 行 (n) / ok_rac 行 (n_rac); n_all = 攒过的全部行:
//     ric / rac / ls  逐行量沿 t 的矩 (MomAcc → Moments): mean / sd (ddof=1) / ir / pos / skew / kurt; t = ir · √(n / Hold::lap) (重叠折算)
//     每期真实收益 (派生): 不 ok 的行记 0 补满 n_all 行 —— ls_period = Σls / n_all; ann / sharpe = 日净值 LS (Realize) 的复利年化 / Sharpe
//     beta = ls 对 market 的 OLS 斜率; group[k] = Σ group / n_all; mono = Spearman(组号, group[k]); n_trig / end_n 诊断.
//     n < 3 → 标签侧全 0; n_rac < 3 → rac 全 0.
//   Row / HoldStat 全是毛口径; 净多空 / 换手 (账集流水的派生) 在 stat/Book.hpp. 主机 / 设备两用 (Gpu.cuh 引入)
#pragma once

#include "lib/factor/stat/Contract.hpp"
#include "lib/rule/Annual.hpp"
#include "lib/rule/Fee.hpp"

#include <cassert>
#include <cmath>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

namespace factor::stat {

// 一个逐行量 (rIC / rAC / LS 同一份) 的幂和 → Moments; n < 3 → 全 0
struct Moments {
  float mean = 0.f, sd = 0.f, ir = 0.f, t = 0.f, pos = 0.f, skew = 0.f, kurt = 0.f;
};
struct MomAcc {
  int n = 0, npos = 0, nneg = 0;
  double s1 = 0.0, s2 = 0.0, s3 = 0.0, s4 = 0.0;
  HOST_DEV void add(float v) {
    ++n;
    npos += v > 0.f, nneg += v < 0.f;
    const double x = v, x2 = x * x;
    s1 += x, s2 += x2, s3 += x2 * x, s4 += x2 * x2;
  }
  HOST_DEV void merge(const MomAcc &o) {
    n += o.n, npos += o.npos, nneg += o.nneg;
    s1 += o.s1, s2 += o.s2, s3 += o.s3, s4 += o.s4;
  }
  MomAcc operator-(const MomAcc &o) const { return {n - o.n, npos - o.npos, nneg - o.nneg, s1 - o.s1, s2 - o.s2, s3 - o.s3, s4 - o.s4}; }
  // 逐行量取负后的幂和 (奇次变号, 正负计数互换)
  MomAcc negated() const { return {n, nneg, npos, -s1, s2, -s3, s4}; }
  double mean() const { return n ? s1 / n : 0.0; }
  // h = 重叠折算的行数 (Hold::lap; t 值按 n/h)
  Moments finish(int h) const {
    Moments m;
    if (n < 3)
      return m;
    const double nn = n, mu = s1 / nn;
    const double m2 = std::fmax(s2 - nn * mu * mu, 0.0);
    const double m3 = s3 - 3.0 * mu * s2 + 2.0 * nn * mu * mu * mu;
    const double m4 = std::fmax(s4 - 4.0 * mu * s3 + 6.0 * mu * mu * s2 - 3.0 * nn * mu * mu * mu * mu, 0.0);
    const double sd = std::sqrt(m2 / (nn - 1));
    m.mean = static_cast<float>(mu);
    m.sd = static_cast<float>(sd);
    m.pos = static_cast<float>(npos / nn);
    if (sd > 0.0) {
      m.ir = static_cast<float>(mu / sd);
      m.t = static_cast<float>(mu / sd * std::sqrt(nn / h));
      const double v = m2 / nn;
      m.skew = static_cast<float>((m3 / nn) / (v * std::sqrt(v)));
      m.kurt = static_cast<float>((m4 / nn) / (v * v) - 3.0);
    }
    return m;
  }
};

// ---- 三级输出: 每持有期一份 ----
// 口径戳: 字段不变但口径变时 +1, 落盘 stat 与之不符读取即作废 (下次 Run 重算)
inline constexpr int kStatSemver = 3;
struct HoldStat {
  int seg = 0; // 因子所在层的每段行数 (finish 填; 不落文件, 载入时由因子目录的层给): 年化 / 换手折算用
  rule::HoldId hold = rule::kHoldM1;
  int row = -1; // 调仓时刻 (Hold::row; −1 = 每行一批)
  int n = 0, n_rac = 0;
  int n_all = 0, n_trig = 0; // 攒过的全部行 (真实收益的分母) / 触发行 (ok 且两端至少一端非空)
  Moments ric, rac, ls;      // 逐行量 (ric / ls: ok 行; rac: ok_rac 行)
  float beta = 0.f, mono = 0.f;
  float end_n = 0.f;                                                // 平均每触发行一端成员数 (util_of 的分子)
  float cap = 0.f;                                                  // ok 行的平均满仓只数 (契约【持仓口径】; util_of 的分母)
  float ann = 0.f, sharpe = 0.f;                                    // 日净值 LS 的复利年化 / Sharpe (Daily)
  float group[kGroups] = {};                                        // 组每行持仓收益的均值 (Σ / n_all)
  rule::Hold hd() const { return hold_on(hold, geo_of(seg), row); } // 持有期落在因子层上的几何
  static HoldStat sample(const rule::Hold &hd, int n, int rows) {
    return {.seg = hd.g.S, .hold = hd.id, .row = hd.row, .n = n, .n_all = rows};
  }
};

// 固定 20 组的 Spearman: 小于数 − 大于数 = 两倍居中均秩。直接比较, 无须每窗排序与回填。
inline double mono_of(const double (&g)[kGroups]) {
  constexpr int vx = kGroups * (kGroups * kGroups - 1) / 3;
  int cxy = 0, vy = 0;
  for (int i = 0; i < kGroups; ++i) {
    assert(std::isfinite(g[i]));
    int dy = 0;
    for (int j = 0; j < kGroups; ++j)
      dy += (g[j] < g[i]) - (g[j] > g[i]);
    cxy += (2 * i + 1 - kGroups) * dy;
    vy += dy * dy;
  }
  return vy ? cxy / std::sqrt(static_cast<double>(vx) * vy) : 0.0;
}

// ---- 可合并字段的逐字段运算 (Sum 字段表 SUM_HEAD_FIELDS / SUM_BODY_FIELDS 逐项展开; 数组逐元素递归) ----
HOST_DEV inline void acc(int &a, int b) { a += b; }
HOST_DEV inline void acc(double &a, double b) { a += b; }
HOST_DEV inline void acc(MomAcc &a, const MomAcc &b) { a.merge(b); }
template <class T, size_t N>
HOST_DEV inline void acc(T (&a)[N], const T (&b)[N]) {
  for (size_t i = 0; i < N; ++i)
    acc(a[i], b[i]);
}
inline void dif(int &a, int b) { a -= b; }
inline void dif(double &a, double b) { a -= b; }
inline void dif(MomAcc &a, const MomAcc &b) { a = a - b; }
template <class T, size_t N>
inline void dif(T (&a)[N], const T (&b)[N]) {
  for (size_t i = 0; i < N; ++i)
    dif(a[i], b[i]);
}

// ---- 二级 Sum: Row 的可合并和 (唯一累加单元); 字段表一份, merge / 前缀差 / 对拍 (check/Stat.hpp) 逐项展开 ----
#define SUM_HEAD_FIELDS(X) X(rows) X(n_trig) X(ric) X(rac) X(ls) X(smk) X(smk2) X(slm) X(cap) X(tail) X(tail_n)
#define SUM_BODY_FIELDS(X) X(group) X(n_held)
struct Sum {
  struct Head {               // 标量头 (GPU 批核 lane 0 攒)
    int rows = 0, n_trig = 0; // 攒过的全部行 / 触发行
    MomAcc ric, rac, ls;
    double smk = 0.0, smk2 = 0.0, slm = 0.0, cap = 0.0;          // market 幂和 + ls·market 交叉 (beta) / 满仓和
    double tail[kEnds][kTails] = {}, tail_n[kEnds][kTails] = {}; // 两端尾部的持仓收益和 / 真持有只数和
    HOST_DEV void add(const Row &r, Ret ret) {
      ++rows;
      if (r.ok) {
        ric.add(r.ric);
        const float v = static_cast<float>(ls_row(r, ret));
        const double mk = r.market;
        ls.add(v);
        smk += mk, smk2 += mk * mk, slm += static_cast<double>(v) * mk, cap += r.cap;
        n_trig += r.n[end_group(kTop)] + r.n[end_group(kBot)] > 0;
        for (int e = 0; e < kEnds; ++e)
          for (int j = 0; j < kTails; ++j)
            tail[e][j] += static_cast<float>(tail_as(r, e, j, ret)), tail_n[e][j] += r.tail_n[e][j];
      }
      if (r.ok_rac)
        rac.add(r.rac);
    }
    HOST_DEV void merge(const Head &o) {
#define SUM_ACC(f) acc(f, o.f);
      SUM_HEAD_FIELDS(SUM_ACC)
#undef SUM_ACC
    }
  };
  Head h;
  double group[kGroups] = {};  // 组持仓收益和 (ok 行; GPU 批核 lane q 攒组 q)
  double n_held[kGroups] = {}; // 组真持有只数和 (ok 行)

  HOST_DEV void add_group(int k, float g, unsigned c) { group[k] += g, n_held[k] += c; }
  // 行 r 按收益口径 ret 折进 (组 / 尾部 / 多空经 group_as / tail_as / ls_row 改读; GPU 核 lane q 同式取组 q)
  HOST_DEV void add(const Row &r, Ret ret) {
    h.add(r, ret);
    if (r.ok)
      for (int k = 0; k < kGroups; ++k)
        add_group(k, static_cast<float>(group_as(r, k, ret)), r.n[k]);
  }
  HOST_DEV void merge(const Sum &o) {
    h.merge(o.h);
#define SUM_ACC(f) acc(f, o.f);
    SUM_BODY_FIELDS(SUM_ACC)
#undef SUM_ACC
  }
  Sum operator-(const Sum &o) const { // 前缀相减 = 窗
    Sum w = *this;
#define SUM_DIF_H(f) dif(w.h.f, o.h.f);
#define SUM_DIF(f) dif(w.f, o.f);
    SUM_HEAD_FIELDS(SUM_DIF_H)
    SUM_BODY_FIELDS(SUM_DIF)
#undef SUM_DIF_H
#undef SUM_DIF
    return w;
  }
  // 改读反向 (契约【方向 Dir】): rIC / 多空变号, 组倒序, 两端互换
  Sum reversed() const {
    Sum w = *this;
    w.h.ric = h.ric.negated(), w.h.ls = h.ls.negated(), w.h.slm = -h.slm;
    for (int j = 0; j < kTails; ++j)
      std::swap(w.h.tail[kTop][j], w.h.tail[kBot][j]), std::swap(w.h.tail_n[kTop][j], w.h.tail_n[kBot][j]);
    for (int k = 0; k < kGroups; ++k)
      w.group[k] = group[kGroups - 1 - k], w.n_held[k] = n_held[kGroups - 1 - k];
    return w;
  }

  // 读法 (每期量与三级同分母: 组 / 尾部 = Σ / 全部行 (不 ok 行记 0), 只数 = Σ / ok 行; 无 ok 行 = NaN)
  static constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
  int ok() const { return h.ric.n; }
  double group_of(int k) const { return ok() ? group[k] / h.rows : kNaN; }
  double tail_of(int e, int j) const { return h.rows ? h.tail[e][j] / h.rows : kNaN; }
  double held(int k) const { return ok() ? n_held[k] / ok() : kNaN; }
  double tail_held(int e, int j) const { return ok() ? h.tail_n[e][j] / ok() : kNaN; }
  double ls_of() const { return (group_of(end_group(kTop)) - group_of(end_group(kBot))) / 2.0; }
  double mono() const { return ok() ? mono_of(group) : kNaN; }
  double ric_mean() const { return ok() ? h.ric.mean() : kNaN; }
  double ric_t() const { // mean / sd (ddof 1) · √n
    const int n = ok();
    if (n < 2)
      return kNaN;
    const double m = h.ric.s1 / n, v = (h.ric.s2 - n * m * m) / (n - 1);
    return v > 0.0 ? m / std::sqrt(v) * std::sqrt(static_cast<double>(n)) : kNaN;
  }
  double ric_up() const { return ok() ? static_cast<double>(h.ric.npos) / ok() : kNaN; }

  // → 三级 (hd = 持有期落在因子层上的几何, 折算 / 年化; dl = 日净值 LS)
  HoldStat finish(const rule::Hold &hd, const rule::Daily &dl) const {
    const int hr = hd.lap();
    assert(hr >= 1);
    HoldStat s = HoldStat::sample(hd, h.ric.n, h.rows);
    s.n_rac = h.rac.n;
    s.n_trig = h.n_trig;
    s.ric = h.ric.finish(hr);
    s.rac = h.rac.finish(hr);
    s.ls = h.ls.finish(hr);
    if (s.n < 3)
      return s;
    s.ann = static_cast<float>(dl.ann());
    s.sharpe = static_cast<float>(dl.sharpe());
    double g[kGroups];
    for (int k = 0; k < kGroups; ++k)
      g[k] = group[k] / static_cast<double>(s.n_all);
    const double nn = s.n, mmk = h.smk / nn;
    s.cap = static_cast<float>(h.cap / nn);
    const double vmk = std::fmax(h.smk2 - nn * mmk * mmk, 0.0);
    if (vmk > 0.0)
      s.beta = static_cast<float>((h.slm - h.ls.s1 * mmk) / vmk);
    for (int k = 0; k < kGroups; ++k)
      s.group[k] = static_cast<float>(g[k]);
    s.mono = static_cast<float>(mono_of(g));
    const double ne = n_held[end_group(kTop)] + n_held[end_group(kBot)];
    s.end_n = s.n_trig > 0 ? static_cast<float>(ne / (2.0 * s.n_trig)) : 0.f;
    return s;
  }
};
// 一块的写视图。逐日可直接落到全期日段; 逐行只含统计行, 秩含前后带。
struct StatOut {
  Sum *day = nullptr;     // [C][H][D]
  int pitch = 0;          // 相邻持有期的日距, 0 = 本块 D
  Row *rows = nullptr;    // [H][统计行]
  float *ric = nullptr;   // [H][统计行], 无效 = NaN
  uint16_t *rx = nullptr; // [grid.rows(s)][A]
  RankGrid grid;
  HeldCell *held = nullptr; // 宿主行核随 rows 写 [H][统计行][A] 的各行前缀

  bool stats() const { return day || rows || ric; }
  void check([[maybe_unused]] int C, [[maybe_unused]] const Span &s) const {
    assert(C >= 1 && C <= kMaxBatch && stride(s) >= s.days());
    assert(C == 1 ? stats() || rx : day && !rows && !ric && !rx);
    assert(!held || rows);
    assert(grid.first >= 0 && grid.first < grid.step && (grid.step == 1 || (!day && !rows && grid.step == s.g.S)));
  }
  int stride(const Span &s) const { return pitch ? pitch : s.days(); }
  void land(size_t i, const Row &r) const {
    if (rows)
      rows[i] = r;
    if (ric)
      ric[i] = r.ok ? r.ric : std::numeric_limits<float>::quiet_NaN();
  }
};

// ---- 净值记日 (协议表 2【净值】【记日】唯一实现) ----
// 评估期行 u 的收益在平仓行实现, 越过末行的不计; 流水恒在 u 即付。
struct Realize {
  rule::Hold hd;
  double span = 1.0; // h̄
  int T = 0;
  Realize() = default;
  Realize(const rule::Hold &h, int rows) : hd(h), span(hd.span()), T(rows) { assert(T % hd.g.S == 0); }
  int exit(int u) const {
    const int v = hd.exit(u);
    return v < T ? v : -1;
  }
};
// ---- 期线 (钱的唯一载体: 因子组合账 / 篮子账 / 个股账 / Beta 选池账 / 净值探针 / 因子账集流水同一份) ----
// 期收益 / 序列矩阵 [n][P], 线 i 点 p
struct LedgerLines {
  int n = 0, P = 0;
  std::vector<float> v;
  std::shared_ptr<const float> mapped; // 只读发布可借盘上连续列; 写向只用 v
  void reset(int n_, int P_, float fill = 0.f) {
    mapped.reset();
    n = n_, P = P_;
    v.assign(static_cast<size_t>(n) * static_cast<size_t>(P), fill);
  }
  float *at(int i) {
    assert(!mapped);
    return v.data() + static_cast<size_t>(i) * static_cast<size_t>(P);
  }
  const float *at(int i) const { return (mapped ? mapped.get() : v.data()) + static_cast<size_t>(i) * static_cast<size_t>(P); }
};

// 一本一批, 未按资金口径折算
struct BookRow {
  double ret = 0.0;
  rule::TurnFlow flow;
};

// 一组账线 (每本一条): 收益线 ret (平仓行实现) | 流水 TurnFlow 各字段线 flow (lib/rule/Fee.hpp 字段表, 建仓行即付; 没装的字段空 n = 0);
//   净 = 毛 − Fee::cost(该期流水, 口径段) (费率现乘, 唯一一式)
struct BookLines {
  LedgerLines ret;
  LedgerLines flow[rule::kFlowFields];
  void reset(int n, int periods, bool imp) {
    ret.reset(n, periods);
    for (int f = 0; f < rule::kFlowFields; ++f)
      if (f < rule::flow_fields(imp))
        flow[f].reset(n, periods);
      else
        flow[f] = {};
  }
  void add(const Realize &z, int u, std::span<const BookRow> batch) {
    assert(batch.size() == static_cast<size_t>(ret.n) && u >= 0 && u < z.T && ret.P == z.T);
    const int v = z.exit(u);
    const int nf = rule::flow_fields(flow[rule::kFlowImp].n != 0);
    for (int i = 0; i < ret.n; ++i) {
      const BookRow &x = batch[i];
      if (v >= 0 && x.ret != 0.0)
        ret.at(i)[v] += static_cast<float>(x.ret / z.span);
      for (int f = 0; f < nf; ++f)
        if (x.flow[f] != 0.0)
          flow[f].at(i)[u] += static_cast<float>(x.flow[f] / z.span);
    }
  }
  rule::TurnFlow flow_at(int i, int p) const {
    rule::TurnFlow o;
    for (int f = 0; f < rule::kFlowFields; ++f)
      o[f] = flow[f].n ? flow[f].at(i)[p] : 0.0;
    return o;
  }
  double net(int i, int p, const rule::Fee &fee, rule::AmountId a) const { return ret.at(i)[p] - fee.cost(flow_at(i, p), a); }
  size_t bytes() const {
    size_t n = ret.v.size();
    for (const LedgerLines &c : flow)
      n += c.v.size();
    return n * sizeof(float);
  }
};

// 逐日 d → 日净值 LS 的逐日收益: 建仓日 i 的 Σ ls_row / h̄ 记到平仓日 i + hold_days (Hold::money_lag; 序列首几日为 0, 越过末日的不计)
template <class Sink>
inline void ls_days(std::span<const Sum> d, const rule::Hold &hd, int sign, Sink &&sink) {
  const size_t D = d.size(), lag = static_cast<size_t>(hd.money_lag());
  const double span = hd.span();
  for (size_t i = 0; i < D; ++i)
    sink(i < lag ? 0.0 : sign * d[i - lag].h.ls.s1 / span);
}
// 逐日 d (一个日段) → 三级 HoldStat: 日段之和 finish + 段内日净值 LS
inline HoldStat stat_of(std::span<const Sum> d, const rule::Hold &hd) {
  Sum s;
  for (const Sum &x : d)
    s.merge(x);
  rule::Daily dl;
  ls_days(d, hd, 1, [&](double r) { dl.add(r); });
  return s.finish(hd, dl);
}

// ---- 派生量 ----
// 每年满仓轮数 = kDaysPerYear · S / h̄: 金额口径的年化 (均值超额 / 均摊成本 / 换手 = 满仓一年) 走这一个
inline double span_per_year(rule::HoldId h, int seg) { return static_cast<double>(rule::kDaysPerYear) * seg / hold_on(h, geo_of(seg)).span(); }
inline double span_per_year(const HoldStat &s) { return static_cast<double>(rule::kDaysPerYear) * s.seg / s.hd().span(); }
// LS 每期真实收益
inline double ls_period(const HoldStat &s) { return s.n_all > 0 ? static_cast<double>(s.ls.mean) * s.n / s.n_all : 0.0; }
// 端 e 的每期真实收益 (与 ls_period 同分母)
inline double end_period(const HoldStat &s, int e) { return s.group[end_group(e)]; }
// 触发率 = 触发行 / ok 行 (诊断)
inline double trigger_of(const HoldStat &s) { return s.n > 0 ? static_cast<double>(s.n_trig) / s.n : 0.0; }
// 两端利用率 = 平均每触发行一端成员数 / 平均满仓, 不封顶 (诊断)
inline double util_of(const HoldStat &s) { return s.cap > 0.f ? static_cast<double>(s.end_n) / s.cap : 0.0; }

} // namespace factor::stat
