// Fold — Stat 的二级 / 三级 (契约 lib/factor/stat/model/Mode.hpp): 唯一累加单元 Sum → HoldStat
//   【二级 Sum】一份 Row 的可合并和 (行序累加, 两后端逐位同; 逐统计日一份 = 建仓日 Hold::stat_day): 任一日段 = merge / 前缀相减,
//     全期 / 分年 / 滚动窗 / 观察分段同一 finish. 头 Head (GPU 核 lane 0 攒) + 组 group / n_held (lane q 攒组 q). 收益口径在折进时定 (add(r, ret), Row 恒绝对).
#pragma once

#include "lib/factor/stat/model/Result.hpp"
#include "lib/factor/stat/model/View.hpp"
#include "lib/factor/stat/rank/Rank.hpp"
#include <cassert>
#include <cmath>
#include <limits>
#include <span>

namespace factor::stat {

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
  Moments finish(int h) const;
};

// 固定 20 组的 Spearman: 小于数 − 大于数 = 两倍居中均秩。直接比较, 无须每窗排序与回填。
double mono_of(const double (&g)[kGroups]);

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
  Sum reversed() const;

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
  HoldStat finish(const rule::Hold &hd, const rule::Daily &dl) const;
};
// 一块的写视图。逐日可直接落到全期日段; 逐行只含统计行, 秩含前后带。
struct StatOut {
  Sum *day = nullptr;     // [C][H][D]
  int pitch = 0;          // 相邻持有期的日距, 0 = 本块 D
  Row *rows = nullptr;    // [H][统计行]
  float *ric = nullptr;   // [H][统计行], 无效 = NaN
  uint16_t *rx = nullptr; // [grid.rows(s)][A]
  RankGrid grid;
  HeldCell *held = nullptr; // 宿主行核随 rows 写 [H][统计行][A]
  StatTime *time = nullptr; // 宿主计时出口, 不传入设备核

  bool stats() const { return day || rows || ric; }
  void check([[maybe_unused]] int C, [[maybe_unused]] const Span &s) const {
    assert(C >= 1 && C <= kMaxBatch && stride(s) >= s.days());
    assert(C == 1 ? stats() || rx : day && !rows && !ric && !rx);
    assert(!held || rows);
    assert(grid.first >= 0 && grid.first < grid.step && (grid.step == 1 || (!day && !rows && grid.step == s.g.S)));
  }
  int stride(const Span &s) const { return pitch ? pitch : s.days(); }
  static constexpr float kMissing = std::numeric_limits<float>::quiet_NaN();
  HOST_DEV static size_t row_index(const Span &s, int hi, int t) { return static_cast<size_t>(hi) * s.rows() + t - s.t_lo; }
  HOST_DEV void land(size_t i, const Row &r) const {
    if (rows)
      rows[i] = r;
    if (ric)
      ric[i] = r.ok ? r.ric : kMissing;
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
HoldStat stat_of(std::span<const Sum> d, const rule::Hold &hd);

} // namespace factor::stat
