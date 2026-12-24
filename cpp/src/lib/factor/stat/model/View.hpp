#pragma once

#include "lib/factor/stat/model/Label.hpp"
#include "lib/factor/stat/model/Mode.hpp"
#include <cstddef>
#include <cstdint>

namespace factor::stat {

// 宿主累计: CPU 记两轮并行的 wall, GPU 记对应的设备事件。
struct StatTime {
  double rank = 0.0, stat = 0.0; // ms
};

// ---- 视图 ----
inline constexpr int kMaxBatch = 128; // 一批候选上限 (GPU 走 kernel 参数区: 128 × 16 B = 2 KB)
struct Plane {                        // 因子平面 [T][A]: 值 + 有效位
  const float *v = nullptr;
  const uint8_t *m = nullptr;
};
struct Batch { // C 个同形候选 (同池 g / 同口径 / 同方向 / 同标签集); 交互 = 1
  int C = 0;
  Plane x[kMaxBatch];
};
struct Labels { // l[i] ↔ hd.k[i]; eo = 各持有期共用的建仓可成交码平面
  rule::Holds hd;
  const uint8_t *eo = nullptr;
  Label l[rule::kHoldCount];
};
struct Span { // 块形 + 层几何 + 分块流式; 整张量 t_lo = t_back = 0
  int T = 0, A = 0;
  Geo g;
  int t_lo = 0, t_back = 0;
  HOST_DEV size_t n() const { return static_cast<size_t>(T) * A; }
  HOST_DEV int t_hi() const { return T - t_back; } // 统计行 [t_lo, t_hi)
  HOST_DEV int rows() const { return t_hi() - t_lo; }
  HOST_DEV int days() const { return rows() / g.S; } // 统计日数 (二级逐日 Sum 的条数)
};

// 秩平面按采样行密排。行统计需要全轴; 只调仓可直接在每日同一行采样。
struct RankGrid {
  int first = 0, step = 1;
  static RankGrid daily(const Span &s, int row) {
    assert(row >= 0 && row < s.g.S);
    return {row, s.g.S};
  }
  HOST_DEV int time(int i) const { return first + i * step; }
  HOST_DEV int index(int t) const {
    if (step == 1)
      return t;
    assert(t % step == first);
    return t / step;
  }
  HOST_DEV int rows(const Span &s) const { return s.T / step; }
  HOST_DEV int stat_rows(const Span &s) const { return s.rows() / step; }
  size_t cells(const Span &s) const { return s.n() / step; }
};

inline void assert_span(const Span &s) {
  assert(s.T >= 1 && s.A >= 1 && s.A <= kMaxA && static_cast<long long>(s.T) * s.A < (1LL << 31));
  assert(is_seg(s.g.S) && geo_of(s.g.S).N == s.g.N && geo_of(s.g.S).M0 == s.g.M0 && "Span::g 须是 kGeos 之一");
  assert(s.t_lo >= 0 && s.t_back >= 0 && s.t_lo < s.t_hi());
  assert(s.T % s.g.S == 0 && s.t_lo % s.g.S == 0 && s.rows() % s.g.S == 0 && "块与统计行按整日对齐");
}
// prepped = ry 已由 prep_label 填 (评估入口); 假 = 只要标签 + 掩码 (宿主输入). seg = 因子所在层
inline void assert_labels(const Labels &L, int seg, bool prepped) {
  assert_holds(L.hd, seg);
  assert(L.eo && "缺建仓可成交码");
  for (int i = 0; i < L.hd.n; ++i)
    assert(L.l[i].lv && (!hold_offset(L.hd.k[i]) || L.l[i].nv) && L.l[i].m && L.l[i].mk && L.l[i].cap && (!prepped || L.l[i].ry) && "标签不全 / 未预处理 (prep_label)");
}

// ---- 一级输出: 每 (持有期, 统计行) 一行; 布局见 Fold.hpp StatOut ----
struct Row {
  float ric = 0.f, rac = 0.f;
  float market = 0.f;                  // 池基准 (超额基准; 本行 ok 才填)
  float cap = 0.f;                     // 满仓只数 (本行 ok 才填; 超额改读 ret_as 用)
  float group[kGroups] = {};           // 组的持仓收益 Σe / max(n, cap) (绝对)
  uint16_t n[kGroups] = {};            // 组真持有只数 (A ≤ kMaxA < 65536)
  float tail[kEnds][kTails] = {};      // 两端尾部的持仓收益 Σe / max(n, cap · tail_frac) (绝对)
  uint16_t tail_n[kEnds][kTails] = {}; // 两端尾部真持有只数
  uint8_t ok = 0, ok_rac = 0;
};
// 观察平面与标签同轴。0 = 空仓, 正负分别取平仓 / 名义标签, 绝对值 = 组号 + 1。
struct HeldCell {
  int8_t code;
  int group() const { return (code < 0 ? -code : code) - 1; }
  float ret(const LabelPlanes &lb, size_t i) const { return code ? cpu::h2f((code < 0 ? lb.nv : lb.lv)[i]) : 0.f; }
};
static_assert(kMaxA <= UINT16_MAX && kGroups <= INT8_MAX && sizeof(HeldCell) == 1);

} // namespace factor::stat
