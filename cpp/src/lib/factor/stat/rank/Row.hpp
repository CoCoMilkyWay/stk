// Stat 行核的宿主版 (CPU; 契约 lib/factor/stat/rank/Rank.hpp): 一行的 rank / 一 (t, hold) 的 Row
//   stat/reduce/Cpu.hpp 用, 与 stat/rank/Row.cuh 对仗 (同一组行核同名同参序, 一边宿主一边设备). 单线程, 无流程 / 无分配.
//     KeyX / KeyY 取键器 (行视图, 与 Row.cuh 同名同形): 因子一行 (只看池内 g ∧ m 的格) / 做多收益一行 (fp16 位) → 保序键 / kNoKey
//     rank_row    精确并列均秩: key(a) → 稳定基数排序 + 等值段 (lib/math/order/Rank.hpp, 宿主截面秩同一份) → r16_of → out
//     rank_x_row  因子一行: CS rank_row(KeyX) / TS 直接量化 —— 口径分叉只在这里; 方向在此一次定 (契约【方向 Dir】)
//     完整行 = 换手侧 corr_row (t−h → t, 同 lag 共用) + 标签侧 label_row (t → t+h, 开仓行才算):
//                 整数五和 / 分组和 / 尾部和一遍 A 轴 (仓位感知 Pos.hpp cell: 每格一次链回走同出组与各级尾部), 收尾 finish_row (绝对口径)
//   换手 (账集) 与池基准 pool_mean 在 stat/book/Book.hpp (只有宿主版).
//   【标签】fp16 位 → float 用 _Float16 (clang, F16C), 精确转换, 与 GPU __half2float 逐位一致.
//   出错策略: 只 assert. 【precise-math】编进 -fno-fast-math TU.
#pragma once

#include "lib/factor/stat/rank/Pos.hpp"
#include "lib/factor/stat/rank/Rank.hpp"
#include "lib/math/order/Rank.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <vector>

namespace factor::stat {

// 每块完整覆写的宿主平面。扩容先还旧块, 不复制、不同时占两份预算。
template <class T>
class BlockBuffer {
public:
  T *write(size_t n) {
    if (n > capacity_ || !data_) {
      data_.reset();
      data_ = std::make_unique_for_overwrite<T[]>(n);
      capacity_ = n;
    }
    return data_.get();
  }
  T *data() { return data_.get(); }
  const T *data() const { return data_.get(); }
  size_t bytes() const { return capacity_ * sizeof(T); }

private:
  std::unique_ptr<T[]> data_;
  size_t capacity_ = 0;
};

// 已定向秩降序, 并列按资产升序。按秩行查下标, 择时回放只存各档调仓行的并集。
struct Ranked {
  std::span<const uint16_t> x;
  std::span<const uint16_t> ids;
};
struct RankOrder {
  struct Range {
    int begin, size;
  };
  const uint16_t *rx = nullptr;
  RankGrid grid;
  int A = 0;
  BlockBuffer<uint16_t> ids;
  std::vector<Range> rows;
  void reset(const Span &s, const uint16_t *x, RankGrid g, int slots) {
    rx = x, A = s.A, grid = g;
    rows.resize(grid.rows(s));
    ids.write(static_cast<size_t>(slots) * A);
  }
  size_t bytes() const { return ids.bytes() + rows.capacity() * sizeof(Range); }
  uint16_t *dest(int i) { return ids.data() + static_cast<size_t>(i) * A; }
  Ranked at(int t) const {
    const size_t i = static_cast<size_t>(grid.index(t));
    return {{rx + i * A, static_cast<size_t>(A)}, {ids.data() + rows[i].begin, static_cast<size_t>(rows[i].size)}};
  }
};

} // namespace factor::stat

namespace factor::stat::cpu {

using factor::stat::Frame;
using factor::stat::kEnds;
using factor::stat::kGroups;
using factor::stat::kMaxA;
using factor::stat::kNoKey;
using factor::stat::kRankNone;
using factor::stat::kSums;
using factor::stat::kTails;
using factor::stat::Label;
using factor::stat::Row;

// ---- 取键器: 格 a (指针已偏到行首) → 保序键 / kNoKey ----
struct KeyX { // 因子一行, 只看池内 g ∧ m 的格 (契约【截面池 g】); g = m 即不看池
  static constexpr int bits = 32;
  const float *v;
  const uint8_t *m, *g;
  bool on(int a) const { return (m[a] & g[a]) != 0; }
  unsigned key(int a) const { return on(a) ? factor::stat::ord(v[a]) : kNoKey; }
};
struct KeyY { // 做多收益一行 (fp16 位)
  static constexpr int bits = 16;
  const uint16_t *v;
  const uint8_t *m;
  unsigned key(int a) const { return m[a] ? math::ord16(v[a]) : kNoKey; }
};

// 每线程排序暂存 (2 × A × 8B), 跨行 / 跨因子复用
struct Scratch {
  std::vector<uint64_t> a, b; // (key << 16) | idx
  void reserve(int A) {
    assert(A >= 1 && A <= kMaxA);
    a.resize(static_cast<size_t>(A));
    b.resize(static_cast<size_t>(A));
  }
};

// TS / 设备回传 / 实盘已有 r16, 只排有效格。
inline int order_row(const uint16_t *x, int A, uint16_t *ids) {
  assert(A >= 1 && A <= kMaxA);
  uint32_t key[kMaxA], tmp[kMaxA];
  int n = 0;
  for (int a = 0; a < A; ++a)
    if (x[a] != kRankNone)
      key[n++] = (static_cast<uint32_t>(kRankMax - x[a]) << 16) | static_cast<uint32_t>(a);
  math::rank::radix_sort(key, tmp, n, 16, 16);
  for (int i = 0; i < n; ++i)
    ids[i] = static_cast<uint16_t>(key[i]);
  return n;
}

// 一行精确并列均秩。CS 顺带出降序下标: 只翻转段序, 不翻转段内资产序。
static_assert(kMaxA - 1 < kRankMax, "相邻不同均秩量化后仍可分");
template <class Key>
inline int rank_row(const Key &key, int A, uint16_t *out, Scratch &sc, int d = kFwd, uint16_t *ids = nullptr) {
  assert(sc.a.size() >= static_cast<size_t>(A));
  int n = 0;
  for (int a = 0; a < A; ++a) {
    const unsigned k = key.key(a);
    sc.a[static_cast<size_t>(n)] = (static_cast<uint64_t>(k) << 16) | static_cast<uint64_t>(a);
    n += k != kNoKey;
  }
  std::fill(out, out + A, kRankNone);
  if (n < 2)
    return 0;
  math::rank::radix_sort(sc.a.data(), sc.b.data(), n, 16, Key::bits);
  const uint64_t *src = sc.a.data();
  const auto key_at = [&](int i) { return static_cast<unsigned>(src[i] >> 16); };
  if (!(key_at(n - 1) > key_at(0))) // 全并列 = spread 为假
    return 0;
  math::rank::runs(n, key_at, [&](int i, int j) {
    const uint16_t r = factor::stat::oriented(factor::stat::r16_of(i, j - i, n), d);
    const int base = d == kFwd ? n - j : i;
    for (int p = i; p < j; ++p) {
      const auto a = static_cast<uint16_t>(src[p]);
      out[a] = r;
      if (ids)
        ids[base + p - i] = a;
    }
  });
  return n;
}

// 因子一行 (口径 f, 方向 d) → 已定向的 r16
inline int rank_x_row(const KeyX &key, Frame f, int d, int A, uint16_t *out, Scratch &sc, uint16_t *ids = nullptr) {
  if (f == Frame::Cs)
    return rank_row(key, A, out, sc, d, ids);
  for (int a = 0; a < A; ++a)
    out[a] = key.on(a) ? factor::stat::oriented(factor::stat::r16_quant(key.v[a]), d) : kRankNone;
  return ids ? order_row(out, A, ids) : 0;
}

// rAC (本行 × 前行) ⇄ 只取 rIC (本行 × 标签)。
inline float corr_row(const uint16_t *x, const uint16_t *y, int A, bool &ok) {
  unsigned long long s[kSums] = {};
  for (int a = 0; a < A; ++a)
    pair_add(s, x[a], y[a], x[a] != kRankNone && y[a] != kRankNone);
  return pearson_int(s, ok);
}

// 标签侧 (t → t+h): rx = 本行 r16 (已定向), c = 本行交接链
//   → r 的 ric / market / cap / group / n_held / tail / ok. ric 在 J 上 (与可成交无关); 组与尾部只收真持有的格 (一格一次 cell 出层级), 收益按续持取名义值
template <bool Cells>
inline void label_row(const uint16_t *rx, const Chain &c, Row &r, HeldCell *dst) {
  const Label &lb = c.lb;
  unsigned long long s[kSums] = {};
  double gs[kGroups] = {}, ts[kEnds][kTails] = {};
  int gc[kGroups] = {}, tc[kEnds][kTails] = {};
  if constexpr (Cells)
    std::fill_n(dst, c.A, HeldCell{});
  for (int a = 0; a < c.A; ++a) {
    const bool ok = rx[a] != kRankNone && lb.ry[a] != kRankNone;
    factor::stat::pair_add(s, rx[a], lb.ry[a], ok);
    if (!ok)
      continue;
    const int g = factor::stat::group_of(rx[a]);
    const auto p = c.cell(a, InRank{rx + a, g}, H2F{});
    if (p.held < 0)
      continue;
    if constexpr (Cells)
      dst[a].code = static_cast<int8_t>(p.nominal >= 0 ? -(g + 1) : g + 1);
    gs[g] += p.ret(0);
    ++gc[g];
    const int e = group_end(g);
    if (e < 0)
      continue;
    for (int j = 0; j < kTails && j < p.held; ++j) {
      ts[e][j] += p.ret(1 + j);
      ++tc[e][j];
    }
  }
  factor::stat::finish_row(s, lb.mk[c.t], gs, gc, ts, tc, lb.cap[c.t], r);
}

inline void label_row(const uint16_t *rx, const Chain &c, Row &r, HeldCell *dst = nullptr) {
  if (c.hd.opens(c.t)) {
    if (dst)
      label_row<true>(rx, c, r, dst);
    else
      label_row<false>(rx, c, r, nullptr);
  }
  if (dst && !r.ok)
    std::fill_n(dst, c.A, HeldCell{});
}

} // namespace factor::stat::cpu
