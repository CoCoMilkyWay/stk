#pragma once

// 截面秩 (宿主全仓唯一一份; GPU 侧各后端另有片上排序核, 不跨后端): 装键 → 稳定排序 → 等值段 → 出口
//   各处只差装键 (掩码 / 保序键 lib/math/order/Ord.hpp 的宽 / 打包位段) 与出口 (r16 / 分位 / 居中 / 标准化 / 组号), 排序与段扫只此一份:
//   radix_sort   热路径 (特征截面方法 / Stat 秩 / CS 算子 / 选池次序 / Features 相关): 打包键 k[0, n) 按位段 [lo, lo + bits) 的稳定 LSD 基数排序
//                (8 位一趟, 各趟直方图一遍扫齐; 全同字节的趟跳过); 低位 = 下标且按下标升序装入 ⇒ 并列保持下标升序, 与整键 std::sort 逐位同序
//   value_runs   冷路径 (表格名次 / 风格分位 / 文本图 / agent 观察 / spearman / 分层单调性): 一般值 x(i) (非有限不排) 比较排序
//   runs         已升序的 n 名 (第 i 名的值 v(i)) → 等值段 f(i, j): 段前 i 名, 段内 j − i 名并列 (两条路径的段扫同一份)
//   mid ⇄ pct    段 [i, j) 的均秩 (0 起) = (i + j − 1) / 2 ⇄ 分位 = 均秩 / (n − 1) ∈ [0, 1] (n = 1 → 0.5); 两式在 T 内只一次舍入 (分子是半整数, 精确)
//   出错策略: 只 assert
#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

namespace math::rank {

template <class K>
void radix_sort(K *k, K *tmp, int n, int lo, int bits) {
  static_assert(std::is_same_v<K, uint32_t> || std::is_same_v<K, uint64_t>);
  constexpr int kMaxPass = static_cast<int>(sizeof(K));
  const int P = (bits + 7) / 8;
  assert(lo >= 0 && bits >= 1 && lo + bits <= 8 * kMaxPass && P <= kMaxPass);
  if (n <= 1)
    return;
  int hist[kMaxPass][256];
  std::fill_n(&hist[0][0], P * 256, 0);
  for (int i = 0; i < n; ++i)
    for (int p = 0; p < P; ++p)
      ++hist[p][(k[i] >> (lo + 8 * p)) & 0xffu];
  K *src = k, *dst = tmp;
  for (int p = 0; p < P; ++p) {
    const int sh = lo + 8 * p;
    int *c = hist[p];
    if (c[(k[0] >> sh) & 0xffu] == n) // 本趟字节全同: 不动
      continue;
    for (int b = 0, off = 0; b < 256; ++b) {
      const int x = c[b];
      c[b] = off, off += x;
    }
    for (int i = 0; i < n; ++i)
      dst[c[(src[i] >> sh) & 0xffu]++] = src[i];
    std::swap(src, dst);
  }
  if (src != k)
    std::copy_n(src, n, k);
}

template <class V, class F>
void runs(int n, const V &v, F &&f) {
  for (int i = 0, j; i < n; i = j) {
    const auto x = v(i);
    for (j = i + 1; j < n && v(j) == x;)
      ++j;
    f(i, j);
  }
}

template <class T>
constexpr T mid(int i, int j) { return static_cast<T>(i + j - 1) * static_cast<T>(0.5); }
template <class T>
constexpr T pct(int i, int j, int n) { return n > 1 ? mid<T>(i, j) / static_cast<T>(n - 1) : static_cast<T>(0.5); }

// x(i) (i < n) 的有限者升序后的等值段 f(ids, i, j, m): ids = 段内各项的下标, m = 有限个数; 返回 m. 暂存线程内复用 (f 里不可再调)
template <class X, class F>
int value_runs(size_t n, const X &x, F &&f) {
  thread_local std::vector<std::pair<double, uint32_t>> kv;
  thread_local std::vector<uint32_t> ids;
  thread_local bool busy = false;
  assert(!busy && "value_runs 不可重入");
  assert(n <= UINT32_MAX);
  busy = true;
  kv.clear();
  for (size_t i = 0; i < n; ++i)
    if (const double y = x(i); std::isfinite(y))
      kv.push_back({y, static_cast<uint32_t>(i)});
  std::sort(kv.begin(), kv.end());
  ids.resize(kv.size());
  for (size_t i = 0; i < kv.size(); ++i)
    ids[i] = kv[i].second;
  const int m = static_cast<int>(kv.size());
  runs(m, [&](int i) { return kv[static_cast<size_t>(i)].first; }, [&](int i, int j) { f(std::span<const uint32_t>(ids.data() + i, static_cast<size_t>(j - i)), i, j, m); });
  busy = false;
  return m;
}

} // namespace math::rank
