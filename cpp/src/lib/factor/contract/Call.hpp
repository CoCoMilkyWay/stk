#pragma once

#include "lib/factor/contract/Param.hpp"
#include "lib/factor/contract/Plane.hpp"
#include <cassert>

namespace factor {

struct Call {
  In x, y, z;                 // = xs 前三元 (定元算子读这三个名字; 元数不到的槽为空)
  In xs[kMaxIn];              // 输入表 (前 n 个有效; N 元算子读它)
  int n = 0;                  // 输入数
  const uint8_t *g = nullptr; // 截面池掩码 [T][A] (CS 必填, TS 不读)
  Out o;                      // 输出 [T][A], 不与输入重叠
  int T = 0, A = 0;           // 行数 / 列数 (= 行距)
  int t0 = 0;                 // 行 0 的全局行号: 只有逐点算子接受非 0 (融合块), 段内位置 = (t0 + t) % geo.S
  Geo geo;
  Param p;
};
// 输入表 in[0..n) 装进 Call (xs 全收, x / y / z 取前三元)
inline void bind_in(Call &c, const In *in, int n) {
  assert(n >= 0 && n <= kMaxIn);
  c.n = n;
  for (int i = 0; i < n; ++i)
    c.xs[i] = in[i];
  c.x = n > 0 ? in[0] : In{};
  c.y = n > 1 ? in[1] : In{};
  c.z = n > 2 ? in[2] : In{};
}
// CPU 一次 run 负责的区间: TS = 资产列 [lo, hi), CS = 行 [lo, hi)
struct Range {
  int lo = 0, hi = 0;
};
// 暂存切分: 同一段切分代码两用 —— base 为空只计字节 (scratch 求大小), 否则按序切出 64B 对齐的指针 (run).
// 只做指针算术不解引用, 设备地址同样可切
struct Bump {
  char *base = nullptr;
  size_t used = 0;
  template <class E>
  E *take(size_t n) {
    used = (used + 63) & ~static_cast<size_t>(63);
    E *r = base ? reinterpret_cast<E *>(base + used) : nullptr;
    used += n * sizeof(E);
    return r;
  }
};

// CPU 列循环: 暂存 / 输入 / 输出三块互不重叠 (暂存由调用方另给; Call::o 不与输入重叠), 故每次迭代只写本格 ([a] / [r + a])、
// 所读不被本循环写的循环, 迭代间无依赖 —— 告诉向量化器, 免掉逐行的运行期别名检查 (状态数组一多, 检查要么超限退回标量,
// 要么每行几十次比较吃掉向量化收益). 它同时**强制**向量化: 体内有 libm 调用 / 按数据下标查表 / 写表的循环不用
// (逐 lane 标量化反而更慢, 见 ts/Cpu.hpp TsLog)
#if defined(__clang__)
#define FACTOR_COLS _Pragma("clang loop vectorize(assume_safety)")
#else
#define FACTOR_COLS
#endif

} // namespace factor
