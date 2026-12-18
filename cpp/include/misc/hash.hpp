#pragma once

// 散列 (业务无关, 全仓唯一一份): 指纹 FNV-1a 64 ⇄ 伪随机 splitmix64
//   指纹 (落盘头 / 判废戳 / 键): h 自 kFnv 起逐段接 — fnv (字节串) / fnv_u64 (8 字节小端) / fnv_bytes (平凡对象); 顺序敏感.
//     多条串接成链时, 段间要分隔 (否则 "00"+"0001" 与 "000"+"001" 同链): sep (多一轮纯乘) 或把 '\0' 一并接上
//   伪随机 (采样 / 噪声 / 抽样种子; 同一输入恒同一个数, 与线程切分无关): mix (splitmix64 一步 / 合两键) → unit 落 [0, 1)
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace misc::hash {

inline constexpr uint64_t kFnv = 0xcbf29ce484222325ULL;    // FNV-1a 64 起点
inline constexpr uint64_t kPrime = 0x100000001b3ULL;       // FNV-1a 64 乘子
inline constexpr uint64_t kGolden = 0x9E3779B97F4A7C15ULL; // splitmix64 步长

constexpr uint64_t fnv(uint64_t h, std::string_view s) {
  for (const char c : s)
    h = (h ^ static_cast<uint8_t>(c)) * kPrime;
  return h;
}
constexpr uint64_t fnv_u64(uint64_t h, uint64_t v) {
  for (int i = 0; i < 8; ++i)
    h = (h ^ ((v >> (8 * i)) & 0xff)) * kPrime;
  return h;
}
inline uint64_t fnv_bytes(uint64_t h, const void *p, size_t n) {
  const auto *b = static_cast<const unsigned char *>(p);
  for (size_t i = 0; i < n; ++i)
    h = (h ^ b[i]) * kPrime;
  return h;
}
template <class T>
uint64_t fnv_of(uint64_t h, const T &x) {
  return fnv_bytes(h, &x, sizeof(T));
}
constexpr uint64_t sep(uint64_t h) { return h * kPrime; }

// splitmix64 终混 (64 位雪崩, 相邻输入输出不相关)
constexpr uint64_t fin(uint64_t z) {
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return z ^ (z >> 31);
}
constexpr uint64_t mix(uint64_t x) { return fin(x + kGolden); }
constexpr uint64_t mix(uint64_t a, uint64_t b) { return fin(a * kGolden + b); }
constexpr double unit(uint64_t x) { return static_cast<double>(x >> 11) * 0x1.0p-53; }

} // namespace misc::hash
