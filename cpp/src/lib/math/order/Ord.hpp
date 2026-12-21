#pragma once

// 保序键 (宿主全仓唯一一份; Stat 两后端经 HOST_DEV 同用): 有限值 → 无符号整数, a < b ⟺ ord(a) < ord(b); ±0 先归一为 +0 (与浮点判等一致)
//   ord(float) → u32 ⇄ ord16(f16 位型) → u16 (Features 截面秩直接吃 f16 平面)
#include "lib/base/os/HostDev.hpp"

#include <cstdint>

namespace math {

HOST_DEV inline unsigned ord(float f) {
  const unsigned u = __builtin_bit_cast(unsigned, f + 0.f);
  return (u & 0x80000000u) ? ~u : (u | 0x80000000u);
}
HOST_DEV inline uint16_t ord16(uint16_t u) {
  u = u == 0x8000u ? 0 : u;
  return static_cast<uint16_t>((u & 0x8000u) ? ~u : (u | 0x8000u));
}

} // namespace math
