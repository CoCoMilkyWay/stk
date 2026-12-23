#pragma once

#include "lib/base/time/Date.hpp"
#include <cstdint>
#include <string>

namespace disk {

enum Node : std::uint16_t;

// 键: 一个节点实例的全部段值; 只填路上用到的字段 (designated initializer 按声明序)
struct Key {
  std::string pool, tier, lvl, level, hold;
  bool test = false;
  base::Ymd date = 0; // 日期段逐级细化: YYYY0000 → YYYYMM00 → YYYYMMDD
  std::string stamp, name;
  bool operator==(const Key &) const = default;
};

} // namespace disk
