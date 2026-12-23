// 列表调序: 一次移动 Move (下标 from → to) 的唯一写法 apply_move; 拖动的交互在 shared/gui/widget/Reorder.hpp, 落定的序 (池表 / 自选) 各存各的
#pragma once

#include <algorithm>
#include <cassert>
#include <utility>
#include <vector>

namespace base {

// 一次移动: 下标 from 的项移到下标 to (移后的位置)
struct Move {
  int from, to;
};

template <class T>
void apply_move(std::vector<T> &v, const Move &m) {
  assert(m.from >= 0 && m.to >= 0 && static_cast<size_t>(std::max(m.from, m.to)) < v.size());
  T x = std::move(v[static_cast<size_t>(m.from)]);
  v.erase(v.begin() + m.from);
  v.insert(v.begin() + m.to, std::move(x));
}

} // namespace base
