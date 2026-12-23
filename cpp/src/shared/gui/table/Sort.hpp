#pragma once

#include <algorithm>
#include <cmath>
#include <concepts>
#include <limits>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace kit {

// 表头排序 (各表同一份; 表头三态 升 → 降 → 原序): 排序的表列 (−1 = 原序) + 降序
struct SheetSort {
  int col = -1;
  bool desc = false;
  bool operator==(const SheetSort &) const = default;
};
// 当前表 (BeginTable 且表头之后) 的表头排序; 落在不可排列上的 (imgui.ini 存的是列下标, 列表改过即可能) 当原序
SheetSort sheet_sort();

// 不可算的键 (恒末)
inline constexpr double kNoKey = std::numeric_limits<double>::quiet_NaN();
// 排序键 (各表同一形): 先数值 x (不可算 = kNoKey), 同值再文本 s; 数值列给数 (枚举按其值), 文本列给串, {数, 串} = 两级; 串须活过排序 (临时串不收)
struct SheetKey {
  double x = 0.0;
  std::string_view s;
  SheetKey(double v, std::string_view t = {}) : x(v), s(t) {}
  template <class E>
    requires std::is_enum_v<E>
  SheetKey(E e) : x(static_cast<double>(e)) {}
  template <class S>
    requires std::convertible_to<const S &, std::string_view>
  SheetKey(const S &t) : s(t) {}
  SheetKey(std::string &&) = delete;
  // 本键排在 o 之前 (desc 降 / 升; 不可算恒末)
  bool before(const SheetKey &o, bool desc) const {
    const bool fx = std::isfinite(x), fo = std::isfinite(o.x);
    if (fx != fo)
      return fx;
    if (fx && x != o.x)
      return desc ? x > o.x : x < o.x;
    return desc ? o.s < s : s < o.s;
  }
};
// 不分组
struct SheetFlat {
  bool operator()(const auto &) const { return false; }
};
// 表头排序 (各表同一入口): order (表行, 元素 t 任意) 先按组 group(t) 升序 (组序不随表头, 原序下照样分组; 不分组 = SheetFlat),
//   组内按键 key(t) (→ SheetKey) 稳定重排 (原序不取键, 保 order 原有的序); 组与键每行只取一次
template <class R, class Key, class Group = SheetFlat>
void sheet_order(R &order, const SheetSort &s, const Key &key, const Group &group = {}) {
  using T = std::ranges::range_value_t<R>;
  if (s.col < 0 && std::is_same_v<Group, SheetFlat>)
    return;
  struct Item {
    std::decay_t<std::invoke_result_t<const Group &, const T &>> g;
    SheetKey k;
    T t;
  };
  std::vector<Item> v;
  v.reserve(std::ranges::size(order));
  for (const T &t : order)
    v.push_back({group(t), s.col < 0 ? SheetKey(0.0) : SheetKey(key(t)), t});
  std::ranges::stable_sort(v, [&](const Item &a, const Item &b) { return a.g != b.g ? a.g < b.g : a.k.before(b.k, s.desc); });
  auto it = std::ranges::begin(order);
  for (Item &e : v)
    *it++ = std::move(e.t);
}

} // namespace kit
