#pragma once

// 程序记的 JSON 件 (全仓唯一一处): 一个类型一份成员清单, 读写同一份; 键序 = 清单序 (写一律 ordered_json).
//   读一律经 disk::load (Disk.hpp): 读不回 = 删件 + 当无件, 不终止; 读不回的判据一律抛 (nlohmann 的类型 / 缺键异常 ⇄ 布局清单与校验的 Unreadable), 由 load 兜住
//   清单两种写法:
//   结构体 (键 = 成员名): NLOHMANN_DEFINE_TYPE_* 一行
//     load_json  件在 ∧ 形状合 ∧ ok → v = 件, true; 无件 / 读不回 → v 不动, false; 有默认值的件 (disk::seeded) 此时把 v 落成默认新件 (调用前 v 即默认值)
//     save_json  原子替换; last = 上次读写的那份, 与之相同即不写 (每帧调也只在改了时落盘) ⇄ write_json 原子替换
//     read_json  须读得回, 读不回即终止: 只资产注册表 (坏了即全库地基坏, 停下人工处理)
//   布局 (定序数组 / 按名的子对象 / 日期串 / NaN ⇄ null): template <class Ar> void io(Ar &, T &) 一个函数, 写 JsonOut ⇄ 读 JsonIn; 入口 json_of ⇄ json_to
//     ar(key, x)          标量 (key 空 = 数组的下一项)
//     ar.obj(key, fn)     子对象, fn() 列带键的成员 ⇄ ar.row(key, fn) 子数组, fn() 依次列各项 (读向核对恰好读完)
//     ar.arr(key, n, fn)  同质子数组: 写 n 项 ⇄ 读回 n = 长度; fn(i) 列第 i 项; 定长的走 fixed (读向核长度)
//     Ar::kLoad           读向标记: 只在一个方向做的事按它分支
//     浮点写法 Digits: 人读的派生统计 4 位有效 (因子权重 stat / 算子表 / 特征表, sig4) ⇄ 模型参数全精度 (成本模型)
//     读向不合清单即抛 Unreadable (须在 disk::load 的 apply 里读); 版本号 / 形状键对不上由持有方整份作废
//   快照件 (上次运行留下, 可能半截): 宽松取值 json_num / json_int / json_str_is (缺 / 类型不对 → false, apply 返回 false 即整份判废; 算子表)
//   人手写、须逐键容错报错的 (settings.json 逐键缺省 / 因子基逐键报 BROKEN) 不走清单
#include "base/Date.hpp"
#include "disk/Disk.hpp"

#include "nlohmann/json.hpp"

#include <concepts>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace disk {

// 读不回 (布局清单 / 校验不合): 抛它, 由 disk::load 兜住
struct Unreadable : std::runtime_error {
  using std::runtime_error::runtime_error;
};
inline void need(bool c, const char *what) {
  if (!c)
    throw Unreadable(what);
}

// ---- 结构体 ----

template <class T>
void write_json(Node n, const Key &k, const T &v) {
  write(n, k, nlohmann::ordered_json(v).dump(2) + "\n");
}

template <class T, class Ok>
  requires std::predicate<Ok &, const T &>
bool load_json(Node n, const Key &k, T &v, Ok &&ok) {
  const Got g = load(n, k, [&](const std::string &text) {
    T x = nlohmann::ordered_json::parse(text).get<T>();
    if (!ok(x))
      return false;
    v = std::move(x);
    return true;
  });
  if (g != Got::Ok && seeded(n))
    write_json(n, k, v);
  return g == Got::Ok;
}
template <class T>
bool load_json(Node n, const Key &k, T &v) {
  return load_json(n, k, v, [](const T &) { return true; });
}
template <class T, class Ok>
  requires std::predicate<Ok &, const T &>
bool load_json(Node n, T &v, Ok &&ok) {
  return load_json(n, Key{}, v, std::forward<Ok>(ok));
}
template <class T>
bool load_json(Node n, T &v) {
  return load_json(n, Key{}, v);
}

template <class T>
void save_json(Node n, const T &v, std::optional<T> &last) {
  if (last && *last == v)
    return;
  write(n, {}, nlohmann::ordered_json(v).dump(2) + "\n");
  last = v;
}

template <class T>
T read_json(Node n, const Key &k = {}) {
  return nlohmann::ordered_json::parse(read(n, k)).get<T>();
}

// ---- 布局 ----

// 4 位有效数字 (人读; 耗时 / 误差全精度只添噪)
inline double sig4(double v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.4g", v);
  return std::strtod(buf, nullptr);
}

enum class Digits : uint8_t { Sig4,
                              Full };

class JsonOut {
public:
  static constexpr bool kLoad = false;
  explicit JsonOut(nlohmann::ordered_json &root, Digits d = Digits::Sig4) : top_(&root), digits_(d) {}
  template <class T>
  void operator()(const char *key, const T &x) {
    if constexpr (std::is_floating_point_v<T>)
      put(key, digits_ == Digits::Sig4 ? sig4(x) : static_cast<double>(x));
    else
      put(key, x);
  }
  template <class Fn>
  void obj(const char *key, Fn &&fn) {
    nest(key, nlohmann::ordered_json::object(), fn);
  }
  template <class Fn>
  void row(const char *key, Fn &&fn) {
    nest(key, nlohmann::ordered_json::array(), fn);
  }
  template <class N, class Fn>
  void arr(const char *key, const N &n, Fn &&fn) {
    row(key, [&] {
      for (N i = 0; i < n; ++i)
        fn(i);
    });
  }

private:
  void put(const char *key, nlohmann::ordered_json v) {
    if (key)
      (*top_)[key] = std::move(v);
    else
      top_->push_back(std::move(v));
  }
  template <class Fn>
  void nest(const char *key, nlohmann::ordered_json v, Fn &&fn) {
    nlohmann::ordered_json *up = top_;
    put(key, std::move(v));
    top_ = key ? &(*up)[key] : &up->back();
    fn();
    top_ = up;
  }
  nlohmann::ordered_json *top_;
  Digits digits_;
};

class JsonIn {
public:
  static constexpr bool kLoad = true;
  explicit JsonIn(const nlohmann::json &root) : top_(&root) {}
  template <class T>
  void operator()(const char *key, T &x) {
    const nlohmann::json &v = next(key);
    if constexpr (std::is_floating_point_v<T>) {
      need(v.is_number() || v.is_null(), "清单: 浮点项不是数 / null");
      x = v.is_null() ? std::numeric_limits<T>::quiet_NaN() : v.get<T>();
      return;
    } else if constexpr (std::is_integral_v<T>) {
      need(v.is_number_integer(), "清单: 整数项不是整数");
    } else {
      need(v.is_string(), "清单: 字串项不是字串");
    }
    x = v.get<T>();
  }
  template <class Fn>
  void obj(const char *key, Fn &&fn) {
    const nlohmann::json &v = next(key);
    need(v.is_object(), "清单: 子对象不是对象");
    nest(v, fn);
  }
  template <class Fn>
  void row(const char *key, Fn &&fn) {
    const nlohmann::json &v = next(key);
    need(v.is_array(), "清单: 子数组不是数组");
    nest(v, fn);
  }
  template <class N, class Fn>
  void arr(const char *key, N &n, Fn &&fn) {
    const nlohmann::json &v = next(key);
    need(v.is_array(), "清单: 子数组不是数组");
    n = static_cast<N>(v.size());
    nest(v, [&] {
      for (N i = 0; i < n; ++i)
        fn(i);
    });
  }

private:
  const nlohmann::json &next(const char *key) {
    if (key) {
      const auto it = top_->find(key);
      need(it != top_->end(), "清单: 缺键");
      return *it;
    }
    need(i_ < top_->size(), "清单: 定序数组短于清单");
    return (*top_)[i_++];
  }
  template <class Fn>
  void nest(const nlohmann::json &v, Fn &&fn) {
    const nlohmann::json *up = top_;
    const size_t ui = i_;
    top_ = &v, i_ = 0;
    fn();
    need(!v.is_array() || i_ == v.size(), "清单: 定序数组长于清单");
    top_ = up, i_ = ui;
  }
  const nlohmann::json *top_;
  size_t i_ = 0;
};

// 定长 n 的同质子数组 (读向核长度)
template <class Ar, class Fn>
void fixed(Ar &ar, const char *key, size_t n, Fn &&fn) {
  size_t m = n;
  ar.arr(key, m, [&](size_t i) {
    need(m == n, "清单: 定长数组长度不符");
    fn(i);
  });
  need(m == n, "清单: 定长数组长度不符");
}
// 日期 ⇄ "YYYY-MM-DD"
template <class Ar>
void ymd(Ar &ar, const char *key, base::Ymd &d) {
  std::string s = Ar::kLoad ? std::string() : base::dash(d);
  ar(key, s);
  if constexpr (Ar::kLoad) {
    d = base::parse_ymd(s);
    need(d != 0, "清单: 日期非 YYYY-MM-DD");
  }
}

// 写成一个对象 (写向不改 x) ⇄ 从一个对象读回
template <class T>
nlohmann::ordered_json json_of(const T &x, Digits d = Digits::Sig4) {
  nlohmann::ordered_json j = nlohmann::ordered_json::object();
  JsonOut ar(j, d);
  io(ar, const_cast<T &>(x));
  return j;
}
template <class T>
void json_to(const nlohmann::json &j, T &x) {
  JsonIn ar(j);
  io(ar, x);
}

// ---- 快照件的宽松取值: 缺 / 类型不对 → false ----

inline bool json_num(const nlohmann::json &j, const char *key, double &out) {
  const auto it = j.find(key);
  if (it == j.end() || !it->is_number())
    return false;
  out = it->get<double>();
  return true;
}
inline bool json_int(const nlohmann::json &j, const char *key, int &out) {
  const auto it = j.find(key);
  if (it == j.end() || !it->is_number_integer())
    return false;
  out = it->get<int>();
  return true;
}
inline bool json_str_is(const nlohmann::json &j, const char *key, const char *want) {
  const auto it = j.find(key);
  return it != j.end() && it->is_string() && it->get_ref<const std::string &>() == want;
}

} // namespace disk
