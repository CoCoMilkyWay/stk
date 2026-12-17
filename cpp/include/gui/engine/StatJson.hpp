// 评估结果 (EvalStat) 的 JSON 两向: 一份成员清单 io(Ar &, T &) 写读共用 (同 misc/snap.hpp), 写 JsonOut ⇄ 读 JsonIn; 入口 json_of(x) ⇄ json_to(j, x).
//   文件只落读文件行的地方 (因子表列 / 悬停表 / Inspect 期限结构 / agent 结果) 用得到的字段, 不多不少; 没落的字段载入后为 0, 文件行上不可读.
//   布局 = 清单: 权重文件顶层 run = 作用域 (StatScope, 首键 stat_ver) ⇄ holds[档].stat = 一个根的评估 (EvalStat):
//     标量 valid_pct / rank_pct / eval_ms + 逐持有期 [n_hold] 各段: holds (HoldStat 定序数组: 档 + 调仓时刻 + 4 计数 + detail::fields 序浮点 + grp) / turn (整组多空本 TurnFlow 字段) /
//     buf (各本 持仓率行 × 缓冲率档 × (收益和 + TurnFlow 字段 + 日均持仓只数)) / ic_pdf ({lo, hi, y}) / tod ([点…], 无样本 null) / years ([年, 窗数, rIC, 中位窗 mono, 年换手] …) /
//     roll ([窗数, 中位窗 mono]) + alpha_pdf.
//   改了清单 (列序 / 列集) 或口径即升 kStatSemver: run.stat_ver 对不上 → 整份 stat 作废 (load_eval, 唯一的容错); 其余读向只断言 (文件是程序原子写的派生数据).
#pragma once

#include "factor/Stat/Contract.hpp"
#include "factor/Stat/Fold.hpp"
#include "gui/engine/Table.hpp" // TurnStat / BufStat / MiniPdf / YearStat / EvalStat
#include "misc/date.hpp"

#include "nlohmann/json.hpp"

#include <array>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace GUI::Engine {

// 4 位有效数字 (人读; 耗时 / 误差全精度只添噪)
inline double sig4(double v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.4g", v);
  return std::strtod(buf, nullptr);
}

// 宽松取值 (读可能半截的快照, 如算子表 operators.json): 缺 / 类型不对 → false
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

// ---- 两向载体: 清单 io(ar, x) 在当前容器里列 x 的成员 ----
//   ar(key, x)          标量 (key 空 = 数组的下一项); 浮点写 4 位有效, NaN ⇄ null
//   ar.obj(key, fn)     子对象, fn() 列带键的成员 ⇄ ar.row(key, fn) 子数组, fn() 依次列各项 (读向核对恰好读完)
//   ar.arr(key, n, fn)  同质子数组: 写 n 项 ⇄ 读回 n = 长度; fn(i) 列第 i 项
//   Ar::kLoad           读向标记: 只在一个方向做的事按它分支
class JsonOut {
public:
  static constexpr bool kLoad = false;
  explicit JsonOut(nlohmann::ordered_json &root) : top_(&root) {}
  template <class T>
  void operator()(const char *key, const T &x) {
    if constexpr (std::is_floating_point_v<T>)
      put(key, sig4(x));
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
};

class JsonIn {
public:
  static constexpr bool kLoad = true;
  explicit JsonIn(const nlohmann::json &root) : top_(&root) {}
  template <class T>
  void operator()(const char *key, T &x) {
    const nlohmann::json &v = next(key);
    if constexpr (std::is_floating_point_v<T>) {
      assert(v.is_number() || v.is_null());
      x = v.is_null() ? std::numeric_limits<T>::quiet_NaN() : v.get<T>();
      return;
    } else if constexpr (std::is_integral_v<T>) {
      assert(v.is_number_integer());
    } else {
      assert(v.is_string());
    }
    x = v.get<T>();
  }
  template <class Fn>
  void obj(const char *key, Fn &&fn) {
    const nlohmann::json &v = next(key);
    assert(v.is_object());
    nest(v, fn);
  }
  template <class Fn>
  void row(const char *key, Fn &&fn) {
    const nlohmann::json &v = next(key);
    assert(v.is_array());
    nest(v, fn);
  }
  template <class N, class Fn>
  void arr(const char *key, N &n, Fn &&fn) {
    const nlohmann::json &v = next(key);
    assert(v.is_array());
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
      assert(it != top_->end() && "缺键");
      return *it;
    }
    assert(i_ < top_->size() && "定序数组短于清单");
    return (*top_)[i_++];
  }
  template <class Fn>
  void nest(const nlohmann::json &v, Fn &&fn) {
    const nlohmann::json *up = top_;
    const size_t ui = i_;
    top_ = &v, i_ = 0;
    fn();
    assert((!v.is_array() || i_ == v.size()) && "定序数组长于清单");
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
    assert(m == n && "定长数组长度不符");
    fn(i);
  });
  assert(m == n && "定长数组长度不符");
}
// 日期 ⇄ "YYYY-MM-DD"
template <class Ar>
void ymd(Ar &ar, const char *key, misc::Ymd &d) {
  std::string s = Ar::kLoad ? std::string() : misc::dash(d);
  ar(key, s);
  if constexpr (Ar::kLoad) {
    d = misc::parse_ymd(s);
    assert(d && "日期非 YYYY-MM-DD");
  }
}

namespace detail {
// HoldStat 落文件的浮点字段 (定序) = 文件行的读者要的, 其余 (矩的 skew / kurt 等) 不落
inline auto fields(factor::stat::HoldStat &h) {
  return std::array{&h.ric.mean, &h.ric.sd, &h.ric.ir, &h.ric.t, &h.ric.pos, &h.rac.mean, &h.rac.sd, &h.ls.mean, &h.ls.sd, &h.ls.ir, &h.ls.t, &h.ls.pos, &h.beta, &h.mono,
                    &h.end_n, &h.cap, &h.ann, &h.sharpe};
}
} // namespace detail

// ---- 清单 (自底向上) ----
// 一个持有期的三级 (定序): 档 + 调仓时刻 + 4 计数 + 浮点字段 + grp; seg 不落 (载入时由因子目录的层给)
template <class Ar>
void io(Ar &ar, factor::stat::HoldStat &h) {
  std::string tok = Ar::kLoad ? std::string() : std::string(hold_token(h.hold));
  ar(nullptr, tok);
  if constexpr (Ar::kLoad) {
    [[maybe_unused]] const bool ok = hold_parse(tok, h.hold);
    assert(ok && "持有期 token 不认识");
  }
  for (int *p : {&h.row, &h.n, &h.n_rac, &h.n_all, &h.n_trig})
    ar(nullptr, *p);
  for (float *p : detail::fields(h))
    ar(nullptr, *p);
  fixed(ar, nullptr, factor::stat::kGroups, [&](size_t k) { ar(nullptr, h.grp[k]); });
}
// 一本流水 (define/Fee.hpp 字段表序, 各金额段冲击齐备)
template <class Ar>
void io(Ar &ar, TurnFlow &f) {
  for (double &v : f.v)
    ar(nullptr, v);
}
// 换手: 只落整组 lv[0] (年换手 / 成本 / 期限结构净线; 尾部级只 Inspect 现算现用)
template <class Ar>
void io(Ar &ar, TurnStat &t) {
  io(ar, t.lv[0]);
}
// 调仓缓冲: 各本 (持仓率行 × 缓冲率档) × (收益和 + 流水 + 日均持仓只数)
template <class Ar>
void io(Ar &ar, BufStat &b) {
  for (int r = 0; r < factor::stat::kBufRowN; ++r)
    for (int n = 0; n < factor::stat::kBufs; ++n) {
      ar(nullptr, b.ret[r][n]);
      io(ar, b.flow[r][n]);
      ar(nullptr, b.hold[r][n]);
    }
}
template <class Ar>
void io(Ar &ar, MiniPdf &p) {
  ar("lo", p.lo);
  ar("hi", p.hi);
  fixed(ar, "y", kMiniPdfPts, [&](size_t i) { ar(nullptr, p.y[i]); });
}
// 日内 rIC 小图: 各点 (无样本 null)
template <class Ar>
void io(Ar &ar, MiniTod &t) {
  ar.arr(nullptr, t.n, [&](int i) {
    assert(i < kMiniTodPts && "日内 rIC 小图点数超上限");
    ar(nullptr, t.y[i]);
  });
}
// 分年: 只落判稳定性的 [年, 窗数, rIC, 中位窗 mono, 年换手]
template <class Ar>
void io(Ar &ar, YearStat &y) {
  ar(nullptr, y.year);
  ar(nullptr, y.wins);
  ar(nullptr, y.ric);
  ar(nullptr, y.med);
  ar(nullptr, y.turn);
}
// 滚动窗: [窗数, 中位窗 mono] (父行代表权重 / agent score)
template <class Ar>
void io(Ar &ar, factor::stat::Roll &r) {
  ar(nullptr, r.n);
  ar(nullptr, r.med);
}
// 作用域 (文件顶层 run, 一轮评估内全部档同一份): 格式版本 + 作用域比对 / 评估期; 口径 (frame / ret) 由权重头的模板 / type 定, 形状 / 后端 / 评估时刻只 Inspect 现显
template <class Ar>
void io(Ar &ar, StatScope &s) {
  int ver = factor::stat::kStatSemver; // 读向已由 load_eval 先核
  ar("stat_ver", ver);
  ar("pool", s.pool);
  ymd(ar, "start_date", s.start_date);
  ymd(ar, "end_date", s.end_date);
  ar("years", s.years);
  ar("days", s.days);
  ar("cost_top", s.cost_top);
}
// 一个根的评估 (holds[档].stat; 作用域另在 run)
template <class Ar>
void io(Ar &ar, EvalStat &s) {
  ar("valid_pct", s.valid_pct);
  ar("rank_pct", s.rank_pct);
  ar("eval_ms", s.eval_ms);
  ar.arr("holds", s.n_hold, [&](int k) {
    assert(k < kHoldCount);
    ar.row(nullptr, [&] { io(ar, s.hold[k]); });
  });
  const auto each = [&](const char *key, auto &&fn) { fixed(ar, key, static_cast<size_t>(s.n_hold), fn); };
  each("turn", [&](size_t k) { ar.row(nullptr, [&] { io(ar, s.turn[k]); }); });
  each("buf", [&](size_t k) { ar.row(nullptr, [&] { io(ar, s.buf[k]); }); });
  each("ic_pdf", [&](size_t k) { ar.obj(nullptr, [&] { io(ar, s.ic_pdf[k]); }); });
  each("tod", [&](size_t k) { io(ar, s.tod[k]); });
  ar.obj("alpha_pdf", [&] { io(ar, s.alpha_pdf); });
  each("years", [&](size_t k) {
    std::vector<YearStat> &ys = s.years[k];
    size_t n = ys.size();
    ar.arr(nullptr, n, [&](size_t i) {
      if constexpr (Ar::kLoad)
        ys.resize(n);
      ar.row(nullptr, [&] { io(ar, ys[i]); });
    });
  });
  each("roll", [&](size_t k) { ar.row(nullptr, [&] { io(ar, s.roll[k]); }); });
}

// ---- 入口: 写成一个对象 ⇄ 从一个对象读回 (写向不改 x) ----
template <class T>
nlohmann::ordered_json json_of(const T &x) {
  nlohmann::ordered_json j = nlohmann::ordered_json::object();
  JsonOut ar(j);
  io(ar, const_cast<T &>(x));
  return j;
}
template <class T>
void json_to(const nlohmann::json &j, T &x) {
  JsonIn ar(j);
  io(ar, x);
}
// 一档的 stat 读回: run.stat_ver ≠ kStatSemver → false (整份 stat 作废, 下次 Run 覆盖); seg = 因子目录所在层
inline bool load_eval(const nlohmann::json &run, const nlohmann::json &j, int seg, EvalStat &dst) {
  if (run.value("stat_ver", 0) != factor::stat::kStatSemver)
    return false;
  json_to(run, dst.scope);
  json_to(j, dst);
  for (int k = 0; k < dst.n_hold; ++k)
    dst.hold[k].seg = seg;
  return true;
}

} // namespace GUI::Engine
