// 观察输入、日内时段与截面统计。
#pragma once

#include "agent/engine/base/Text.hpp"
#include "agent/engine/lab/Lab.hpp"
#include "agent/engine/rig/Tools.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "alpha/engine/factors/evaluate/Engine.hpp"
#include "data/engine/fund/Axis.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/factor/expr/Expr.hpp"
#include "lib/factor/stat/rank/Pos.hpp"
#include "lib/factor/stat/rank/Row.hpp"
#include "lib/factor/stat/reduce/Fold.hpp"
#include "lib/math/stat/Stat.hpp"
#include "lib/rule/Geo.hpp"
#include "lib/rule/Sec.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <iterator>
#include <numeric>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace agent {

namespace stream {

namespace fx = factor::expr;
namespace st = factor::stat;
using factor::stat::cpu::h2f;
using text::bars;
using text::bp;
using text::chg;
using text::fmt;
using text::num;
using text::pct;
using text::r3;

inline constexpr int kGroups = st::kGroups;
inline constexpr int kG1 = 0, kG20 = kGroups - 1;
inline constexpr int kTails = alpha::factors::kTails;
inline constexpr double kNaN = NAN;
inline constexpr size_t kSample = 200000;
inline constexpr size_t kBase = 40000;
inline constexpr int kMinCs = 20;
inline constexpr size_t kEvents = 20000;
inline constexpr int kExplainRows = 3000;
inline constexpr double kIntraNone = 0.005;
inline constexpr int kHistBins = 40;

// ---- 格式与日期 ----
inline std::string rk(double x) { return base::fin("%.0f", x, 100.0); }
inline std::string str(size_t n) { return std::to_string(n); }
inline std::string gname(int k) { return "G" + std::to_string(k + 1); }

// 参数 key 的日期 arg 在 dates (评估期交易日) 里的下标; 不在 = −1, 原因写进 err
inline int day_index(std::span<const base::Ymd> dates, const char *key, const std::string &arg, std::string &err) {
  const size_t k = base::index(dates, base::parse_ymd(arg));
  if (k == dates.size()) {
    err = std::string(key) + ": " + arg + " 不是评估期 (" + base::dash(dates.front()) + " ~ " + base::dash(dates.back()) + ") 里的交易日";
    return -1;
  }
  return static_cast<int>(k);
}

using st::group_of_r16;
using st::rank_of_r16;

// ---- 统计公共件 (通用的矩 / 分位 / 秩 / 相关见 lib/math/stat/Stat.hpp) ----
// 子截面分层: 格按 rx (math::ranks 的并列均秩, 0 起) 经 Stat 同一式 (r16_mid2 → group_of) 分 20 组, 组收益只收全截面分组下真持有的格
//   (held; hy = 其做多收益, 续持取名义值, Stat 仓位感知); 组收益 = Σ hy / max(真持有只数, 子截面满仓 n / 20) (与 Stat【持仓口径】同式, 绝对;
//   池基准 market / 满仓照录, 超额由 Sum::add 按契约 ret_as 读); ric 用全部格 (同 Row)
inline bool approx_ranked(std::span<const double> rx, std::span<const double> hy, std::span<const double> ry, std::span<const uint8_t> held, double market, st::Row &w) {
  const size_t n = rx.size();
  assert(hy.size() == n && ry.size() == n && held.size() == n);
  if (n < static_cast<size_t>(kMinCs))
    return false;
  w = {};
  double s[kGroups] = {};
  for (size_t i = 0; i < n; ++i) {
    const int k = st::group_of(st::r16_mid2(std::llround(2.0 * rx[i]), static_cast<int>(n)));
    if (held[i])
      s[k] += hy[i], ++w.n[k];
  }
  const double cap = static_cast<double>(n) / kGroups;
  for (int k = 0; k < kGroups; ++k)
    w.group[k] = static_cast<float>(s[k] / st::book_den(w.n[k], cap));
  w.market = static_cast<float>(market), w.cap = static_cast<float>(cap);
  w.ric = static_cast<float>(math::pearson(rx, ry));
  w.ok = 1;
  return true;
}

// 升序样本在 [p1, p99] 间等宽分箱的频数 (界写进 lo / hi)
inline std::vector<double> hist_of(const std::vector<double> &sorted, double &lo, double &hi) {
  lo = math::quantile_sorted<double>(sorted, 0.01), hi = math::quantile_sorted<double>(sorted, 0.99);
  std::vector<double> h(static_cast<size_t>(kHistBins), 0.0);
  if (!(hi > lo))
    return h;
  for (const double x : sorted)
    if (x >= lo && x <= hi)
      h[static_cast<size_t>(std::min(kHistBins - 1, static_cast<int>((x - lo) / (hi - lo) * kHistBins)))] += 1.0;
  return h;
}

// ---- 日内时段 ----
struct Slot {
  int k0, k1;
  std::string name;
};
inline int part_rows(int seg, int open) { return std::max(1, (seg - open) / 8); }
inline std::vector<Slot> parts_of(int seg, int open, const std::vector<std::string> &clock) {
  if (seg == 1)
    return {{0, 1, "收盘"}};
  const int w = part_rows(seg, open);
  std::vector<Slot> p{{0, open, "09:15–09:30 竞价"}};
  for (int k = open; k < seg; k += w) {
    const int k1 = seg - (k + w) < w ? seg : k + w;
    const std::string &from = clock[static_cast<size_t>(k - 1)];
    p.push_back({k, k1, (from == "11:30" ? std::string("13:00") : from) + "–" + clock[static_cast<size_t>(k1 - 1)]});
    if (k1 == seg)
      break;
  }
  return p;
}
inline std::vector<int> part_of_row(const std::vector<Slot> &ps, int seg) {
  std::vector<int> o(static_cast<size_t>(seg));
  for (size_t i = 0; i < ps.size(); ++i)
    for (int k = ps[i].k0; k < ps[i].k1; ++k)
      o[static_cast<size_t>(k)] = static_cast<int>(i);
  return o;
}

inline bool hm_shape(const std::string &s, size_t at = 0) {
  return s.size() >= at + 5 && s[at + 2] == ':' && std::isdigit(static_cast<unsigned char>(s[at])) && std::isdigit(static_cast<unsigned char>(s[at + 1])) &&
         std::isdigit(static_cast<unsigned char>(s[at + 3])) && std::isdigit(static_cast<unsigned char>(s[at + 4]));
}
inline bool rows_in(const char *key, const std::string &s, const std::vector<std::string> &clock, int cap, int &k0, int &k1, std::string &err) {
  if (s.size() != 11 || !hm_shape(s) || s[5] != '-' || !hm_shape(s, 6)) {
    err = std::string(key) + ": 写成 HH:MM-HH:MM (如 10:00-10:30)";
    return false;
  }
  const std::string a = s.substr(0, 5), b = s.substr(6, 5);
  const int seg = static_cast<int>(clock.size());
  k0 = 0;
  while (k0 < seg && clock[static_cast<size_t>(k0)] < a)
    ++k0;
  k1 = k0;
  while (k1 < seg && clock[static_cast<size_t>(k1)] <= b)
    ++k1;
  if (k1 == k0) {
    err = std::string(key) + ": " + s + " 里没有行 (本层行末时刻 " + clock.front() + ", " + clock[1] + " … " + clock.back() + ")";
    return false;
  }
  if (cap > 0 && k1 - k0 > cap) {
    err = std::string(key) + ": " + s + " 有 " + std::to_string(k1 - k0) + " 行, 至多 " + std::to_string(cap) + " 行; 收窄时段";
    return false;
  }
  return true;
}
using rule::row_step;
// 全局统计行 u 开仓: 段末尾部 (清仓点越过收盘竞价前最后可成交锚点, Hold::opens) 的行回测不开仓, 观察里的标签统计同样不计
inline bool opens(int u, const ViewEnv &env) { return hold_on(env.ctx->hold, factor::geo_of(env.factor_scope.ft->seg)).opens(u); }

// 一段的 20 组每期超额 (行和 = Stat 的唯一累加 Sum, 与三级同分母)
inline std::vector<double> groups_of(const st::Sum &b) {
  std::vector<double> g(kGroups);
  for (int k = 0; k < kGroups; ++k)
    g[static_cast<size_t>(k)] = b.group_of(k);
  return g;
}

// ---- 参数校验与解析 ----
struct FactorSpec {
  fx::Expr e; // 具体式 (canon 含方向: 前导 '-' = 已整体取反)
  st::Frame frame = st::Frame::Cs;
  std::string label;                  // 候选名或规范式
  std::string arg;                    // 原参数
  bool cand = false, wrapped = false; // 是候选名 / 裸子式自动套了 CsRank
  std::string why;                    // 没成时折叠后留的一句
};

// factor 参数: 候选名 (取最佳权重, 含方向) / 根式 / 裸子式 (没套归一根的自动套 CsRank)
inline bool resolve_factor(const std::string &arg, const ViewEnv &env, FactorSpec &out, std::string &err) {
  const alpha::factors::FeatureTable &ft = *env.factor_scope.ft;
  std::string src = arg;
  out.arg = arg;
  out.cand = env.cand.has_value();
  if (out.cand) {
    if (!env.cand->error.empty()) {
      err = "factor: " + env.cand->error, out.why = env.cand->error;
      return false;
    }
    src = env.cand->expr;
  }
  std::string e0;
  if (!ft.parse_value(src, out.e, e0)) {
    err = std::string("factor: ") + (out.cand ? "" : "不是候选英文名, 按根式解析: ") + e0 + " (叶名用 find.leaves 查)", out.why = e0;
    return false;
  }
  if (const int r = out.e.root().op; !(r >= 0 && (fx::cs_root(r) || r == fx::kTsRoot))) {
    out.wrapped = true;
    src = fx::wrapped(out.e, fx::kCsRoots[0]);
    if (!ft.parse_value(src, out.e, e0)) {
      err = "factor: 套 CsRank 后不成: " + e0, out.why = e0;
      return false;
    }
  }
  if (!ft.check_root(out.e, out.frame, e0) || !(e0 = env.ctx->opened.closed_err(ft, out.e)).empty()) {
    err = std::string("factor: ") + (out.cand ? "" : "不是候选英文名, 按根式解析: ") + e0, out.why = e0;
    return false;
  }
  out.label = out.cand ? arg : out.e.canon;
  return true;
}

// 因子那一行: 因子 `名` → `具体式` (说明); origin = 候选名另写出处与方向 (view 的说明里已写, 不重复)
inline std::string factor_line(const FactorSpec &f, const char *tail, bool origin) {
  if (f.cand)
    return "因子 `" + f.arg + "` → `" + f.e.canon + "` (" + (origin ? std::string("候选名, 取最佳权重") + (f.e.neg ? "; 已整体取反" : "") + "; " : std::string()) + tail + ")";
  return "因子 `" + f.e.canon + "` (" + (f.wrapped ? "裸子式, 自动套 CsRank; " : "根式; ") + (f.e.neg ? "整体取反; " : "按原样排序; ") + tail + ")";
}

struct FeatureSpec {
  std::string raw;
  fx::Expr e;
  std::string err;
  int entry = -1; // 森林的纯表达式条目 (-1 = 解析失败没入森林)
};

inline std::vector<FeatureSpec> resolve_features(const std::vector<std::string> &xs, const ViewEnv &env) {
  const alpha::factors::FeatureTable &ft = *env.factor_scope.ft;
  std::vector<FeatureSpec> out;
  out.reserve(xs.size());
  for (const std::string &x : xs) {
    FeatureSpec &f = out.emplace_back(FeatureSpec{.raw = x});
    if (ft.parse_value(x, f.e, f.err))
      f.err = f.e.neg ? "前导 - (整体取反) 只用于因子, 表达式按原值看" : env.ctx->opened.closed_err(ft, f.e);
  }
  return out;
}

inline bool resolve_code(const std::string &arg, const ViewEnv &env, std::string &code, uint32_t &asset_id, std::string &err) {
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  const data::fund::PoolAxis &pa = env.factor_scope.libs[alpha::factors::label_lib(features::store::pool_id(env.factor_scope.pool))].axis;
  std::vector<std::string> cs{arg};
  for (int e = 0; e < rule::kExchCount; ++e)
    cs.push_back(code_ex(arg, static_cast<rule::Exch>(e)));
  for (const std::string &c : cs) {
    if (const size_t id = ax.find(c); id < ax.size() && pa.sub_of(static_cast<uint32_t>(id)) < pa.size()) {
      code = c, asset_id = static_cast<uint32_t>(id);
      return true;
    }
  }
  err = "code: 不在本股票池的池轴里 (" + base::thou(static_cast<double>(pa.size())) + " 只); 代码从 view 因子模式的 持仓 · 例图 里取";
  return false;
}

inline bool date_arg_ok(const Call &c, const char *k, std::string &err) {
  if (const std::string v = c.str(k); !v.empty() && !base::parse_ymd(v)) {
    err = std::string(k) + ": 日期写成 YYYY-MM-DD";
    return false;
  }
  return true;
}

// view 的日段 from / to (含两端, 不必是交易日): 落成评估域截取 FactorScope::clip0 / clip1
struct Window {
  std::string from, to;
  int ymd0 = 0, ymd1 = 99999999;
  std::string given() const { return from.empty() ? (to.empty() ? "" : "to") : to.empty() ? "from"
                                                                                          : "from / to"; } // 截取用的参数 (空 = 不截)
  std::string text() const { return (from.empty() ? "…" : from) + " ~ " + (to.empty() ? "…" : to); }
};
inline bool window_of(const Call &c, Window &w, std::string &err) {
  if (!date_arg_ok(c, "from", err) || !date_arg_ok(c, "to", err))
    return false;
  w.from = c.str("from"), w.to = c.str("to");
  w.ymd0 = w.from.empty() ? 0 : base::parse_ymd(w.from), w.ymd1 = w.to.empty() ? 99999999 : base::parse_ymd(w.to);
  if (w.ymd0 > w.ymd1) {
    err = "from / to: " + w.text() + " 须先后有序";
    return false;
  }
  return true;
}

} // namespace stream
} // namespace agent
