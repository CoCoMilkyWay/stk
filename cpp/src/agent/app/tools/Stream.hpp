#pragma once

// =============================================================================
// Stream — 观察核的公共件 (view / view_stock / view_book 共用): 格式与日期 / 统计 / 日内时段 / K 线直读 / 盘面标签 / 参数解析 / 分块流式观察核
// =============================================================================
//   run_stream (收计算句柄 Lease) = 森林作业 alpha::engine::ForestPass<LookProbes> 两拍: open_job (森林的需求 + 观察另加的) → 装载前核日段 (落成这一趟的统计日窗, 无关块不装)
//     → run_job (全核 DAG + Stat 进 LookP) → 块后钩子把段内的行交 ChunkView 原地归约 (零中间 [T][A] 平面搬运)
//   日段 = 评估域 (view 的 from / to 落成 FactorScope::clip0 / clip1, 由 span_of 截取, 预热在前); 各工具的入口与结果见 tools/<工具>/
// =============================================================================

#include "agent/app/Text.hpp"
#include "agent/app/lab/Lab.hpp"
#include "agent/app/tools/Tools.hpp"

#include "alpha/engine/Engine.hpp"
#include "base/Date.hpp"
#include "base/log/Profiler.hpp"
#include "data/fundamental/Axis.hpp"
#include "factor/expr/Expr.hpp"
#include "factor/stat/Fold.hpp"
#include "factor/stat/Host.hpp"
#include "factor/stat/Pos.hpp"
#include "math/Stat.hpp"
#include "rule/Bench.hpp"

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

namespace agent::app {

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
inline constexpr int kAllGroups = -2; // FactorSpec::only_end: 全部组的真持有格
inline constexpr int kTails = alpha::engine::kTails;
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
inline int day_index(const std::vector<base::Ymd> &dates, const char *key, const std::string &arg, std::string &err) {
  const size_t k = base::index(dates, base::parse_ymd(arg));
  if (k == dates.size()) {
    err = std::string(key) + ": " + arg + " 不是评估期 (" + base::dash(dates.front()) + " ~ " + base::dash(dates.back()) + ") 里的交易日";
    return -1;
  }
  return static_cast<int>(k);
}

inline float rank_of_r16(uint16_t rx) { return rx == st::kRankNone ? NAN : static_cast<float>(rx) / st::kRankMax; }
inline int group_of_r16(uint16_t rx) { return rx == st::kRankNone ? -1 : st::group_of(rx); }

// ---- 统计公共件 (通用的矩 / 分位 / 秩 / 相关见 math/Stat.hpp) ----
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
// 抽样行的步长: 至少 want, 且与每日行数 seg 互素 (有公因子时抽到的行只落在固定几个时段上)
inline int row_step(int want, int seg) {
  int s = std::max(1, want);
  while (std::gcd(s, seg) != 1)
    ++s;
  return s;
}
// 全局统计行 u 开仓: 段末尾部 (清仓点越过收盘竞价前最后可成交锚点, Hold::opens) 的行回测不开仓, 观察里的标签统计同样不计
inline bool opens(int u, const ViewEnv &env) { return hold_on(env.ctx->hold, factor::geo_of(env.fsc.ft->seg)).opens(u); }

// 一段的 20 组每期超额 (行和 = Stat 的唯一累加 Sum, 与三级同分母)
inline std::vector<double> groups_of(const st::Sum &b) {
  std::vector<double> g(kGroups);
  for (int k = 0; k < kGroups; ++k)
    g[static_cast<size_t>(k)] = b.group_of(k);
  return g;
}

// ---- K 线直读视图: 块的 K 线叶平面 (定位 = 字段表 alpha::engine::BCols, 全仓一处) 按列的 Tf 还原原值 (ts::raw), 零平面拷贝 ----
using alpha::engine::Bar;
using alpha::engine::Bar::Close, alpha::engine::Bar::High, alpha::engine::Bar::Low, alpha::engine::Bar::Volume, alpha::engine::Bar::Amount, alpha::engine::Bar::PreClose, alpha::engine::Bar::LimUp,
    alpha::engine::Bar::LimDn, alpha::engine::Bar::Ind, alpha::engine::Bar::Shares;
using BarMask = uint16_t;
inline constexpr BarMask bit(Bar b) { return static_cast<BarMask>(1u << static_cast<int>(b)); }
inline constexpr BarMask kViewBars = bit(Close) | bit(High) | bit(Low) | bit(Volume) | bit(Amount) | bit(PreClose) | bit(LimUp) | bit(LimDn) | bit(Ind) | bit(Shares); // 观察读的全部 (开盘不读)

struct Price {
  struct Binding {
    const float *v = nullptr;
    const uint8_t *m = nullptr;
    features::ts::TfId tf = features::ts::TfId::None;
  } b[alpha::engine::kBars];
  int A = 0, seg = 1, open = 0;

  Price(const alpha::engine::Block &blk, const alpha::engine::BCols &bc, BarMask mask, int open_) : A(blk.s.A), seg(blk.s.g.S), open(open_) {
    for (int i = 0; i < alpha::engine::kBars; ++i)
      if ((mask & (1u << i)) && bc.at[i].leaf != alpha::engine::kNoCol)
        if (const alpha::engine::Leaf *lf = blk.x.find(bc.at[i].leaf))
          b[i] = {lf->v.data(), lf->m.data(), bc.at[i].tf};
  }
  double operator()(Bar bar, int t, int a) const {
    const Binding &p = b[static_cast<int>(bar)];
    if (!p.v)
      return kNaN;
    const size_t k = static_cast<size_t>(t) * static_cast<size_t>(A) + static_cast<size_t>(a);
    return p.m[k] ? static_cast<double>(features::ts::raw(p.tf, p.v[k])) : kNaN;
  }
  bool traded(int t, int a) const { return !b[static_cast<int>(Volume)].v || (*this)(Volume, t, a) > 0.0; }
  // 行 t 的前收 (已除权; alpha::engine::BCols): 分钟层 = 本行 as-of 的前一交易日 L_1day 行 ⇄ 日层 = 上一行 (L_1day 行 D 的前收是 D+1 的)
  double pre(int t, int a) const {
    const double p = seg > 1 ? (*this)(PreClose, t, a) : t > 0 ? (*this)(PreClose, t - 1, a)
                                                               : kNaN;
    return p > 0.0 ? p : kNaN;
  }
};

// ---- 盘面标签 (只看块内同日行 [t - t%seg, t], 恒在当前块内) ----
enum class Tag : uint8_t { Open,
                           Last,
                           NearUp,
                           NearDn,
                           Up,
                           Down,
                           High,
                           Low,
                           Surge };
struct TagDef {
  const char *cn, *brief;
};
inline constexpr TagDef kTags[] = {{"竞价段 (09:15–09:30 的行)", "竞价"},
                                   {"尾盘最后一段", "尾盘"},
                                   {"近涨停 (收 ≥ 涨停价 × 0.995)", "近涨停"},
                                   {"近跌停 (收 ≤ 跌停价 × 1.005)", "近跌停"},
                                   {"当日涨 > 5%", "大涨"},
                                   {"当日跌 > 5%", "大跌"},
                                   {"日内高位 (当日高低区间 ≥ 0.8)", "高位"},
                                   {"日内低位 (≤ 0.2)", "低位"},
                                   {"放量 (≥ 当日此前有成交行均量 3 倍)", "放量"}};
inline constexpr int kTagCount = static_cast<int>(std::size(kTags));

struct Mark {
  uint32_t m = 0;
  double chg = kNaN, pos = kNaN;
  void set(Tag t) { m |= 1u << static_cast<int>(t); }
};
inline Mark mark_of(const Price &price, int t, int a) {
  const int seg = price.seg, k = t % seg, t0 = t - k;
  Mark r;
  const double c = price(Close, t, a);
  r.chg = c / price.pre(t, a) - 1.0;
  if (r.chg > 0.05)
    r.set(Tag::Up);
  if (r.chg < -0.05)
    r.set(Tag::Down);
  if (seg > 1 && k < price.open)
    r.set(Tag::Open);
  if (seg > 1 && k >= seg - part_rows(seg, price.open))
    r.set(Tag::Last);
  if (c >= price(LimUp, t, a) * 0.995)
    r.set(Tag::NearUp);
  if (c <= price(LimDn, t, a) * 1.005)
    r.set(Tag::NearDn);
  double hi = -INFINITY, lo = INFINITY, vs = 0.0;
  int vn = 0;
  for (int u = t0; u <= t; ++u) {
    if (price.traded(u, a))
      hi = std::fmax(hi, price(High, u, a)), lo = std::fmin(lo, price(Low, u, a));
    if (const double v = price(Volume, u, a); u < t && v > 0.0)
      vs += v, ++vn;
  }
  if (hi > lo && std::isfinite(c)) {
    r.pos = (c - lo) / (hi - lo);
    if (r.pos >= 0.8)
      r.set(Tag::High);
    if (r.pos <= 0.2)
      r.set(Tag::Low);
  }
  if (vn >= 3 && vs > 0.0 && price(Volume, t, a) >= 3.0 * vs / vn)
    r.set(Tag::Surge);
  return r;
}

// ---- 参数校验与解析 ----
// 缺叶 (限定名不在字段表) 写成一句 "没有叶 名"; 其余照解析器原话 (无点的名字多半是参数键写错, 原话带键的提示)
inline bool parse_concrete(const alpha::engine::FeatureTable &ft, const std::string &src, fx::Expr &e, std::string &err) {
  fx::FeatureLookup fl = ft.lookup();
  std::string missing;
  fl.feature = [base = fl.feature, &missing](std::string_view code) {
    const fx::FeatureState s = base(code);
    if (s == fx::FeatureState::Missing)
      missing = code;
    return s;
  };
  if (!fx::parse(src, fl, ft.seg, e, err)) {
    if (missing.find('.') != std::string::npos)
      err = "没有叶 " + missing;
    return false;
  }
  if (e.is_template()) {
    err = "含自由参数 (裸 d / k / k2 / h / w): 观察只接具体式, 参数写成数字 (h 写持有期 token, w 写 [数字, …])";
    return false;
  }
  return true;
}

struct FactorSpec {
  fx::Expr e; // 具体式 (canon 含方向: 前导 '-' = 已整体取反)
  st::Frame frame = st::Frame::Cs;
  std::string label;                  // 候选名或规范式
  std::string arg;                    // 原参数
  bool cand = false, wrapped = false; // 是候选名 / 裸子式自动套了 CsRank
  bool cells = false;                 // 要真持有的格 (行核 walk 时同出)
  int only_end = -1;                  // 格的范围: kAllGroups = 全部组, -1 = 两端, 0 = kTop, 1 = kBot
  std::string why;                    // 没成时折叠后留的一句
};

// factor 参数: 候选名 (取最佳权重, 含方向) / 根式 / 裸子式 (没套归一根的自动套 CsRank)
inline bool resolve_factor(const std::string &arg, const ViewEnv &env, FactorSpec &out, std::string &err) {
  const alpha::engine::FeatureTable &ft = *env.fsc.ft;
  std::string src = arg;
  out.arg = arg;
  const auto it = env.cands.find(arg);
  out.cand = it != env.cands.end();
  if (out.cand) {
    if (!it->second.error.empty()) {
      err = "factor: " + it->second.error, out.why = it->second.error;
      return false;
    }
    src = it->second.expr;
  }
  std::string e0;
  if (!parse_concrete(ft, src, out.e, e0)) {
    err = std::string("factor: ") + (out.cand ? "" : "不是候选英文名, 按根式解析: ") + e0 + " (叶名用 find.leaves 查)", out.why = e0;
    return false;
  }
  if (const int r = out.e.root().op; !(r >= 0 && (fx::cs_root(r) || r == fx::kTsRoot))) {
    out.wrapped = true;
    src = fx::wrapped(out.e, fx::kCsRoots[0]);
    if (!parse_concrete(ft, src, out.e, e0)) {
      err = "factor: 套 CsRank 后不成: " + e0, out.why = e0;
      return false;
    }
  }
  if (!fx::root_frame(out.e, ft.seg, out.frame, e0) || !ft.check_grid(out.e, e0) || !(e0 = env.opened.closed_err(ft, out.e)).empty()) {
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

inline bool resolve_features(const std::vector<std::string> &xs, const ViewEnv &env, std::vector<FeatureSpec> &out) {
  const alpha::engine::FeatureTable &ft = *env.fsc.ft;
  bool any = false;
  for (const std::string &x : xs) {
    FeatureSpec f{.raw = x};
    if (parse_concrete(ft, x, f.e, f.err))
      f.err = f.e.neg ? "前导 - (整体取反) 只用于因子, 表达式按原值看" : env.opened.closed_err(ft, f.e);
    any |= f.err.empty();
    out.push_back(std::move(f));
  }
  return any;
}

inline bool resolve_code(const std::string &arg, const ViewEnv &env, std::string &code, uint32_t &asset_id, std::string &err) {
  const data::fundamental::AssetAxis &ax = data::fundamental::asset_axis();
  const data::fundamental::PoolAxis &pa = env.fsc.libs[alpha::engine::label_lib(features::store::pool_id(env.fsc.pool))].axis;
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

// ---- 分块流式观察核: 装载前核日期 → 跳过无关块 → 块内全核 DAG + Stat → 原地归约 ----
struct HeldCell {
  int t = 0, a = 0; // t = 块内行, a = 池轴列
  int g = 0;        // 组号 (已定向)
  float ret = 0.f;  // 做多收益 (续持取名义值)
};

struct ChunkView {
  const alpha::engine::Job &job;
  const alpha::engine::Block &blk;
  const alpha::engine::BCols &bm;
  const std::vector<base::Ymd> &dates;                // stat_dates
  int u0 = 0, t_lo = 0, t_hi = 0;                     // 本块落在日段内的统计行 [t_lo, t_hi) 对应全局统计行 u0 + (t - t_lo)
  const uint16_t *rx = nullptr;                       // [blk.T][A] 已定向 (高 = 做多端)
  std::span<const st::Row> rows;                      // [t_hi - t_lo] 已定向 (含尾部 Row::tail)
  std::span<const std::vector<HeldCell>> cells;       // [t_hi - t_lo] 真持有的格 (行内 a 升序; 不要格 = 空)
  std::span<const factor::check::Plane *> feature_pl; // 与 features 对齐 (坏式或解析失败为 nullptr)
  int w0 = 0, w1 = 0;                                 // 日段的全局统计行 [w0, w1) (抽样步长按它定)
  int w_rows() const { return w1 - w0; }
};

// 本行 (cells = ChunkView::cells 的一行) 里格 a 在全截面分组 (rx 已定向) 下真持有的那一格 (组号 + 做多收益, 续持取名义值); 没持有 = nullptr.
//   格由行核 walk 时同出 (Stat 仓位感知唯一出口 factor/stat/Pos.hpp cell), 这里只查
inline const HeldCell *held_cell(const std::vector<HeldCell> &cells, int a) {
  const auto it = std::lower_bound(cells.begin(), cells.end(), a, [](const HeldCell &c, int x) { return c.a < x; });
  return it == cells.end() || it->a != a ? nullptr : &*it;
}

// 一行的超额基准 = 池基准 (契约 Label::mk: 标签有效格的做多收益均值, 与因子无关); 有因子时行不 ok (rIC 不可算) = NaN
inline float market_of(const ChunkView &cv, int t) {
  const float mk = cv.blk.y.labels[0]->mk[static_cast<size_t>(t)];
  if (cv.rows.empty())
    return mk;
  const int r = t - cv.t_lo;
  assert(r >= 0 && r < static_cast<int>(cv.rows.size()) && "行须在本块的日段内");
  return cv.rows[static_cast<size_t>(r)].ok ? mk : NAN;
}

// 观察流的因子根探针 (块级, alpha::engine::ForestPass 进, 只 CPU): 本块统计行的 Row (已定向, 含尾部) + rx + 真持有的格
//   (cells 时; 行核 walk 时同出 sink.cell, 不另走链)
struct LookP : alpha::engine::ProbeBase {
  static constexpr uint8_t need(bool) { return alpha::engine::kNeedRows | alpha::engine::kNeedRx; }
  static constexpr bool kCells = true;
  bool want = false; // 要真持有的格
  int only = -1;     // 格的范围 (FactorSpec::only_end)
  int t_lo = 0;
  std::vector<st::Row> rows;                // [本块统计行]
  std::vector<std::vector<HeldCell>> cells; // [本块统计行] (不要格 = 空)
  const uint16_t *rx = nullptr;             // [blk.T][A] 已定向 (高 = 做多端)
  static constexpr alpha::engine::Bytes scratch(int) { return {.cell = sizeof(HeldCell), .row = sizeof(st::Row)}; }
  void open(const alpha::engine::Ctx &c) {
    const st::Span &s = c.b.s;
    t_lo = s.t_lo;
    rows.assign(static_cast<size_t>(s.t_hi() - s.t_lo), {});
    cells.assign(want ? rows.size() : 0, {});
  }
  void row(int, int t, const st::Row &r) { rows[static_cast<size_t>(t - t_lo)] = r; }
  void cell(int, int t, int a, int g, const st::Pos &p, const float *y) { // 观察只一个持有期; 行内格按 a 升序到 (同行同线程)
    if (want && (only == kAllGroups || (only < 0 ? g == st::end_group(st::kTop) || g == st::end_group(st::kBot) : g == st::end_group(only))))
      cells[static_cast<size_t>(t - t_lo)].push_back({t, a, g, st::ret_at(p, 0, y)});
  }
  void close(const alpha::engine::Ctx &, const alpha::engine::RootView &v) {
    rx = v.rx;
    for (size_t r = 0; r < cells.size(); ++r) // 行不 ok (rIC 不可算) 不收格
      if (!rows[r].ok)
        cells[r].clear();
  }
};
using LookProbes = alpha::engine::Probes<LookP>;

// 观察的根 (因子 factor / 表达式 features) + 对需求的另加: K 线叶 bars / 前后带 front · back (日) / 每格宿主工作量 work (字节)
struct StreamCfg {
  const FactorSpec *factor = nullptr;
  std::vector<FeatureSpec> *features = nullptr;
  BarMask bars = 0;
  int front = 0, back = 0;
  double work = 0.0;
};

// 观察核 = 森林作业 (alpha::engine::ForestPass<LookProbes>: 因子根 0 / 1 + 表达式的纯表达式根; 恒 CPU) 两拍:
//   open_job (森林的 need 并上 cfg 的另加) → range_fn(作业, 统计日, 段) 核定统计日段 [s_lo, s_hi) = 这一趟的统计日窗 (只装与它相交的块) → run_job, 块后钩子只把段内的行交给 chunk_fn;
//   作业留在 job. 返回: Ok = 跑完 (body 由调用方填); Empty / Broken = 正常输入错误 (err 已填); Cancel / Stale = 中断
template <class RangeFn, class ChunkFn>
alpha::engine::Rc run_stream(const ViewEnv &env, alpha::engine::Lease &F, const StreamCfg &cfg, std::vector<base::Ymd> &stat_dates, alpha::engine::Job &job,
                             std::string &err, RangeFn &&range_fn, ChunkFn &&chunk_fn) {
  TRACE_N("AgentViewStream");
  const alpha::engine::FeatureTable &ft = *env.fsc.ft;
  const alpha::engine::BCols &bm = ft.b;
  alpha::engine::Roots rs;
  if (cfg.factor)
    rs.add(ft, {cfg.factor->e.canon, cfg.factor->frame, st::Ret::Excess});
  if (cfg.features)
    for (FeatureSpec &f : *cfg.features)
      if (f.err.empty())
        f.entry = rs.add_plain(f.e);
  alpha::engine::ForestPass<LookProbes> p(env.fsc, rule::Holds::of({env.ctx->hold}), std::move(rs), [&](LookProbes &q) {
    LookP &lp = q.at<LookP>();
    lp.want = cfg.factor->cells, lp.only = cfg.factor->only_end;
  });
  alpha::engine::Need n = p.need();
  for (int b = 0; b < alpha::engine::kBars; ++b)
    if (const alpha::engine::LeafId id = bm.at[b].leaf; (cfg.bars & (1u << b)) && id != alpha::engine::kNoCol && std::ranges::find(n.x, id) == n.x.end())
      n.x.push_back(id);
  n.bands = {std::max(n.bands.front, cfg.front), std::max(n.bands.back, cfg.back)};
  n.work += cfg.work;
  if (const alpha::engine::Rc rc = alpha::engine::open_job(F, env.fsc, std::move(n), job); rc != alpha::engine::Rc::Ok) {
    err = "没算成: " + job.why;
    return rc;
  }
  stat_dates = job.dm.stat_dates();
  size_t s_lo = 0, s_hi = stat_dates.size();
  if (!range_fn(std::as_const(job), stat_dates, s_lo, s_hi, err))
    return alpha::engine::Rc::Empty;
  assert(s_lo < s_hi && s_hi <= stat_dates.size());

  const LookP *fp = cfg.factor ? &p.probes(0).at<LookP>() : nullptr;
  const auto tap = [&](const alpha::engine::Block &blk) {
    std::vector<const factor::check::Plane *> feature_pl;
    if (cfg.features)
      for (FeatureSpec &f : *cfg.features) {
        if (f.entry >= 0)
          if (std::string why = p.why(f.entry, alpha::engine::Rc::Ok, job); !why.empty())
            f.err = std::move(why);
        feature_pl.push_back(f.entry >= 0 && f.err.empty() ? p.plane(F, f.entry) : nullptr);
      }
    const st::Span &span = blk.s;
    const int t_lo = span.t_lo, n_stat = span.t_hi() - t_lo;
    const int w0 = static_cast<int>(s_lo) * ft.seg, w1 = static_cast<int>(s_hi) * ft.seg, u_lo = blk.u_lo();
    const int c0 = std::max(0, w0 - u_lo), c1 = std::min(n_stat, w1 - u_lo);
    assert(c0 < c1 && "只装与日段相交的块");
    const size_t n_in = static_cast<size_t>(c1 - c0);
    const std::span<const st::Row> rows = fp ? std::span<const st::Row>(fp->rows).subspan(static_cast<size_t>(c0), n_in) : std::span<const st::Row>{};
    const std::span<const std::vector<HeldCell>> cells =
        fp && fp->want ? std::span<const std::vector<HeldCell>>(fp->cells).subspan(static_cast<size_t>(c0), n_in) : std::span<const std::vector<HeldCell>>{};
    chunk_fn(ChunkView{job, blk, bm, stat_dates, u_lo + c0, t_lo + c0, t_lo + c1, fp ? fp->rx : nullptr, rows, cells, feature_pl, w0, w1});
  };
  const alpha::engine::Rc rc = alpha::engine::run_job(F, job, p, tap, alpha::engine::Days{s_lo, s_hi});
  if (rc == alpha::engine::Rc::Broken)
    err = "因子没算成: " + p.why(0, rc, job);
  else if (rc == alpha::engine::Rc::Stale)
    err = std::string("没算成: ") + alpha::engine::kStaleMsg;
  return rc;
}
// 统计日段 = 评估域全段
template <class ChunkFn>
alpha::engine::Rc run_stream(const ViewEnv &env, alpha::engine::Lease &F, const StreamCfg &cfg, std::vector<base::Ymd> &stat_dates, alpha::engine::Job &job, std::string &err, ChunkFn &&chunk_fn) {
  return run_stream(
      env, F, cfg, stat_dates, job, err,
      [](const alpha::engine::Job &, const std::vector<base::Ymd> &ds, size_t &lo, size_t &hi, std::string &) {
        lo = 0, hi = ds.size();
        return true;
      },
      std::forward<ChunkFn>(chunk_fn));
}

// 块内逐格超额对数步长 = 本格对数步长 − 池等权基准一步的对数 (rule/Bench.hpp, 门控 = 池内 ∧ 当日至此已有成交; F.S.ex 全核并行; view 因子模式的对照与开仓前后)
inline std::vector<float> block_excess_steps(base::exec::ForkJoin &ex, const alpha::engine::Block &blk, const Price &price, int u_blk0) {
  const int T = blk.s.T, A = blk.s.A, seg = blk.s.g.S;
  std::vector<float> e(static_cast<size_t>(T) * static_cast<size_t>(A));
  ex.rows(T, [&](int t0, int t1, int) {
    std::vector<double> stp(static_cast<size_t>(A));
    for (int t = t0; t < t1; ++t) {
      rule::BenchStep m;
      const size_t base = static_cast<size_t>(t) * static_cast<size_t>(A);
      const int u = u_blk0 + t;
      for (int a = 0; a < A; ++a) {
        const double c = price(Close, t, a);
        const double b = t % seg == 0 ? (seg == 1 && u <= 0 ? kNaN : price.pre(t, a)) : price(Close, t - 1, a);
        stp[static_cast<size_t>(a)] = c > 0.0 && b > 0.0 ? std::log(c / b) : kNaN;
        if (blk.y.gate[base + static_cast<size_t>(a)])
          m.add(c, b);
      }
      const double mk = std::log1p(m.ret());
      for (int a = 0; a < A; ++a)
        e[base + static_cast<size_t>(a)] = static_cast<float>((std::isfinite(stp[static_cast<size_t>(a)]) ? stp[static_cast<size_t>(a)] : 0.0) - mk);
    }
  });
  return e;
}

inline double cum_step(const std::vector<float> &e, int A, int a, int t0, int to) {
  double s = 0.0;
  for (int u = std::min(t0, to) + 1; u <= std::max(t0, to); ++u)
    s += e[static_cast<size_t>(u) * static_cast<size_t>(A) + static_cast<size_t>(a)];
  return s;
}

} // namespace stream
} // namespace agent::app
