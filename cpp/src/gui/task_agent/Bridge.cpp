// Bridge — 见头文件. 评估路径调 SearchFactor / RunFactor, CMake 列入 MATH_PRECISE 源.
#include "gui/task_agent/Bridge.hpp"
#include "gui/task_agent/Async.hpp"
#include "gui/task_agent/Config.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Bay.hpp"

#include "factor/Expr.hpp"
#include "factor/GpuRun.hpp"
#include "factor/Search/Config.hpp"
#include "factor/Stat/Roll.hpp"
#include "features/Storage/FeatureLevels.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "fundamental/AssetAxis.hpp"
#include "gui/engine/File.hpp"
#include "gui/engine/Load.hpp"
#include "gui/util/PoolTip.hpp"
#include "misc/date.hpp"
#include "orders/OrdersDay.hpp"
#include "shared/Progress.hpp"
#include "shared/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace GUI::Agent {

static_assert(kEvalYears == Engine::kEvalYears);

namespace {

namespace fx = factor::expr;
namespace fs = factor::stat;
namespace fsearch = factor::search;
using text::num;

Engine::FactorLevelId level_id(int level) {
  assert(level >= 0 && static_cast<size_t>(level) < Engine::kFactorLevelCount);
  return static_cast<Engine::FactorLevelId>(level);
}

std::shared_ptr<const Engine::FeatureTable> table(const SharedData &data, int level) {
  return Engine::table_of(data.feature, level_id(level));
}

Engine::FactorDir candidates(const Scope &sc, bool test) {
  return {.file = disk::AgentFactorFile, .log = disk::RunAgentSearchLog, .key = catalog::key(sc, test)};
}

std::optional<Engine::FactorScope> fscope_of(const SharedData &data, const std::shared_ptr<const Engine::FeatureTable> &ft, const Scope &sc) {
  Engine::FactorScope fsc;
  if (!Engine::MakeFactorScope(data, ft, sc.pool, sc.years, /*gpu=*/false, fsc))
    return std::nullopt;
  return fsc;
}

const FeatureMetadata &meta_of(const Engine::FeatureTable &ft, const Engine::FeatCol &c) { return ft.feature->meta(c.tier).features[c.level][c.col]; }

std::string family_of(const FeatureMetadata &m) {
  const std::string_view f = m.file, pre = "features/Node/", ext = ".hpp";
  assert(f.starts_with(pre) && f.ends_with(ext) && "节点文件在 features/Node/ 下");
  return std::string(f.substr(pre.size(), f.size() - pre.size() - ext.size()));
}

Src src_of(const Engine::FeatCol &c) { return c.tier == TierId::Lob ? Src::Lob : Src::Bar; }

constexpr const char *kTfDef[] = {"", "sign(x)·ln(1+|x|)", "asinh(x)", "tanh(x)", "sign(x)·√|x|"};
static_assert(std::size(kTfDef) == static_cast<size_t>(ts::TfId::kCount));

bool measure_word(const std::string &w) {
  return w == "amt" || w == "vol" || w == "n" || w == "all" || std::any_of(w.begin(), w.end(), [](char ch) { return ch >= '0' && ch <= '9'; });
}

Opened opened_of(const Engine::FeatureTable &ft, const Scope &sc, bool has_lob) {
  Opened o{.lob_open = sc.lob, .has_lob = has_lob};
  const Open &pick = sc.leaves_of(Engine::factor_level(ft.lv).name);
  o.leaves.assign(ft.x.leaves.size(), 0);
  for (size_t i = 0; i < ft.x.leaves.size(); ++i) {
    const Engine::FeatCol &l = ft.x.leaves[i];
    if (l.allowed && sc.has(src_of(l)) && (src_of(l) != Src::Lob || has_lob) && pick.has(l.code))
      o.leaves[i] = 1;
  }
  o.ops.assign(std::size(fx::kOps), 0);
  for (size_t i = 0; i < std::size(fx::kOps); ++i)
    o.ops[i] = sc.ops.has(fx::kOps[i].name) && !fx::layer_ok(fx::kOps[i], ft.seg); // 本层退化的算子不开放

  return o;
}

// 竞价段行数
int open_of(const std::vector<std::string> &clock) {
  if (clock.size() == 1)
    return 0;
  const int n = static_cast<int>(std::count_if(clock.begin(), clock.end(), [](const std::string &c) { return c <= "09:30"; }));
  assert(n >= 1 && clock[static_cast<size_t>(n - 1)] == "09:30");
  return n;
}

// 同式键: 截面根 CsRank / CsNormRank / CsZ 互换不改截面排序与分组
std::string twin_of_expr(const fx::Expr &e) {
  const fx::Node &r = e.root();
  return fx::cs_root(r.op) ? "Cs:" + fx::to_string(e, r.args[0]) : e.canon;
}

// 评估期两档缓存 (仅 Bar 库 / 含 Lob 库): bind 时各算至多一次, 扫上百个因子文件零重复 span_of
struct Period {
  std::string pool;
  misc::Ymd start = 0, end = 0;
  int days = 0;
  bool same(const std::string &p, misc::Ymd s, misc::Ymd e, int n) const { return days > 0 && p == pool && s == start && e == end && n == days; }
  std::string text() const { return misc::dash(start) + " ~ " + misc::dash(end) + ", " + std::to_string(days) + " 天"; }
};

// out 非空: 另交回评估域 (Desk::bind 取评估期交易日与池轴代码)
Period period_of(const std::optional<Engine::FactorScope> &fsc, const Engine::FeatureTable &ft, const std::vector<Engine::LeafId> &leaves, Engine::Domain *out = nullptr) {
  Period s;
  if (!fsc)
    return s;
  Engine::Domain dm;
  std::string why;
  if (!Engine::span_of(ft, *fsc, leaves, SIZE_MAX, dm, why))
    return s;
  s.pool = fsc->pool, s.start = dm.first(), s.end = dm.dates.back(), s.days = static_cast<int>(dm.stat_days());
  if (out)
    *out = std::move(dm);
  return s;
}

struct SpanCache {
  Period bar_only, with_lob;
  bool has_lob = false; // 本层有 lob 叶且 lob 库与标签库有共同落盘日 (否则 lob 叶一律不开放)

  SpanCache(const std::optional<Engine::FactorScope> &fsc, const Engine::FeatureTable &ft) {
    bar_only = period_of(fsc, ft, {});
    for (size_t i = 0; i < ft.x.leaves.size(); ++i)
      if (ft.x.leaves[i].allowed && ft.x.leaves[i].tier == TierId::Lob) {
        with_lob = period_of(fsc, ft, {static_cast<Engine::LeafId>(i)});
        has_lob = with_lob.days > 0;
        break;
      }
  }
  const Period &for_expr(const Engine::FeatureTable &ft, const fx::Expr &e) const {
    if (has_lob)
      for (const fx::Node &n : e.nodes)
        if (n.op < 0 && !n.target && ft.x.find(n.feat)->tier == TierId::Lob)
          return with_lob;
    return bar_only;
  }
};

using Fails = std::map<std::string, std::string>;

// fee / cost = Config 费率与成本口径 (净多空扣口径那一段的换手成本 + 税佣; stat 没装该段 → 固定段)
Result result_of(const Engine::FeatureTable &ft, const SpanCache &spans, const Opened &open, const Engine::FactorDir &dir, const std::string &file, HoldId hold,
                 const Fee &fee, const CostSpec &cost, const Fails &fails) {
  std::vector<Engine::FactorRow> rows;
  Engine::ScanFactorFile(dir, file, ft, rows);
  assert(!rows.empty());
  const Engine::FactorRow &r0 = rows.front();
  Result r{.file = r0.file, .name = r0.name_en, .name_cn = r0.name_cn, .tmpl = r0.tmpl, .note = r0.note, .ret = r0.ret};
  bool opened = true;
  Period now;
  if (!r0.tmpl.empty()) {
    const fx::Expr te = ft.reparse(r0.tmpl);
    r.ops = te.n_ops;
    r.twin = twin_of_expr(te);
    now = spans.for_expr(ft, te);
    opened = open.all_open(ft, te);
  }
  bool fresh = true;
  const auto mk = std::find_if(r0.searched.begin(), r0.searched.end(), [&](const Engine::SearchMark &m) { return m.hold == hold; });
  if (mk != r0.searched.end())
    fresh = now.same(now.pool, mk->start_date, mk->end_date, mk->days);
  if (const auto it = fails.find(r.file); it != fails.end())
    r.error = "Search 放弃: " + it->second;
  bool run = true;
  for (const Engine::FactorRow &w : rows) {
    if (!w.error.empty()) {
      if (r.error.empty())
        r.error = w.error;
      continue;
    }
    if (w.expr.empty())
      continue;
    run = run && w.has_stat;
    if (w.has_stat)
      fresh = fresh && now.same(w.scope.pool, w.scope.start_date, w.scope.end_date, w.scope.days);
    Weight x{.expr = w.expr, .sign = w.sign, .hold_src = w.hold_src};
    const fs::Roll *rl = Engine::RowRoll(w, hold);
    x.has = rl != nullptr;
    if (rl) {
      const fs::HoldStat *h = w.find_hold(hold);
      assert(h && "RowRoll 非空须有该持有期的 HoldStat");
      const fs::Ends &c = w.turn_of(*h).lv[0];
      x.score = fs::score_of(*rl);
      x.ric = h->ric.mean, x.mono = h->mono;
      x.lng = fs::end_period(*h, fs::kTop), x.sht = -fs::end_period(*h, fs::kBot);
      const AmtId amt = amt_in(w.lob, cost.amt) ? cost.amt : kAmtFixed;
      x.gross = fs::ls_period(*h), x.net = fs::net_ls_period(*h, c, amt, fee), x.cost = x.gross - x.net;
      x.turn = fs::turn_annual(*h, c);
      assert(h->n_all > 0 && "有滚动窗须有统计行");
      const auto vol = [&](int s) { return fs::per_period(*h, 0.5 * (c.e[fs::kTop].vol(static_cast<Side>(s)) + c.e[fs::kBot].vol(static_cast<Side>(s)))); };
      x.buy = vol(kBuy), x.sell = vol(kSell);
      x.impact = fee.impact;
      x.inpool = static_cast<double>(h->cap) * fs::kGroups;
      double mid = 0.0;
      for (const float g : h->grp)
        mid += g / static_cast<double>(fs::kGroups);
      for (const float g : h->grp)
        x.grp.push_back(g - mid);
      for (const Engine::YearStat &y : *w.find_years(hold))
        x.years.push_back({y.year, y.ric, y.wins ? y.med : std::numeric_limits<double>::quiet_NaN(), y.turn});
    }
    r.ws.push_back(std::move(x));
  }
  std::stable_sort(r.ws.begin(), r.ws.end(), [](const Weight &a, const Weight &b) { return a.has != b.has ? a.has : a.score > b.score; });
  r.visible = fresh && r.ops <= kMaxOps && opened && r.ret == fs::Ret::Excess; // agent 全程超额口径: 正式库里人切成绝对的因子不进它的视野
  const bool null = r.ws.empty() ? mk != r0.searched.end() : run;
  r.verdict = !r.error.empty() ? Verdict::Broken : r.best() ? Verdict::Weights
                                               : null       ? Verdict::Null
                                                            : Verdict::Pending;
  return r;
}

void sort_results(std::vector<Result> &v) {
  std::stable_sort(v.begin(), v.end(), [](const Result &a, const Result &b) {
    const Weight *x = a.best(), *y = b.best();
    return (x != nullptr) != (y != nullptr) ? x != nullptr : x && x->score > y->score;
  });
}

std::vector<Result> scan(const Engine::FeatureTable &ft, const SpanCache &spans, const Opened &open, const Engine::FactorDir &dir, HoldId hold, const Fee &fee, const CostSpec &cost,
                         const Fails &fails) {
  std::vector<Result> out;
  for (const std::string &file : dir.files())
    out.push_back(result_of(ft, spans, open, dir, file, hold, fee, cost, fails));
  sort_results(out);
  return out;
}

} // namespace

std::string Opened::closed_err(const Engine::FeatureTable &ft, const fx::Expr &e) const {
  std::vector<std::string_view> seen;
  std::string ls, os;
  for (const fx::Node &x : e.nodes) {
    if (has(ft, x))
      continue;
    const std::string_view name = x.op >= 0 ? std::string_view(fx::kOps[x.op].name) : std::string_view(x.feat);
    if (std::ranges::contains(seen, name))
      continue;
    seen.push_back(name);
    if (x.op >= 0) {
      os += (os.empty() ? "" : ", ") + std::string(name);
    } else {
      const Src s = src_of(*ft.x.find(name));
      const char *why = s != Src::Lob ? "" : !has_lob ? " (lob 特征库在本层未建或无落盘)"
                                         : !lob_open  ? " (lob 来源未开放)"
                                                      : "";
      ls += (ls.empty() ? "" : ", ") + std::string(name) + why;
    }
  }
  if (ls.empty() && os.empty())
    return {};
  return "用了本会话未开放的" + (ls.empty() ? "" : " 叶: " + ls + ";") + (os.empty() ? "" : " 算子: " + os + ";") + " 只能用系统提示特征表与算子表里列的";
}

// =============================================================================
// 叶词
// =============================================================================
std::pair<std::string, std::vector<std::string>> LeafWords(const std::string &code) {
  const size_t dot = code.find('.', code.find('.') + 1);
  assert(dot != std::string::npos && "叶名 = 档.层.列");
  std::vector<std::string> ws;
  for (size_t a = dot + 1, b; a <= code.size(); a = b + 1) {
    b = std::min(code.find('_', a), code.size());
    ws.push_back(code.substr(a, b - a));
  }
  return {code.substr(0, dot), ws};
}

namespace {
std::string leaf_kin(const std::string &code) {
  const auto [g, ws] = LeafWords(code);
  std::string s = g + ".";
  for (size_t k = 0; k < ws.size(); ++k)
    s += (k ? "_" : "") + (measure_word(ws[k]) ? std::string("*") : ws[k]);
  return s;
}
} // namespace

std::string LeafCol(const std::string &code) { return code.substr(code.find('.', code.find('.') + 1) + 1); }

std::vector<std::vector<const Leaf *>> KinGroups(const std::vector<const Leaf *> &ls) {
  std::vector<std::vector<const Leaf *>> gs;
  std::unordered_map<std::string_view, size_t> at;
  for (const Leaf *l : ls)
    if (const auto [it, fresh] = at.try_emplace(l->kin, gs.size()); fresh)
      gs.push_back({l});
    else
      gs[it->second].push_back(l);
  return gs;
}

std::string KinName(const std::vector<const Leaf *> &g) {
  const size_t W = LeafWords(g.front()->code).second.size();
  std::vector<std::vector<std::string>> at(W);
  for (const Leaf *l : g) {
    const std::vector<std::string> ws = LeafWords(l->code).second;
    assert(ws.size() == W && "同组叶词数相同");
    for (size_t k = 0; k < W; ++k)
      if (std::find(at[k].begin(), at[k].end(), ws[k]) == at[k].end())
        at[k].push_back(ws[k]);
  }
  size_t all = 1;
  for (const std::vector<std::string> &v : at)
    all *= v.size();
  if (all != g.size())
    return text::join(g, ", ", [](const Leaf *l) { return LeafCol(l->code); });
  return text::join(at, "_", [](const std::vector<std::string> &v) { return v.size() > 1 ? "{" + text::join(v, ",") + "}" : v.front(); });
}

// =============================================================================
// 候选结局: 最佳权重与成文
// =============================================================================
const Weight *Result::best() const {
  const auto it = std::find_if(ws.begin(), ws.end(), [](const Weight &w) { return w.has && std::isfinite(w.score); });
  return it != ws.end() ? &*it : ws.empty() || !ws.front().has ? nullptr
                                                               : &ws.front();
}

namespace {
const char *sign_cn(int sign) { return sign < 0 ? "负" : "正"; } // 权重符号: 负 = 因子已整体取反
} // namespace

std::string Text(const Weight &w) {
  if (!w.has)
    return "无该持有期统计";
  char b[192];
  std::snprintf(b, sizeof(b), "中位 %s %.4f · 全期 mono %.3f · 每期毛多空 %+.2fbp · 每期净多空 %+.2fbp · 年换手 %.0f 倍", fs::kTargetName, w.score, w.mono, w.gross * 1e4,
                w.net * 1e4, w.turn);
  return b;
}

std::string Fills(const std::string &tmpl, const std::string &expr) {
  const std::string whole = "`" + expr + "`";
  std::string s;
  size_t i = 0, j = 0;
  while (i < tmpl.size() && j < expr.size()) {
    if (tmpl[i] == expr[j]) {
      ++i, ++j;
      continue;
    }
    const size_t e = expr.find_first_of(",)", j);
    if (expr[j] != '=' || (tmpl[i] != ',' && tmpl[i] != ')') || e == std::string::npos)
      return whole;
    size_t k = i;
    while (k > 0 && std::isalnum(static_cast<unsigned char>(tmpl[k - 1])))
      --k;
    s += (s.empty() ? "" : ", ") + tmpl.substr(k, i - k) + expr.substr(j, e - j);
    j = e;
  }
  if (i != tmpl.size() || j != expr.size())
    return whole;
  return s.empty() ? "(即模板)" : s;
}

std::string SignLine(const Result &r) {
  const Weight *w = r.best();
  return w ? std::string("符号: ") + sign_cn(w->sign) : std::string();
}

std::string Brief(const Result &r) {
  switch (r.verdict) {
  case Verdict::Unstaged:
  case Verdict::Broken:
    return std::string(def(r.verdict).cn) + ": " + r.error;
  case Verdict::Weights:
    return std::to_string(r.ws.size()) + " 个权重, 最佳 " + Text(*r.best());
  case Verdict::Null:
  case Verdict::Pending:
    return def(r.verdict).cn;
  }
  return {};
}

std::string Detail(const Result &r) {
  if (!r.visible && r.verdict != Verdict::Unstaged && r.verdict != Verdict::Broken)
    return "- 统计不在当前评估期上 (不可比), 不作数\n";
  switch (r.verdict) {
  case Verdict::Unstaged:
  case Verdict::Broken:
    return "- " + std::string(def(r.verdict).cn) + ": " + r.error + "\n";
  case Verdict::Weights: {
    const int sign = r.best()->sign;
    std::string s = "- " + SignLine(r) + "\n";
    for (const Weight &w : r.ws)
      s += "- 权重 " + Fills(r.tmpl, w.expr) + (w.sign == sign ? "" : std::string(" (符号 ") + sign_cn(w.sign) + ")") + ": " + Text(w) + "\n";
    return s;
  }
  case Verdict::Null:
    return "- Search 无权重 (没有一个参数点算得出该持有期的滚动窗)\n";
  case Verdict::Pending:
    return "- " + std::string(def(r.verdict).cn) + "\n";
  }
  return {};
}

std::string GateMiss(const Gate &g, const Result &r) {
  if (r.verdict == Verdict::Broken)
    return "BROKEN: " + r.error;
  for (const Weight &w : r.ws)
    if (w.has && gate_of(w) >= g.min)
      return "";
  const Weight *w = r.best();
  if (!w)
    return "本持有期无权重";
  return std::string("最佳权重未达入库门槛: ") + kGateName + " " + num(gate_of(*w)) + " < " + num(g.min);
}

std::string GateLine(const Result &r, const Gate &g) {
  if (!r.visible || r.verdict != Verdict::Weights)
    return "";
  const std::string miss = GateMiss(g, r);
  return "- " + (miss.empty() ? std::string("达入库门槛") : miss) + "\n";
}

std::string HoldRows(HoldId h, int seg) {
  switch (hold_kind(h)) {
  case HoldKind::Close:
    return "close (至当日收盘)";
  case HoldKind::Open:
    return hold_name(h) + " (至次日开盘)";
  default:
    return hold_name(h) + " (" + std::to_string(hold_on(h, geo_of(seg)).h) + " 行)";
  }
}

std::string HoldWhere(HoldId h, int seg) {
  const int r = hold_on(h, geo_of(seg)).h;
  switch (hold_kind(h)) {
  case HoldKind::Close:
    return "close (当日收盘撮合平)";
  case HoldKind::Open:
    return hold_name(h) + " (" + std::to_string(hold_n(h)) + " 日后开盘撮合平)";
  case HoldKind::Same:
    return hold_name(h) + " (" + std::to_string(r) + " 行, " + std::to_string(hold_n(h)) + " 日后同一行平)";
  case HoldKind::Min:
    break;
  }
  return hold_name(h) + " (" + std::to_string(r) + " 行后同价点平)";
}

bool Hits(const Result &r, const std::vector<std::string> &ws) {
  const std::string hay = text::lower(r.name + '\n' + r.name_cn + '\n' + r.tmpl + '\n' + r.note);
  return std::all_of(ws.begin(), ws.end(), [&](const std::string &w) { return text::has_word(hay, w); });
}

// =============================================================================
// 作用域目录 catalog
// =============================================================================
namespace catalog {

std::vector<Choice> pools() {
  std::vector<Choice> out;
  const std::vector<PoolId> &po = GUI::pool_order();
  for (size_t i = 0; i < po.size(); ++i)
    out.push_back({static_cast<int>(i), pool_def(po[i]).name});
  return out;
}
std::vector<PoolRow> pool_rows(int level) {
  std::vector<PoolRow> out;
  const std::vector<PoolId> &po = GUI::pool_order();
  for (size_t i = 0; i < po.size(); ++i) {
    const PoolDef &d = pool_def(po[i]);
    PoolRow r{.key = static_cast<int>(i), .name = d.name, .name_cn = d.name_cn};
    for (const Src s : kVals<Src>)
      r.built[s] = load_lib(lib_id(po[i], s == Src::Lob ? TierId::Lob : TierId::Bar)).ready();
    r.factors = Engine::factor_dir_of(d.name, level_id(level)).files().size();
    out.push_back(std::move(r));
  }
  return out;
}
bool pool_movable(int at) { return at >= kPinnedPools; }
void move_pool(SharedData &data, int from, int to) { GUI::move_pool(data, {from, to}); }
std::string pool_cn(const std::string &pool) { return pool_def(pool).name_cn; }
std::vector<Choice> levels() {
  std::vector<Choice> out;
  for (const Engine::FactorLevel &l : Engine::kFactorLevels)
    out.push_back({l.id, l.name});
  return out;
}
std::vector<Choice> holds(const SharedData &data, int level) {
  std::vector<Choice> out;
  const Holds hl = table(data, level)->y.holds;
  for (int i = 0; i < hl.n; ++i)
    if (fsearch::search_hold(hl.k[i]))
      out.push_back({hl.k[i], hold_name(hl.k[i])});
  return out;
}
std::string hold_desc(HoldId hold, int level) { return Engine::hold_desc(hold, level_id(level)); }
void fit(const SharedData &data, Scope &sc) {
  if (const std::vector<Choice> ps = pools(); !std::ranges::contains(ps, sc.pool, &Choice::name))
    sc.pool = ps.front().name;
  if (const std::vector<Choice> ls = levels(); !std::ranges::contains(ls, sc.level, &Choice::key))
    sc.level = ls.front().key;
  if (const std::vector<Choice> hs = holds(data, sc.level); !hs.empty() && !std::ranges::contains(hs, static_cast<int>(sc.hold), &Choice::key))
    sc.hold = static_cast<HoldId>(hs.front().key);
}
bool gpu() { return factor::gpu::available(); }

bool ready(const SharedData &data, const Scope &sc, bool gpu) {
  Engine::FactorScope probe;
  return Engine::MakeFactorScope(data, table(data, sc.level), sc.pool, sc.years, gpu, probe);
}
std::string hold_miss(const SharedData &data, const Scope &sc) {
  const std::vector<Choice> hs = holds(data, sc.level);
  if (hs.empty())
    return "该层无可搜持有期 (标签未建)";
  if (std::ranges::contains(hs, static_cast<int>(sc.hold), &Choice::key))
    return {};
  return "持有期 " + hold_name(sc.hold) + " 在该层不可搜 (可选 " + text::join(hs, " / ", &Choice::name) + ")";
}
std::string open_miss(const SharedData &data, const Scope &sc) {
  const Opened o = opened_of(*table(data, sc.level), sc, false);
  if (!std::ranges::contains(o.leaves, 1))
    return "作用域 " + label(sc) + " 没有开放的特征叶 (在 Mine 页的特征页勾, 或换层)";
  if (!std::ranges::contains(o.ops, 1))
    return "作用域 " + label(sc) + " 没有开放的算子 (在 Mine 页的算子页勾)";
  return {};
}
std::string label(const Scope &sc) {
  return sc.pool + " / " + Engine::factor_level(level_id(sc.level)).name + " / " + hold_name(sc.hold);
}
disk::Key key(const Scope &sc, bool test) {
  return {.pool = sc.pool, .level = Engine::factor_level(level_id(sc.level)).name, .hold = std::string(hold_token(sc.hold)), .test = test};
}

} // namespace catalog

// =============================================================================
// Desk 实现: 候选台 (GUI 线程)
// =============================================================================
struct Desk::Impl {
  const SharedData *data = nullptr;
  Scope sc;
  bool is_test = false;
  Engine::FactorDir dir;
  Opened open;
  Context context;
  std::optional<SpanCache> spans;
  std::vector<Result> results;
  Fails fails;
  std::map<std::string, std::shared_ptr<const Sweep>> sweeps;
  std::map<std::string, std::vector<std::shared_ptr<const DayTrace>>> days;
  std::shared_ptr<const ViewEnv> env_cache;

  std::shared_ptr<const Engine::FeatureTable> ft() const { return table(*data, sc.level); }
  Fee fee() const { return data->config.fee; }
  CostSpec cost() const { return data->config.cost; }

  Engine::FactorScope factor_scope(bool gpu) const {
    Engine::FactorScope fsc;
    [[maybe_unused]] const bool ok = Engine::MakeFactorScope(*data, ft(), sc.pool, sc.years, gpu, fsc);
    assert(ok && "会话内作用域已就绪");
    fsc.dir = dir;
    return fsc;
  }

  std::shared_ptr<const ViewEnv> view_env() {
    if (env_cache)
      return env_cache;
    auto p = std::make_shared<ViewEnv>();
    ViewEnv &env = *p;
    env.fsc = factor_scope(false);
    env.hold = sc.hold;
    env.first = context.first, env.last = context.last, env.days = static_cast<int>(context.days.size()), env.fee = fee();
    env.open = context.open;
    env.level = context.level;
    env.clock = context.clock;
    env.opened = open;
    env.cands.reserve(results.size());
    for (const Result &r : results) {
      CandRef cr;
      if (!r.visible) {
        cr.error = "候选 `" + r.name + "` 不在当前可见范围 (" +
                   (r.ops > kMaxOps ? "算子超上限" : r.ret != fs::Ret::Excess ? "收益口径是绝对, 本系统只按超额评"
                                                                              : "评估期或开放集不同") +
                   ")";
      } else if (const Weight *w = r.best()) {
        cr.expr = w->expr, cr.sign = w->sign;
        cr.label = r.name + (w->sign < 0 ? " (反向: " : " (") + w->expr + ")";
      } else {
        cr.error = "候选 `" + r.name + "` 没有可用的权重 (" + def(r.verdict).cn + ")";
      }
      env.cands.emplace(r.name, std::move(cr));
    }
    env.orders = data->asset.catalog();
    env.exchanges.resize(data->asset.items.size());
    for (size_t i = 0; i < data->asset.items.size(); ++i)
      env.exchanges[i] = data->asset.items[i].exchange_type;
    env_cache = std::move(p);
    return env_cache;
  }

  void attach_extras(Result &r) const {
    if (const auto it = sweeps.find(r.file); it != sweeps.end())
      r.sweep = it->second;
    const Weight *w = r.best();
    if (const auto it = days.find(r.file); it != days.end() && w)
      for (const std::shared_ptr<const DayTrace> &d : it->second)
        if (d->expr == w->expr && d->sign == w->sign)
          r.daily = d;
  }

  void rescan_all() {
    results = scan(*ft(), *spans, open, dir, sc.hold, fee(), cost(), fails);
    for (Result &r : results)
      attach_extras(r);
    env_cache.reset();
  }

  void rescan_one(const std::string &file) {
    Result got = result_of(*ft(), *spans, open, dir, file, sc.hold, fee(), cost(), fails);
    attach_extras(got);
    const auto it = std::find_if(results.begin(), results.end(), [&](const Result &x) { return x.file == file; });
    if (it != results.end())
      *it = std::move(got);
    else
      results.push_back(std::move(got));
    sort_results(results);
    env_cache.reset();
  }

  // 落文件前的全部查验 (空 = 可落); e = 解析好的式
  // 式子本身: 解析 / 根 / 本层叶 / 开放的叶与算子
  std::string expr_err(const std::string &src, fx::Expr &e) const {
    const std::shared_ptr<const Engine::FeatureTable> t = ft();
    fs::Frame frame = fs::Frame::CS;
    std::string err;
    if (!fx::parse(src, t->lookup(), t->seg, e, err) || !fx::root_frame(e, t->seg, frame, err) || !t->check_grid(e, err))
      return err;
    return open.closed_err(*t, e);
  }

  std::string vet(const Cand &c, fx::Expr &e) const {
    if (!Engine::ValidFactorName(c.name))
      return "英文名不合规则: 仅 [A-Za-z0-9_], ≤ 64";
    if (!Engine::ValidFactorNameCn(c.name_cn))
      return "中文名不合规则: 1..10 字, 每字为汉字或 ASCII 字母数字 / #";
    for (const Result &r : results)
      if (r.name == c.name)
        return "候选英文名 `" + c.name + "` 已用过, 换个名字";
    for (const Result &r : context.library)
      if (r.name == c.name)
        return "名字 `" + c.name + "` 与正式因子库重名, 换个名字";

    if (std::string err = expr_err(c.expr, e); !err.empty())
      return err;
    if (e.n_ops > kMaxOps)
      return "算子节点 " + std::to_string(e.n_ops) + " 个 > 上限 " + std::to_string(kMaxOps) + " (精简结构, 建议 " + std::to_string(kGoodOps) + " 个以内)";

    const std::string tw = twin_of_expr(e);
    for (const Result &r : results)
      if (r.visible && r.twin == tw)
        return "与已试候选 `" + r.name + "` 同式" + (r.tmpl == e.canon ? "" : " (只换了截面根 CsRank / CsNormRank / CsZ: 分组与 rIC 完全一样)");
    for (const Result &r : context.library)
      if (r.visible && r.twin == tw)
        return "与正式库因子 `" + r.name + "` 同式" + (r.tmpl == e.canon ? "" : " (只换了截面根 CsRank / CsNormRank / CsZ)");
    return {};
  }
};

Desk::Desk() : impl_(std::make_unique<Impl>()) {}
Desk::~Desk() = default;

void Desk::bind(const SharedData &data, const Scope &sc, bool test) {
  const bool same_cand = impl_->data && catalog::key(impl_->sc, impl_->is_test) == catalog::key(sc, test);
  impl_->data = &data, impl_->sc = sc, impl_->is_test = test;
  impl_->dir = candidates(sc, test);
  if (!same_cand)
    impl_->fails.clear(), impl_->sweeps.clear(), impl_->days.clear();

  const std::shared_ptr<const Engine::FeatureTable> ft = impl_->ft();
  const std::optional<Engine::FactorScope> fsc = fscope_of(data, ft, sc);
  impl_->spans.emplace(fsc, *ft);
  impl_->open = opened_of(*ft, sc, impl_->spans->has_lob);

  Context &c = impl_->context;
  c = Context{};
  c.pool = sc.pool, c.pool_cn = catalog::pool_cn(sc.pool);
  c.level = Engine::factor_level(level_id(sc.level)).name;
  c.hold = hold_name(sc.hold), c.hold_key = std::string(hold_token(sc.hold)), c.hold_desc = catalog::hold_desc(sc.hold, sc.level);
  Per<Src, bool> on{};
  std::vector<Engine::LeafId> opened_ids;
  for (size_t i = 0; i < ft->x.leaves.size(); ++i) {
    const Engine::FeatCol &l = ft->x.leaves[i];
    if (!l.allowed)
      continue;
    const Src src = src_of(l);
    const FeatureMetadata &m = meta_of(*ft, l);
    const size_t tf = static_cast<size_t>(m.ts_tf);
    const std::string_view c1 = m.cat_l1;
    Leaf x{.code = l.code,
           .name_cn = m.name_cn,
           .formula = m.formula,
           .desc = m.description,
           .name_en = m.name_en,
           .kind = m.data_type == FeatureDataType::CS ? "CS" : "TS",
           .cat1 = std::string(c1.substr(c1.rfind('/') + 1)),
           .cat2 = std::string_view(m.cat_l2) == "AUTO" ? std::string() : std::string(m.cat_l2),
           .tf = m.ts_tf == ts::TfId::None ? "" : ts::TF_NAMES[tf],
           .tf_def = kTfDef[tf],
           .family = family_of(m),
           .src = src};
    x.kin = leaf_kin(x.code) + "|" + x.tf;
    x.hay = text::lower(x.code + "\n" + x.name_cn + "\n" + x.formula + "\n" + x.desc + "\n" + x.tf + "\n" + x.family);
    if (impl_->open.leaves[i]) {
      on[src] = true;
      opened_ids.push_back(static_cast<Engine::LeafId>(i));
      c.leaves.push_back(x);
    }
    c.all_leaves.push_back(std::move(x));
  }
  for (const Src s : kVals<Src>)
    if (on[s])
      c.srcs += (c.srcs.empty() ? "" : " / ") + std::string(def(s).id);
  c.has_lob = impl_->spans->has_lob;
  Engine::Domain dm;
  const Period base = period_of(fsc, *ft, opened_ids, &dm);
  if (base.days > 0) {
    const std::vector<misc::Ymd> ds = dm.stat_dates();
    for (const misc::Ymd d : ds)
      c.days.push_back(static_cast<int>(d));
    const AssetAxis &ax = asset_axis();
    const size_t n = dm.rs.axis.size();
    for (size_t i = 0; i < n; ++i)
      c.codes.push_back(ax.code(dm.rs.axis.global(i)));
    c.traded.assign(ds.size() * n, 0);
    if (const std::shared_ptr<const OrdersCatalog> oc = data.asset.catalog())
      for (size_t d = 0; d < ds.size(); ++d)
        if (const size_t di = oc->day_idx(ds[d]); di != OrdersCatalog::kNoDay)
          for (size_t i = 0; i < n; ++i)
            c.traded[d * n + i] = !oc->at(di, dm.rs.axis.global(i)).empty();
  }
  c.grid = kLevelToken[Engine::factor_level(ft->lv).lvl];
  c.years = sc.years;
  c.window = base.days > 0 ? base.text() : "未就绪";
  c.first = static_cast<int>(base.start), c.last = static_cast<int>(base.end);
  c.seg = ft->seg;
  c.clock = Engine::row_clocks(ft->lv);
  c.open = open_of(c.clock);
  c.ts_root_d = fs::ts_norm_d(ft->seg);
  c.max_d = factor::kMaxD;
  c.roll_parts = fs::kRollParts;
  c.search_pts = fsearch::kInit;
  for (size_t i = 0; i < std::size(fx::kOps); ++i) {
    const fx::OpInfo &o = fx::kOps[i];
    Op x{o.name, o.c_name, fx::operand_tex(o), factor::dom_name(o.out), o.op, o.note};
    if (impl_->open.ops[i])
      c.ops.push_back(x);
    c.all_ops.push_back(std::move(x));
  }
  c.library = scan(*ft, *impl_->spans, impl_->open, Engine::factor_dir_of(sc.pool, level_id(sc.level)), sc.hold, impl_->fee(), impl_->cost(), {});
  impl_->rescan_all();
}

const Scope &Desk::scope() const { return impl_->sc; }
bool Desk::test() const { return impl_->is_test; }
const Context &Desk::ctx() const { return impl_->context; }
const std::vector<Result> &Desk::results() const { return impl_->results; }

const Result *Desk::tried(std::string_view name) const {
  for (const Result &r : impl_->results)
    if (r.visible && r.name == name)
      return &r;
  return nullptr;
}

const Result &Desk::result(const std::string &file) const {
  const auto it = std::find_if(impl_->results.begin(), impl_->results.end(), [&](const Result &r) { return r.file == file; });
  assert(it != impl_->results.end() && "候选文件不在候选目录里");
  return *it;
}

std::string Desk::search_log(const std::string &file) const {
  const std::filesystem::path p = impl_->dir.log_path(file);
  if (!std::filesystem::exists(p))
    return {};
  std::ifstream f(p, std::ios::binary);
  return {std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>()};
}

std::string Desk::vet(const Cand &c) const {
  assert(impl_->data);
  fx::Expr e;
  return impl_->vet(c, e);
}

std::string Desk::vet_root(const std::string &x) const {
  assert(impl_->data);
  fx::Expr e;
  if (std::string err = impl_->expr_err(x, e); !err.empty())
    return err;
  return e.is_template() ? "含自由参数" : std::string();
}

Staged Desk::stage(Cand c) {
  assert(impl_->data);
  const auto bad = [&](std::string why) {
    Staged s{.cand = std::move(c)};
    s.res = {.name = s.cand.name, .name_cn = s.cand.name_cn, .tmpl = s.cand.expr, .note = s.cand.note, .error = std::move(why), .verdict = Verdict::Unstaged, .visible = false};
    return s;
  };
  fx::Expr e;
  if (std::string why = impl_->vet(c, e); !why.empty())
    return bad(std::move(why));
  std::string err;
  const std::string file = Engine::AddFactorFile(impl_->dir, *impl_->ft(), c.name, c.name_cn, e.canon, c.note, err);
  if (file.empty())
    return bad(std::move(err));
  impl_->fails.erase(file);
  impl_->rescan_one(file);
  return {std::move(c), file, result(file)};
}

const Result &Desk::absorb(const std::string &file, bool ok, const std::string &err, Sweep sweep, std::vector<DayTrace> days) {
  assert(impl_->data && !file.empty());
  if (ok)
    impl_->fails.erase(file);
  else
    impl_->fails[file] = err;
  impl_->sweeps[file] = std::make_shared<const Sweep>(std::move(sweep));
  std::vector<std::shared_ptr<const DayTrace>> &ds = impl_->days[file];
  ds.clear();
  for (DayTrace &d : days)
    ds.push_back(std::make_shared<const DayTrace>(std::move(d)));
  impl_->rescan_one(file);
  return result(file);
}

Adopted Desk::adopt(std::string name, const Gate &g, bool dry) {
  assert(impl_->data);
  const Result *r = tried(name);
  if (!r) {
    const auto any = std::find_if(impl_->results.begin(), impl_->results.end(), [&](const Result &x) { return x.name == name; });
    return {std::move(name), any == impl_->results.end() ? "候选目录里没有 `" + name + "`" : "候选 `" + name + "` 不可见 (不在当前评估期或开放集上)"};
  }
  if (const std::string why = GateMiss(g, *r); !why.empty())
    return {std::move(name), why};
  if (impl_->is_test || dry)
    return {std::move(name), {}};
  const Engine::FactorDir formal = Engine::factor_dir_of(impl_->sc.pool, level_id(impl_->sc.level));
  const std::filesystem::path dst = formal.path(r->file);
  if (std::filesystem::exists(dst))
    return {std::move(name), "正式因子库已有同名文件 `" + r->file + "`"};
  disk::write(formal.file, formal.of(r->file), disk::read(impl_->dir.file, impl_->dir.of(r->file)));
  impl_->context.library = scan(*impl_->ft(), *impl_->spans, impl_->open, formal, impl_->sc.hold, impl_->fee(), impl_->cost(), {});
  return {std::move(name), {}};
}

void Desk::discard(const std::string &file) {
  assert(impl_->data && !file.empty());
  Engine::DeleteFactorFile(impl_->dir, file);
  disk::remove(impl_->dir.log, impl_->dir.of(file));
  impl_->fails.erase(file), impl_->sweeps.erase(file), impl_->days.erase(file);
  std::erase_if(impl_->results, [&](const Result &r) { return r.file == file; });
  impl_->env_cache.reset();
}

std::shared_ptr<const ViewEnv> Desk::env() {
  assert(impl_->data);
  return impl_->view_env();
}

Engine::FactorScope Desk::factor_scope(bool gpu) const { return impl_->factor_scope(gpu); }
Fee Desk::fee() const { return impl_->fee(); }

// =============================================================================
// Lab 实现: 单线程 Async worker (与左翼 Chat 同形; 进度面与 worker 同持, 同 Chat 的流面)
// =============================================================================
Lab::Lab() : Lab(std::make_shared<Progress>()) {}

Lab::Lab(std::shared_ptr<Progress> prog)
    : Async([prog](LabReq &r, const Pipe &pipe) -> Commit {
        prog->begin(Phase::Loading, 0);
        Engine::FactorFlow flow(pipe.cancel, *prog, r.batch ? Engine::Prio::Batch : Engine::Prio::Interactive);
        const std::function<void(LabStep)> step = [&](LabStep s) { pipe.step(s); };
        static const ViewEnv kNoEnv;
        Bay bay{r.env ? *r.env : kNoEnv, flow, pipe.cancel, step};
        Commit done = r.task(bay);
        return bay.cancelled() ? Commit{} : done;
      }),
      prog_(std::move(prog)) {}

void Lab::live(LabLive &dst) const {
  const size_t tot = prog_->total.load(std::memory_order_relaxed);
  const size_t dn = prog_->done.load(std::memory_order_relaxed);
  dst.frac = tot > 0 ? std::clamp(static_cast<double>(dn) / static_cast<double>(tot), 0.0, 1.0) : 0.0;
}

} // namespace GUI::Agent
