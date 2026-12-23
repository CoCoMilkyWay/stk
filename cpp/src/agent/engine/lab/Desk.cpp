// Desk — 评估路径调 run_jobs (alpha/engine/factors/jobs/Jobs.hpp), CMake 列入 MATH_PRECISE 源.
#include "agent/engine/lab/Desk.hpp"
#include "agent/engine/base/Text.hpp"
#include "agent/engine/lab/Lab.hpp"
#include "features/engine/schema/Feature.hpp"

#include "alpha/engine/factors/jobs/Jobs.hpp"
#include "alpha/engine/factors/library/File.hpp"
#include "alpha/engine/factors/load/Domain.hpp"
#include "data/engine/asset/Asset.hpp"
#include "features/engine/schema/Integrity.hpp" // cat2_manual
#include "features/engine/schema/Levels.hpp"
#include "features/engine/schema/Meta.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/factor/expr/Expr.hpp"
#include "lib/factor/stat/model/Roll.hpp"

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace agent {

namespace {

namespace fx = factor::expr;
namespace st = factor::stat;

alpha::factors::FactorDir cands(const Scope &sc, bool test) {
  return {disk::AgentFactorFile, disk::AgentWeightFile, disk::RunAgentSearchLog, sc.key(test)};
}

std::optional<alpha::factors::FactorScope> factor_scope_of(const Ground &g, const std::shared_ptr<const alpha::factors::FeatureTable> &ft, const Scope &sc) {
  alpha::factors::FactorScope factor_scope;
  if (!alpha::factors::make_factor_scope(!g.asset->items.empty(), g.cost, ft, sc.pool, sc.years, /*gpu=*/false, factor_scope))
    return std::nullopt;
  return factor_scope;
}

const features::ColMeta &meta_of(const alpha::factors::FeatureTable &ft, const alpha::factors::FeatureCol &c) { return ft.feature->meta(c.tier).features[c.level][c.col]; }

bool measure_word(const std::string &w) {
  return w == "amt" || w == "vol" || w == "n" || w == "all" || std::any_of(w.begin(), w.end(), [](char ch) { return ch >= '0' && ch <= '9'; });
}

// 竞价段行数
int open_rows(const std::vector<std::string> &clock) {
  if (clock.size() == 1)
    return 0;
  const int n = static_cast<int>(std::count_if(clock.begin(), clock.end(), [](const std::string &c) { return c <= "09:30"; }));
  assert(n >= 1 && clock[static_cast<size_t>(n - 1)] == "09:30");
  return n;
}

// 同式键: 方向自动定, 根的输入外层的严格单调一元 (TsNeg / TsLog / TsSqrt) 不改排序; 截面根 CsRank / CsNormRank / CsZ 互换不改截面排序与分组
std::string twin_of_expr(const fx::Expr &e) {
  static constexpr int kMono[] = {fx::op_index("TsNeg"), fx::op_index("TsLog"), fx::op_index("TsSqrt")};
  const fx::Node &r = e.root();
  if (!fx::cs_root(r.op) && r.op != fx::kTsRoot)
    return e.canon;
  int in = r.args[0];
  while (std::ranges::find(kMono, e.nodes[static_cast<size_t>(in)].op) != std::end(kMono))
    in = e.nodes[static_cast<size_t>(in)].args[0];
  return std::string(fx::cs_root(r.op) ? "Cs" : fx::kOps[r.op].name) + ":" + fx::to_str(e, in);
}

// 评估期两档缓存 (仅 Bar 库 / 含 Lob 库): bind 时各算至多一次, 扫上百个因子文件零重复 span_of
struct Period {
  std::string pool;
  base::Ymd start = 0, end = 0;
  int days = 0;
  bool same(const std::string &p, base::Ymd s, base::Ymd e, int n) const { return days > 0 && p == pool && s == start && e == end && n == days; }
  std::string text() const { return base::dash(start) + " ~ " + base::dash(end) + ", " + std::to_string(days) + " 天"; }
};

// out 非空: 另交回带池轴的评估域 (Desk::bind 取评估期交易日与池轴代码)
Period period_of(const std::optional<alpha::factors::FactorScope> &factor_scope, const alpha::factors::FeatureTable &ft, const std::vector<alpha::factors::LeafId> &leaves, alpha::factors::Domain *out = nullptr) {
  Period s;
  if (!factor_scope)
    return s;
  alpha::factors::Domain dm;
  std::string why;
  if (!(out ? alpha::factors::domain_of(ft, *factor_scope, leaves, dm, why) : alpha::factors::span_of(ft, *factor_scope, leaves, dm, why)))
    return s;
  s.pool = factor_scope->pool, s.start = dm.first(), s.end = dm.dates.back(), s.days = static_cast<int>(dm.stat_days());
  if (out)
    *out = std::move(dm);
  return s;
}

struct SpanCache {
  Period bar_only, with_lob;
  bool has_lob = false; // 本层有 lob 叶且 lob 库与标签库有共同落盘日 (否则 lob 叶一律不开放)

  SpanCache(const std::optional<alpha::factors::FactorScope> &factor_scope, const alpha::factors::FeatureTable &ft) {
    bar_only = period_of(factor_scope, ft, {});
    for (size_t i = 0; i < ft.x.leaves.size(); ++i)
      if (ft.x.leaves[i].allowed && ft.x.leaves[i].tier == features::TierId::Lob) {
        with_lob = period_of(factor_scope, ft, {static_cast<alpha::factors::LeafId>(i)});
        has_lob = with_lob.days > 0;
        break;
      }
  }
  const Period &for_expr(const alpha::factors::FeatureTable &ft, const fx::Expr &e) const {
    return has_lob && ft.x.use(e).lob ? with_lob : bar_only;
  }
};

using Fails = std::map<std::string, std::string>;
using Recalced = std::map<std::string, alpha::factors::Factor>; // 正式库在当前评估期上的只读重算: 文件 → 因子

// 重算的与盘上读出的是同一组权重 (研究员没在别处换过)
bool same_weights(const alpha::factors::Factor &a, const alpha::factors::Factor &b) {
  return std::ranges::equal(a.holds, b.holds, [](const alpha::factors::FactorHold &x, const alpha::factors::FactorHold &y) { return x.expr == y.expr && x.error == y.error; });
}

// fee / cost = Config 费率与成本口径 (净多空扣口径那一段的冲击 + 税佣); mem = 盘上权重对得上就替掉盘上统计的重算
Result res_of(const alpha::factors::FeatureTable &ft, const SpanCache &spans, const Opened &open, const alpha::factors::FactorDir &dir, const std::string &file, rule::HoldId hold,
              const rule::Fee &fee, const rule::CostSpec &cost, const Fails &fails, const Recalced *mem = nullptr) {
  alpha::factors::Factor f = alpha::factors::load_factor(dir, file, ft);
  if (mem)
    if (const auto it = mem->find(file); it != mem->end() && same_weights(it->second, f))
      f = it->second;
  Result r{.file = f.file, .name = f.name_en, .name_cn = f.name_cn, .tmpl = f.tmpl, .note = f.note, .ret = f.ret};
  r.hay = base::str::lower(r.name + '\n' + r.name_cn + '\n' + r.tmpl + '\n' + r.note);
  bool opened = true;
  Period now;
  fx::Expr te;
  if (!f.tmpl.empty()) {
    te = ft.reparse(f.tmpl);
    r.twin = twin_of_expr(te);
    now = spans.for_expr(ft, te);
    opened = open.all_open(ft, te);
  }
  bool fresh = true; // 各权重的统计都读得出且在当前评估期上 (挑参数的 Search 那段不论: 参数是候选的一部分, 统计按它在当前评估期上重算)
  const bool searched = std::ranges::any_of(f.holds, [&](const alpha::factors::FactorHold &h) { return h.mark.hold == hold; });
  if (const auto it = fails.find(r.file); it != fails.end())
    r.error = "Search 放弃: " + it->second;
  if (r.error.empty())
    r.error = f.error;
  bool run = true;
  for (const alpha::factors::FactorHold &w : f.holds) {
    if (const std::string &e = w.error.empty() ? w.fail : w.error; !e.empty()) {
      if (r.error.empty())
        r.error = e;
      continue;
    }
    if (w.expr.empty())
      continue;
    const alpha::factors::EvalStat *st = w.evaluation(false);
    run = run && st;
    fresh = fresh && st && now.same(st->scope.pool, st->scope.start_date, st->scope.end_date, st->scope.days);
    const alpha::factors::HoldEval *h = st ? st->find_hold(hold) : nullptr;
    const bool ok = h && h->roll.ok();
    Weight x{ok ? Perf::of(st::score_of(h->roll), *h, h->ls_pnl(cost.amount, fee)) : Perf{}, w.expr, ok};
    x.bind(te, ft.reparse(w.expr), w.mark.hold);
    if (ok) {
      assert(h->n_all > 0);
      x.inpool = static_cast<double>(h->cap) * st::kGroups;
      for (const alpha::factors::YearStat &y : h->years)
        x.years.push_back({y.year, y.ric, y.wins ? y.med : std::numeric_limits<double>::quiet_NaN(), y.turn});
    }
    r.ws.push_back(std::move(x));
  }
  std::stable_sort(r.ws.begin(), r.ws.end(), [](const Weight &a, const Weight &b) { return a.has != b.has ? a.has : a.score > b.score; });
  const bool seen = opened && r.ret == st::Ret::Excess; // agent 全程超额口径: 正式库里人切成绝对的因子不进它的视野
  r.visible = fresh && seen;
  r.stale = !fresh && seen && r.error.empty();
  const bool null = r.ws.empty() ? searched : run;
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

std::vector<Result> scan(const alpha::factors::FeatureTable &ft, const SpanCache &spans, const Opened &open, const alpha::factors::FactorDir &dir, rule::HoldId hold, const rule::Fee &fee, const rule::CostSpec &cost,
                         const Fails &fails, const Recalced *mem = nullptr) {
  std::vector<Result> out;
  alpha::factors::prune_factor_dir(dir);
  for (const std::string &file : dir.files())
    out.push_back(res_of(ft, spans, open, dir, file, hold, fee, cost, fails, mem));
  sort_results(out);
  return out;
}

std::string leaf_kin(const std::string &code) {
  const auto [g, ws] = leaf_words(code);
  std::string s = g + ".";
  for (size_t k = 0; k < ws.size(); ++k)
    s += (k ? "_" : "") + (measure_word(ws[k]) ? std::string("*") : ws[k]);
  return s;
}

} // namespace

// ============================================================================
// 叶词
// ============================================================================
std::pair<std::string, std::vector<std::string>> leaf_words(const std::string &code) {
  const size_t dot = code.find('.', code.find('.') + 1);
  assert(dot != std::string::npos && "叶名 = 档.层.列");
  std::vector<std::string> ws;
  for (size_t a = dot + 1, b; a <= code.size(); a = b + 1) {
    b = std::min(code.find('_', a), code.size());
    ws.push_back(code.substr(a, b - a));
  }
  return {code.substr(0, dot), ws};
}

std::string leaf_col(const std::string &code) { return code.substr(code.find('.', code.find('.') + 1) + 1); }

std::vector<std::vector<const Leaf *>> kin_groups(const std::vector<const Leaf *> &ls) {
  std::vector<std::vector<const Leaf *>> gs;
  std::unordered_map<std::string_view, size_t> at;
  for (const Leaf *l : ls)
    if (const auto [it, fresh] = at.try_emplace(l->kin, gs.size()); fresh)
      gs.push_back({l});
    else
      gs[it->second].push_back(l);
  return gs;
}

std::string kin_name(const std::vector<const Leaf *> &g) {
  const size_t W = leaf_words(g.front()->code).second.size();
  std::vector<std::vector<std::string>> at(W);
  for (const Leaf *l : g) {
    const std::vector<std::string> ws = leaf_words(l->code).second;
    assert(ws.size() == W && "同组叶词数相同");
    for (size_t k = 0; k < W; ++k)
      if (std::find(at[k].begin(), at[k].end(), ws[k]) == at[k].end())
        at[k].push_back(ws[k]);
  }
  size_t all = 1;
  for (const std::vector<std::string> &v : at)
    all *= v.size();
  if (all != g.size())
    return base::str::join(g, ", ", [](const Leaf *l) { return leaf_col(l->code); });
  return base::str::join(at, "_", [](const std::vector<std::string> &v) { return v.size() > 1 ? "{" + base::str::join(v, ",") + "}" : v.front(); });
}

// ============================================================================
// Desk 实现: 候选台 (GUI 线程)
// ============================================================================
struct Desk::Impl {
  std::shared_ptr<const alpha::factors::FeatureTable> ft; // 未绑 = 空
  Scope sc;
  bool is_test = false;
  alpha::factors::FactorDir dir;
  std::optional<alpha::factors::FactorScope> factor_scope;
  std::shared_ptr<const Context> ctx = std::make_shared<const Context>();
  std::optional<SpanCache> spans;
  std::vector<Result> results, library;
  Fails fails;
  std::map<std::string, std::shared_ptr<const Sweep>> sweeps;
  std::map<std::string, std::vector<std::shared_ptr<const DayTrace>>> days;
  Recalced lib_mem; // 正式库的只读重算 (本次绑定)

  alpha::factors::FactorDir formal() const { return alpha::factors::factor_dir_of(sc.pool, ft->lv); }

  void attach_extras(Result &r) const {
    if (const auto it = sweeps.find(r.file); it != sweeps.end())
      r.sweep = it->second;
    const Weight *w = r.best();
    if (const auto it = days.find(r.file); it != days.end() && w)
      for (const std::shared_ptr<const DayTrace> &d : it->second)
        if (d->expr == w->expr)
          r.daily = d;
  }

  void rescan_results() {
    results = scan(*ft, *spans, ctx->opened, dir, sc.hold, ctx->fee, ctx->cost, fails);
    for (Result &r : results)
      attach_extras(r);
  }
  void rescan_library() { library = scan(*ft, *spans, ctx->opened, formal(), sc.hold, ctx->fee, ctx->cost, {}, &lib_mem); }

  void rescan_one(const std::string &file) {
    Result got = res_of(*ft, *spans, ctx->opened, dir, file, sc.hold, ctx->fee, ctx->cost, fails);
    attach_extras(got);
    const auto it = std::find_if(results.begin(), results.end(), [&](const Result &x) { return x.file == file; });
    if (it != results.end())
      *it = std::move(got);
    else
      results.push_back(std::move(got));
    sort_results(results);
  }

  // 名字与式子各查两处: 已试候选 ⇄ 正式库
  std::string vet(const Cand &c, fx::Expr &e) const {
    if (!alpha::factors::valid_factor_name(c.name))
      return "英文名不合规则: 仅 [A-Za-z0-9_], ≤ 64";
    if (!alpha::factors::valid_factor_name_cn(c.name_cn))
      return "中文名不合规则: 1..10 字, 每字为汉字或 ASCII 字母数字 / #";
    struct Shelf {
      const std::vector<Result> &rs;
      const char *who;
    };
    const Shelf shelves[] = {{results, "已试候选"}, {library, "正式库因子"}};
    for (const Shelf &s : shelves)
      for (const Result &r : s.rs)
        if (r.name == c.name)
          return "名字 `" + c.name + "` 与" + s.who + "重名" + (r.visible ? "" : " (不在本作用域的可见范围, 列表里不列)") + ", 换个名字";

    st::Frame frame;
    std::string err;
    if (!ft->parse_template(c.expr, e, frame, err) || !(err = ctx->opened.closed_err(*ft, e)).empty())
      return err;

    const std::string tw = twin_of_expr(e);
    for (const Shelf &s : shelves)
      for (const Result &r : s.rs)
        if (r.twin == tw)
          return "与" + std::string(s.who) + " `" + r.name + "` 同式" + (r.visible ? "" : " (不在本作用域的可见范围, 列表里不列)") +
                 (r.tmpl == e.canon ? "" : " (只差截面根 CsRank / CsNormRank / CsZ 互换或根下的 TsNeg / TsLog / TsSqrt: 分组与 rIC 完全一样)") + ", 换个式子";
    return {};
  }
};

Desk::Desk() : impl_(std::make_unique<Impl>()) {}
Desk::~Desk() = default;

void Desk::bind(const Ground &g, const Scope &sc, bool test) {
  const bool same_cand = impl_->ft && impl_->sc.key(impl_->is_test) == sc.key(test);
  impl_->sc = sc, impl_->is_test = test;
  impl_->dir = cands(sc, test);
  if (!same_cand)
    impl_->fails.clear(), impl_->sweeps.clear(), impl_->days.clear();

  auto &ft = impl_->ft;
  ft = alpha::factors::table_of(*g.feature, alpha::factors::factor_level_id(sc.level));
  auto &factor_scope = impl_->factor_scope;
  factor_scope = factor_scope_of(g, ft, sc);
  if (factor_scope)
    factor_scope->dir = impl_->dir;
  impl_->spans.emplace(factor_scope, *ft);

  auto cp = std::make_shared<Context>();
  Context &c = *cp;
  c.opened = Opened::of(*ft, sc, impl_->spans->has_lob);
  c.orders = g.asset->catalog();
  c.pool = sc.pool, c.pool_cn = features::store::pool_def(sc.pool).name_cn;
  c.level = alpha::factors::factor_level(ft->lv).name;
  c.hold = sc.hold, c.hold_desc = alpha::factors::hold_desc(sc.hold, ft->lv);
  c.fee = g.fee;
  c.cost = g.cost;
  Per<Src, bool> on{};
  std::vector<alpha::factors::LeafId> opened_ids;
  for (size_t i = 0; i < ft->x.leaves.size(); ++i) {
    const alpha::factors::FeatureCol &l = ft->x.leaves[i];
    if (!l.allowed)
      continue;
    const Src src = src_of(l);
    const features::ColMeta &m = meta_of(*ft, l);
    Leaf x{.code = l.code,
           .name_cn = m.name_cn,
           .formula = m.formula,
           .desc = m.desc,
           .name_en = m.name_en,
           .kind = m.data_type == features::FeatureDataType::CS ? "CS" : "TS",
           .cat2 = features::cat2_manual(m) ? std::string(m.cat_l2) : std::string(),
           .tf = m.ts_tf == features::ts::TfId::None ? "" : features::ts::kTfNames[static_cast<size_t>(m.ts_tf)],
           .family = features::node_family(m.file),
           .src = src};
    x.kin = leaf_kin(x.code) + "|" + x.tf;
    x.hay = base::str::lower(x.code + "\n" + x.name_cn + "\n" + x.formula + "\n" + x.desc + "\n" + x.tf + "\n" + x.family);
    if (c.opened.leaves[i]) {
      on[src] = true;
      opened_ids.push_back(static_cast<alpha::factors::LeafId>(i));
      c.leaves.push_back(x);
    }
    c.all_leaves.push_back(std::move(x));
  }
  for (const Src s : kVals<Src>)
    if (on[s])
      c.srcs += (c.srcs.empty() ? "" : " / ") + std::string(def(s).id);
  alpha::factors::Domain dm;
  const Period base = period_of(factor_scope, *ft, opened_ids, &dm);
  if (base.days > 0) {
    c.days = dm.stat_dates();
    c.assets = std::move(dm.rs.axis.ids);
  }
  c.grid = features::kLevelToken[alpha::factors::factor_level(ft->lv).level];
  c.years = sc.years;
  c.window = base.days > 0 ? base.text() : "未就绪";
  c.first = static_cast<int>(base.start), c.last = static_cast<int>(base.end);
  c.seg = ft->seg;
  c.clock = alpha::factors::row_clocks(ft->lv);
  c.open = open_rows(c.clock);
  for (size_t i = 0; i < std::size(fx::kOps); ++i) {
    const fx::OpInfo &o = fx::kOps[i];
    Op x{o.name, o.c_name, fx::operand_tex(o), factor::dom_name(o.out), o.op, o.note};
    if (c.opened.ops[i])
      c.ops.push_back(x);
    c.all_ops.push_back(std::move(x));
  }
  impl_->ctx = std::move(cp);
  impl_->lib_mem.clear();
  impl_->rescan_library();
  impl_->rescan_results();
}

const Scope &Desk::scope() const { return impl_->sc; }
bool Desk::test() const { return impl_->is_test; }
const std::shared_ptr<const Context> &Desk::ctx() const { return impl_->ctx; }
const std::vector<Result> &Desk::results() const { return impl_->results; }
const std::vector<Result> &Desk::library() const { return impl_->library; }

const Result *Desk::tried(std::string_view name) const {
  for (const Result &r : impl_->results)
    if (r.visible && r.name == name)
      return &r;
  return nullptr;
}

const Result &Desk::res(const std::string &file) const {
  const auto it = std::find_if(impl_->results.begin(), impl_->results.end(), [&](const Result &r) { return r.file == file; });
  assert(it != impl_->results.end() && "候选文件不在候选目录里");
  return *it;
}

LabTask Desk::recalc(std::set<std::string> &seen) const {
  const alpha::factors::FactorDir formal = impl_->formal();
  const auto due = [&](const std::vector<Result> &rs, const alpha::factors::FactorDir &dir) {
    std::vector<std::string> v;
    for (const Result &r : rs)
      if (r.stale && seen.insert(disk::path(dir.weight, dir.of(r.file)).string()).second) // 按权重文件 = (池, 基) 记
        v.push_back(r.file);
    return v;
  };
  std::vector<std::string> tried = due(impl_->results, impl_->dir), lib = due(impl_->library, formal);
  if (tried.empty() && lib.empty())
    return {};
  return [tried = std::move(tried), lib = std::move(lib), formal](Bay &b) -> Commit {
    const alpha::factors::FactorScope &factor_scope = b.env.factor_scope; // 目录 = 候选目录 (只回写候选; 正式库另按 formal 读, 只读重算)
    // 一组文件逐个 Run (run_jobs 只 Run); save = 回写; done(因子) = Run Ok 的
    const auto run = [&](const alpha::factors::FactorDir &dir, const std::vector<std::string> &files, bool save, const std::function<void(const alpha::factors::Factor &)> &done) {
      std::vector<alpha::factors::Factor> fs;
      std::vector<alpha::factors::FileJob> jobs;
      for (const std::string &f : files) {
        fs.push_back(alpha::factors::load_factor(dir, f, *factor_scope.ft));
        jobs.push_back({.file = f});
      }
      return alpha::factors::run_jobs(factor_scope, b.flow, fs, jobs, save,
                                      {.at = {},
                                       .searched = {},
                                       .ran =
                                           [&](const alpha::factors::Factor &f, const alpha::factors::RunTrace &tr) {
                                             if (tr.rc == alpha::factors::Rc::Ok && done)
                                               done(f);
                                           }});
    };
    if (alpha::factors::aborted(run(factor_scope.dir, tried, /*save=*/true, {})))
      return {};
    Recalced got;
    if (alpha::factors::aborted(run(formal, lib, /*save=*/false, [&](const alpha::factors::Factor &f) { got.emplace(f.file, f); })))
      return {};
    return [got = std::move(got)](ResPtr, Desk &d) mutable -> ResPtr {
      for (auto &[f, x] : got)
        d.impl_->lib_mem.insert_or_assign(f, std::move(x));
      d.rescan();
      return nullptr;
    };
  };
}

void Desk::rescan() {
  assert(impl_->ft);
  impl_->rescan_library();
  impl_->rescan_results();
}

std::string Desk::search_log(const std::string &file) const {
  const disk::Key k = impl_->dir.of(file);
  return disk::exists(impl_->dir.log, k) ? disk::read(impl_->dir.log, k) : std::string();
}

std::string Desk::vet(const Cand &c) const {
  assert(impl_->ft);
  fx::Expr e;
  return impl_->vet(c, e);
}

std::string Desk::vet_root(const std::string &x) const {
  assert(impl_->ft);
  fx::Expr e;
  const auto &t = impl_->ft;
  st::Frame frame;
  std::string err;
  if (!t->parse_value(x, e, err) || !t->check_root(e, frame, err))
    return err;
  return impl_->ctx->opened.closed_err(*t, e);
}

Result unstaged(const Cand &c, std::string why) {
  return {.name = c.name, .name_cn = c.name_cn, .tmpl = c.expr, .note = c.note, .error = std::move(why), .verdict = Verdict::Unstaged, .visible = false};
}

Staged Desk::stage(Cand c) {
  assert(impl_->ft);
  const auto bad = [&](std::string why) {
    Result r = unstaged(c, std::move(why));
    return Staged{.cand = std::move(c), .res = std::move(r)};
  };
  fx::Expr e;
  if (std::string why = impl_->vet(c, e); !why.empty())
    return bad(std::move(why));
  std::string err;
  const std::string file = alpha::factors::add_factor_file(impl_->dir, c.name, c.name_cn, e, c.note, err);
  if (file.empty())
    return bad(std::move(err));
  impl_->fails.erase(file);
  impl_->rescan_one(file);
  return {std::move(c), file, res(file)};
}

const Result &Desk::absorb(const std::string &file, bool ok, const std::string &err, Sweep sweep, std::vector<DayTrace> days) {
  assert(impl_->ft && !file.empty());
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
  return res(file);
}

Adopted Desk::adopt(const std::string &name, const Gate &g, bool dry) {
  assert(impl_->ft);
  const Result *r = tried(name);
  if (!r) {
    const bool any = std::ranges::any_of(impl_->results, [&](const Result &x) { return x.name == name; });
    return {.why = any ? "候选 `" + name + "` 不可见 (不在当前评估期或开放集上)" : "本作用域没有候选 `" + name + "`"};
  }
  const bool copy = !impl_->is_test && !dry;
  const alpha::factors::FactorDir formal = impl_->formal();
  if (copy && std::filesystem::exists(formal.path(r->file)))
    return {.is = Adopt::Shelved, .r = r};
  if (copy)
    for (const Result &l : impl_->library)
      if (!l.twin.empty() && l.twin == r->twin)
        return {.is = Adopt::Twin, .why = "与正式库因子 `" + l.name + "` 同式" + (l.visible ? "" : " (不在本作用域的可见范围, 列表里不列)"), .r = r};
  if (std::string why = gate_miss(g, *r); !why.empty())
    return {.is = Adopt::Missed, .why = std::move(why), .r = r};
  if (!copy)
    return {.is = Adopt::Passed, .r = r};
  const std::optional<std::string> text = disk::hand(impl_->dir.file, impl_->dir.of(r->file));
  if (!text)
    return {.why = "候选 `" + name + "` 的文件已不在"};
  disk::write(formal.file, formal.of(r->file), *text); // 基进全局, 权重进本作用域的池
  if (const disk::Key k = impl_->dir.of(r->file); disk::exists(impl_->dir.weight, k))
    disk::write(formal.weight, formal.of(r->file), disk::read(impl_->dir.weight, k));
  ++alpha::factors::files_gen;
  impl_->rescan_library();
  return {.is = Adopt::Kept, .r = r};
}

void Desk::discard(const std::string &file) {
  assert(impl_->ft && !file.empty());
  alpha::factors::delete_factor_file(impl_->dir, file);
  disk::remove(impl_->dir.log, impl_->dir.of(file));
  impl_->fails.erase(file), impl_->sweeps.erase(file), impl_->days.erase(file);
  std::erase_if(impl_->results, [&](const Result &r) { return r.file == file; });
}

ViewEnv Desk::env(std::string_view factor, bool gpu) const {
  assert(impl_->factor_scope);
  ViewEnv env{impl_->ctx, *impl_->factor_scope};
  env.factor_scope.gpu = gpu;
  if (factor.empty())
    return env;
  if (const auto it = std::ranges::find(impl_->results, factor, &Result::name); it != impl_->results.end()) {
    CandRef &c = env.cand.emplace();
    if (!it->visible)
      c.error = "候选 `" + it->name + "` 不在当前可见范围 (" + (it->ret != st::Ret::Excess ? "收益口径是绝对, 本系统只按超额评" : "评估期或开放集不同") + ")";
    else if (const Weight *w = it->best())
      c.expr = w->expr;
    else
      c.error = "候选 `" + it->name + "` 没有可用的权重 (" + def(it->verdict).cn + ")";
  }
  return env;
}

} // namespace agent
