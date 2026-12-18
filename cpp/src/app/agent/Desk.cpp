// Desk — 见头文件. 评估路径调 Work (FactorsService.hpp), CMake 列入 MATH_PRECISE 源.
#include "app/agent/Desk.hpp"
#include "app/agent/Lab.hpp"
#include "app/agent/Text.hpp"

#include "alpha/engine/File.hpp"
#include "alpha/engine/Load.hpp"
#include "app/alpha/FactorsService.hpp"
#include "app/state/SharedData.hpp"
#include "base/Date.hpp"
#include "data/fundamental/Axis.hpp"
#include "data/orders/Day.hpp"
#include "factor/Expr.hpp"
#include "factor/stat/Roll.hpp"
#include "features/Integrity.hpp" // cat2_manual
#include "features/Levels.hpp"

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

namespace agent::app {

namespace {

namespace fx = factor::expr;
namespace fs = factor::stat;

alpha::engine::FactorDir candidates(const Scope &sc, bool test) {
  return {.file = disk::AgentFactorFile, .weight = disk::AgentWeightFile, .log = disk::RunAgentSearchLog, .key = catalog::key(sc, test)};
}

std::optional<alpha::engine::FactorScope> fscope_of(const state::SharedData &data, const std::shared_ptr<const alpha::engine::FeatureTable> &ft, const Scope &sc) {
  alpha::engine::FactorScope fsc;
  if (!alpha::engine::MakeFactorScope(!data.asset.items.empty(), data.config.cost, ft, sc.pool, sc.years, /*gpu=*/false, fsc))
    return std::nullopt;
  return fsc;
}

const features::ColMeta &meta_of(const alpha::engine::FeatureTable &ft, const alpha::engine::FeatCol &c) { return ft.feature->meta(c.tier).features[c.level][c.col]; }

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
  return std::string(fx::cs_root(r.op) ? "Cs" : fx::kOps[r.op].name) + ":" + fx::to_string(e, in);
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
Period period_of(const std::optional<alpha::engine::FactorScope> &fsc, const alpha::engine::FeatureTable &ft, const std::vector<alpha::engine::LeafId> &leaves, alpha::engine::Domain *out = nullptr) {
  Period s;
  if (!fsc)
    return s;
  alpha::engine::Domain dm;
  std::string why;
  if (!(out ? alpha::engine::domain_of(ft, *fsc, leaves, dm, why) : alpha::engine::span_of(ft, *fsc, leaves, dm, why)))
    return s;
  s.pool = fsc->pool, s.start = dm.first(), s.end = dm.dates.back(), s.days = static_cast<int>(dm.stat_days());
  if (out)
    *out = std::move(dm);
  return s;
}

struct SpanCache {
  Period bar_only, with_lob;
  bool has_lob = false; // 本层有 lob 叶且 lob 库与标签库有共同落盘日 (否则 lob 叶一律不开放)

  SpanCache(const std::optional<alpha::engine::FactorScope> &fsc, const alpha::engine::FeatureTable &ft) {
    bar_only = period_of(fsc, ft, {});
    for (size_t i = 0; i < ft.x.leaves.size(); ++i)
      if (ft.x.leaves[i].allowed && ft.x.leaves[i].tier == features::TierId::Lob) {
        with_lob = period_of(fsc, ft, {static_cast<alpha::engine::LeafId>(i)});
        has_lob = with_lob.days > 0;
        break;
      }
  }
  const Period &for_expr(const alpha::engine::FeatureTable &ft, const fx::Expr &e) const {
    if (has_lob)
      for (const fx::Node &n : e.nodes)
        if (n.op < 0 && !n.target && ft.x.find(n.feat)->tier == features::TierId::Lob)
          return with_lob;
    return bar_only;
  }
};

using Fails = std::map<std::string, std::string>;
using Recalced = std::map<std::string, alpha::engine::Factor>; // 正式库在当前评估期上的只读重算: 文件 → 因子

// 重算的与盘上读出的是同一组权重 (研究员没在别处换过)
bool same_weights(const alpha::engine::Factor &a, const alpha::engine::Factor &b) {
  return std::ranges::equal(a.holds, b.holds, [](const alpha::engine::FactorHold &x, const alpha::engine::FactorHold &y) { return x.expr == y.expr && x.error == y.error; });
}

// fee / cost = Config 费率与成本口径 (净多空扣口径那一段的冲击 + 税佣); mem = 盘上权重对得上就替掉盘上统计的重算
Result result_of(const alpha::engine::FeatureTable &ft, const SpanCache &spans, const Opened &open, const alpha::engine::FactorDir &dir, const std::string &file, rule::HoldId hold,
                 const rule::Fee &fee, const rule::CostSpec &cost, const Fails &fails, const Recalced *mem = nullptr) {
  alpha::engine::Factor f = alpha::engine::LoadFactor(dir, file, ft);
  if (mem)
    if (const auto it = mem->find(file); it != mem->end() && same_weights(it->second, f))
      f = it->second;
  Result r{.file = f.file, .name = f.name_en, .name_cn = f.name_cn, .tmpl = f.tmpl, .note = f.note, .ret = f.ret};
  r.hay = text::lower(r.name + '\n' + r.name_cn + '\n' + r.tmpl + '\n' + r.note);
  bool opened = true;
  Period now;
  if (!f.tmpl.empty()) {
    const fx::Expr te = ft.reparse(f.tmpl);
    r.twin = twin_of_expr(te);
    now = spans.for_expr(ft, te);
    opened = open.all_open(ft, te);
  }
  bool fresh = true; // 各权重的统计都读得出且在当前评估期上 (挑参数的 Search 那段不论: 参数是候选的一部分, 统计按它在当前评估期上重算)
  const bool searched = std::ranges::any_of(f.holds, [&](const alpha::engine::FactorHold &h) { return h.mark.hold == hold; });
  if (const auto it = fails.find(r.file); it != fails.end())
    r.error = "Search 放弃: " + it->second;
  if (r.error.empty())
    r.error = f.error;
  bool run = true;
  for (const alpha::engine::FactorHold &w : f.holds) {
    if (const std::string &e = w.error.empty() ? w.fail : w.error; !e.empty()) {
      if (r.error.empty())
        r.error = e;
      continue;
    }
    if (w.expr.empty())
      continue;
    const alpha::engine::EvalStat *st = w.stat ? &*w.stat : nullptr;
    run = run && st;
    fresh = fresh && st && now.same(st->scope.pool, st->scope.start_date, st->scope.end_date, st->scope.days);
    const fs::Roll *rl = st ? alpha::engine::RollOf(*st, hold) : nullptr;
    const fs::HoldStat *h = rl ? st->find_hold(hold) : nullptr;
    assert((!rl || (h && h->n_all > 0)) && "有滚动窗须有该持有期的统计行");
    Weight x{rl ? Perf::of(fs::score_of(*rl), *h, st->turn_of(*h).lv[0], cost.amt, fee) : Perf{}, w.expr, rl != nullptr};
    if (rl) {
      x.inpool = static_cast<double>(h->cap) * fs::kGroups;
      for (const alpha::engine::YearStat &y : *st->find_years(hold))
        x.years.push_back({y.year, y.ric, y.wins ? y.med : std::numeric_limits<double>::quiet_NaN(), y.turn});
    }
    r.ws.push_back(std::move(x));
  }
  std::stable_sort(r.ws.begin(), r.ws.end(), [](const Weight &a, const Weight &b) { return a.has != b.has ? a.has : a.score > b.score; });
  const bool seen = opened && r.ret == fs::Ret::Excess; // agent 全程超额口径: 正式库里人切成绝对的因子不进它的视野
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

std::vector<Result> scan(const alpha::engine::FeatureTable &ft, const SpanCache &spans, const Opened &open, const alpha::engine::FactorDir &dir, rule::HoldId hold, const rule::Fee &fee, const rule::CostSpec &cost,
                         const Fails &fails, const Recalced *mem = nullptr) {
  std::vector<Result> out;
  alpha::engine::PruneFactorDir(dir);
  for (const std::string &file : dir.files())
    out.push_back(result_of(ft, spans, open, dir, file, hold, fee, cost, fails, mem));
  sort_results(out);
  return out;
}

std::string leaf_kin(const std::string &code) {
  const auto [g, ws] = LeafWords(code);
  std::string s = g + ".";
  for (size_t k = 0; k < ws.size(); ++k)
    s += (k ? "_" : "") + (measure_word(ws[k]) ? std::string("*") : ws[k]);
  return s;
}

} // namespace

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

std::string LeafCol(const std::string &code) { return code.substr(code.find('.', code.find('.') + 1) + 1); }

std::string FamilyOf(const features::ColMeta &m) {
  const std::string_view f = m.file, pre = "features/node/", ext = ".hpp";
  assert(f.starts_with(pre) && f.ends_with(ext) && "节点文件在 features/node/ 下");
  return std::string(f.substr(pre.size(), f.size() - pre.size() - ext.size()));
}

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
// Desk 实现: 候选台 (GUI 线程)
// =============================================================================
struct Desk::Impl {
  const state::SharedData *data = nullptr;
  Scope sc;
  bool is_test = false;
  alpha::engine::FactorDir dir;
  Opened open;
  std::shared_ptr<const Context> context = std::make_shared<const Context>();
  std::optional<SpanCache> spans;
  std::vector<Result> results, library;
  Fails fails;
  std::map<std::string, std::shared_ptr<const Sweep>> sweeps;
  std::map<std::string, std::vector<std::shared_ptr<const DayTrace>>> days;
  Recalced lib_mem; // 正式库的只读重算 (本次绑定)
  std::shared_ptr<const ViewEnv> env_cache;

  std::shared_ptr<const alpha::engine::FeatureTable> ft() const { return catalog::table(*data, sc.level); }
  alpha::engine::FactorDir formal() const { return alpha::engine::factor_dir_of(sc.pool, ft()->lv); }
  rule::Fee fee() const { return data->config.fee; }
  rule::CostSpec cost() const { return data->config.cost; }

  alpha::engine::FactorScope factor_scope(bool gpu) const {
    alpha::engine::FactorScope fsc;
    [[maybe_unused]] const bool ok = alpha::engine::MakeFactorScope(!data->asset.items.empty(), data->config.cost, ft(), sc.pool, sc.years, gpu, fsc);
    assert(ok && "会话内作用域已就绪");
    fsc.dir = dir;
    return fsc;
  }

  std::shared_ptr<const ViewEnv> view_env() {
    if (env_cache)
      return env_cache;
    auto p = std::make_shared<ViewEnv>();
    ViewEnv &env = *p;
    env.ctx = context;
    env.fsc = factor_scope(false);
    env.opened = open;
    env.cands.reserve(results.size());
    for (const Result &r : results) {
      CandRef cr;
      if (!r.visible) {
        cr.error = "候选 `" + r.name + "` 不在当前可见范围 (" + (r.ret != fs::Ret::Excess ? "收益口径是绝对, 本系统只按超额评" : "评估期或开放集不同") + ")";
      } else if (const Weight *w = r.best()) {
        cr.expr = w->expr;
      } else {
        cr.error = "候选 `" + r.name + "` 没有可用的权重 (" + def(r.verdict).cn + ")";
      }
      env.cands.emplace(r.name, std::move(cr));
    }
    env.orders = data->asset.catalog();
    env.exchs.resize(data->asset.items.size());
    for (size_t i = 0; i < data->asset.items.size(); ++i)
      env.exchs[i] = data->asset.items[i].exch;
    env_cache = std::move(p);
    return env_cache;
  }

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
    results = scan(*ft(), *spans, open, dir, sc.hold, fee(), cost(), fails);
    for (Result &r : results)
      attach_extras(r);
    env_cache.reset();
  }
  void rescan_library() { library = scan(*ft(), *spans, open, formal(), sc.hold, fee(), cost(), {}, &lib_mem); }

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
  // 式子本身: 解析 / 模板规矩 (tmpl: 参数全交 Search + 长度; 具体根式不查) / 根 / 本层叶 / 开放的叶与算子
  std::string expr_err(const std::string &src, fx::Expr &e, bool tmpl) const {
    const std::shared_ptr<const alpha::engine::FeatureTable> t = ft();
    fs::Frame frame = fs::Frame::CS;
    std::string err;
    if (!fx::parse(src, t->lookup(), t->seg, e, err) || (tmpl && !fx::tmpl_ok(e, err)) || !fx::root_frame(e, t->seg, frame, err) || !t->check_grid(e, err))
      return err;
    return open.closed_err(*t, e);
  }

  // 名字与式子各查两处: 已试候选 ⇄ 正式库
  std::string vet(const Cand &c, fx::Expr &e) const {
    if (!alpha::engine::ValidFactorName(c.name))
      return "英文名不合规则: 仅 [A-Za-z0-9_], ≤ 64";
    if (!alpha::engine::ValidFactorNameCn(c.name_cn))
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

    if (std::string err = expr_err(c.expr, e, true); !err.empty())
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

void Desk::bind(const state::SharedData &data, const Scope &sc, bool test) {
  const bool same_cand = impl_->data && catalog::key(impl_->sc, impl_->is_test) == catalog::key(sc, test);
  impl_->data = &data, impl_->sc = sc, impl_->is_test = test;
  impl_->dir = candidates(sc, test);
  if (!same_cand)
    impl_->fails.clear(), impl_->sweeps.clear(), impl_->days.clear();

  const std::shared_ptr<const alpha::engine::FeatureTable> ft = impl_->ft();
  const std::optional<alpha::engine::FactorScope> fsc = fscope_of(data, ft, sc);
  impl_->spans.emplace(fsc, *ft);
  impl_->open = Opened::of(*ft, sc, impl_->spans->has_lob);

  auto cp = std::make_shared<Context>();
  Context &c = *cp;
  c.pool = sc.pool, c.pool_cn = catalog::pool_cn(sc.pool);
  c.level = alpha::engine::factor_level(ft->lv).name;
  c.hold = sc.hold, c.hold_desc = catalog::hold_desc(sc.hold, sc.level);
  c.fee = impl_->fee();
  c.cost = impl_->cost();
  Per<Src, bool> on{};
  std::vector<alpha::engine::LeafId> opened_ids;
  for (size_t i = 0; i < ft->x.leaves.size(); ++i) {
    const alpha::engine::FeatCol &l = ft->x.leaves[i];
    if (!l.allowed)
      continue;
    const Src src = src_of(l);
    const features::ColMeta &m = meta_of(*ft, l);
    Leaf x{.code = l.code,
           .name_cn = m.name_cn,
           .formula = m.formula,
           .desc = m.description,
           .name_en = m.name_en,
           .kind = m.data_type == features::FeatureDataType::CS ? "CS" : "TS",
           .cat2 = features::cat2_manual(m) ? std::string(m.cat_l2) : std::string(),
           .tf = m.ts_tf == features::ts::TfId::None ? "" : features::ts::TF_NAMES[static_cast<size_t>(m.ts_tf)],
           .family = FamilyOf(m),
           .src = src};
    x.kin = leaf_kin(x.code) + "|" + x.tf;
    x.hay = text::lower(x.code + "\n" + x.name_cn + "\n" + x.formula + "\n" + x.desc + "\n" + x.tf + "\n" + x.family);
    if (impl_->open.leaves[i]) {
      on[src] = true;
      opened_ids.push_back(static_cast<alpha::engine::LeafId>(i));
      c.leaves.push_back(x);
    }
    c.all_leaves.push_back(std::move(x));
  }
  for (const Src s : kVals<Src>)
    if (on[s])
      c.srcs += (c.srcs.empty() ? "" : " / ") + std::string(def(s).id);
  c.has_lob = impl_->spans->has_lob;
  alpha::engine::Domain dm;
  const Period base = period_of(fsc, *ft, opened_ids, &dm);
  if (base.days > 0) {
    const std::vector<base::Ymd> ds = dm.stat_dates();
    for (const base::Ymd d : ds)
      c.days.push_back(static_cast<int>(d));
    const AssetAxis &ax = asset_axis();
    const size_t n = dm.rs.axis.size();
    for (size_t i = 0; i < n; ++i)
      c.codes.push_back(ax.code(dm.rs.axis.global(i)));
    c.traded.assign(ds.size() * n, 0);
    if (const std::shared_ptr<const data::orders::Catalog> oc = data.asset.catalog())
      for (size_t d = 0; d < ds.size(); ++d)
        if (const size_t di = oc->day_idx(ds[d]); di < oc->days.size())
          for (size_t i = 0; i < n; ++i)
            c.traded[d * n + i] = !oc->at(di, dm.rs.axis.global(i)).empty();
  }
  c.grid = features::kLevelToken[alpha::engine::factor_level(ft->lv).lvl];
  c.years = sc.years;
  c.window = base.days > 0 ? base.text() : "未就绪";
  c.first = static_cast<int>(base.start), c.last = static_cast<int>(base.end);
  c.seg = ft->seg;
  c.clock = alpha::engine::row_clocks(ft->lv);
  c.open = open_rows(c.clock);
  for (size_t i = 0; i < std::size(fx::kOps); ++i) {
    const fx::OpInfo &o = fx::kOps[i];
    Op x{o.name, o.c_name, fx::operand_tex(o), factor::dom_name(o.out), o.op, o.note};
    if (impl_->open.ops[i])
      c.ops.push_back(x);
    c.all_ops.push_back(std::move(x));
  }
  impl_->context = std::move(cp);
  impl_->lib_mem.clear();
  impl_->rescan_library();
  impl_->rescan_results();
}

const Scope &Desk::scope() const { return impl_->sc; }
bool Desk::test() const { return impl_->is_test; }
const std::shared_ptr<const Context> &Desk::ctx() const { return impl_->context; }
const std::vector<Result> &Desk::results() const { return impl_->results; }
const std::vector<Result> &Desk::library() const { return impl_->library; }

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

LabTask Desk::recalc(std::set<std::string> &seen) const {
  const alpha::engine::FactorDir formal = impl_->formal();
  const auto due = [&](const std::vector<Result> &rs, const alpha::engine::FactorDir &dir) {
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
    const alpha::engine::FactorScope &fsc = b.env.fsc; // 目录 = 候选目录 (只回写候选; 正式库另按 formal 读, 只读重算)
    // 一组文件逐个 Run (Work 只 Run); save = 回写; done(因子) = Run Ok 的
    const auto run = [&](const alpha::engine::FactorDir &dir, const std::vector<std::string> &files, bool save, const std::function<void(const alpha::engine::Factor &)> &done) {
      std::vector<alpha::engine::Factor> fs;
      std::vector<alpha::app::FileJob> jobs;
      for (const std::string &f : files) {
        fs.push_back(alpha::engine::LoadFactor(dir, f, *fsc.ft));
        jobs.push_back({.file = f, .pts = 0});
      }
      return alpha::app::Work(fsc, b.flow, fs, jobs, save,
                              {.at = {},
                               .searched = {},
                               .ran =
                                   [&](const alpha::engine::Factor &f, alpha::engine::Rc rc, const alpha::app::RunTrace &) {
                                     if (rc == alpha::engine::Rc::Ok && done)
                                       done(f);
                                   },
                               .day = {}});
    };
    if (alpha::engine::aborted(run(fsc.dir, tried, /*save=*/true, {})))
      return {};
    Recalced got;
    if (alpha::engine::aborted(run(formal, lib, /*save=*/false, [&](const alpha::engine::Factor &f) { got.emplace(f.file, f); })))
      return {};
    return [got = std::move(got)](std::shared_ptr<Res>, Desk &d) mutable -> std::shared_ptr<Res> {
      for (auto &[f, x] : got)
        d.impl_->lib_mem.insert_or_assign(f, std::move(x));
      d.rescan();
      return nullptr;
    };
  };
}

void Desk::rescan() {
  assert(impl_->data);
  impl_->rescan_library();
  impl_->rescan_results();
}

std::string Desk::search_log(const std::string &file) const {
  const disk::Key k = impl_->dir.of(file);
  return disk::exists(impl_->dir.log, k) ? disk::read(impl_->dir.log, k) : std::string();
}

std::string Desk::vet(const Cand &c) const {
  assert(impl_->data);
  fx::Expr e;
  return impl_->vet(c, e);
}

std::string Desk::vet_root(const std::string &x) const {
  assert(impl_->data);
  fx::Expr e;
  if (std::string err = impl_->expr_err(x, e, false); !err.empty())
    return err;
  return e.is_template() ? "含自由参数" : std::string();
}

Result Unstaged(const Cand &c, std::string why) {
  return {.name = c.name, .name_cn = c.name_cn, .tmpl = c.expr, .note = c.note, .error = std::move(why), .verdict = Verdict::Unstaged, .visible = false};
}

Staged Desk::stage(Cand c) {
  assert(impl_->data);
  const auto bad = [&](std::string why) {
    Result r = Unstaged(c, std::move(why));
    return Staged{.cand = std::move(c), .res = std::move(r)};
  };
  fx::Expr e;
  if (std::string why = impl_->vet(c, e); !why.empty())
    return bad(std::move(why));
  std::string err;
  const std::string file = alpha::engine::AddFactorFile(impl_->dir, *impl_->ft(), c.name, c.name_cn, e.canon, c.note, err);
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

Adopted Desk::adopt(const std::string &name, const Gate &g, bool dry) {
  assert(impl_->data);
  const Result *r = tried(name);
  if (!r) {
    const bool any = std::ranges::any_of(impl_->results, [&](const Result &x) { return x.name == name; });
    return {.why = any ? "候选 `" + name + "` 不可见 (不在当前评估期或开放集上)" : "本作用域没有候选 `" + name + "`"};
  }
  const bool copy = !impl_->is_test && !dry;
  const alpha::engine::FactorDir formal = impl_->formal();
  if (copy && std::filesystem::exists(formal.path(r->file)))
    return {.is = Adopt::Shelved, .r = r};
  if (copy)
    for (const Result &l : impl_->library)
      if (!l.twin.empty() && l.twin == r->twin)
        return {.is = Adopt::Twin, .why = "与正式库因子 `" + l.name + "` 同式" + (l.visible ? "" : " (不在本作用域的可见范围, 列表里不列)"), .r = r};
  if (std::string why = GateMiss(g, *r); !why.empty())
    return {.is = Adopt::Missed, .why = std::move(why), .r = r};
  if (!copy)
    return {.is = Adopt::Passed, .r = r};
  disk::write(formal.file, formal.of(r->file), disk::read(impl_->dir.file, impl_->dir.of(r->file))); // 基进全局, 权重进本作用域的池
  if (const disk::Key k = impl_->dir.of(r->file); disk::exists(impl_->dir.weight, k))
    disk::write(formal.weight, formal.of(r->file), disk::read(impl_->dir.weight, k));
  impl_->rescan_library();
  return {.is = Adopt::Kept, .r = r};
}

void Desk::discard(const std::string &file) {
  assert(impl_->data && !file.empty());
  alpha::engine::DeleteFactorFile(impl_->dir, file);
  disk::remove(impl_->dir.log, impl_->dir.of(file));
  impl_->fails.erase(file), impl_->sweeps.erase(file), impl_->days.erase(file);
  std::erase_if(impl_->results, [&](const Result &r) { return r.file == file; });
  impl_->env_cache.reset();
}

std::shared_ptr<const ViewEnv> Desk::env() {
  assert(impl_->data);
  return impl_->view_env();
}

alpha::engine::FactorScope Desk::factor_scope(bool gpu) const { return impl_->factor_scope(gpu); }

} // namespace agent::app
