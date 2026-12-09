// FactorsService — 见头文件. include 因子 CPU 后端头 (EvalCpu → TS/CS Cpu.hpp, Stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "gui/engine/services/FactorsService.hpp"

#include "factor/Dag.hpp"
#include "factor/Search/Config.hpp"
#include "factor/Search/Space.hpp"
#include "gui/engine/Engine.hpp"
#include "misc/profiler.hpp"
#include "shared/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdarg>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>

namespace GUI::Engine {

namespace {

namespace space = factor::search::space;
namespace fs = factor::stat;
namespace fsearch = factor::search;
using Clock = std::chrono::steady_clock;

constexpr double kMiB = 1024.0 * 1024.0;
constexpr size_t kLogTop = 10; // 日志里列的最好点数

std::string vstrf(const char *f, va_list ap) {
  char buf[4096];
  const int n = std::vsnprintf(buf, sizeof(buf), f, ap);
  assert(n >= 0 && n < static_cast<int>(sizeof(buf)) && "格式化超长");
  (void)n;
  return buf;
}
__attribute__((format(printf, 1, 2))) std::string strf(const char *f, ...) {
  va_list ap;
  va_start(ap, f);
  std::string s = vstrf(f, ap);
  va_end(ap);
  return s;
}

double secs(Clock::time_point t0) { return std::chrono::duration<double>(Clock::now() - t0).count(); }

// 跨行查重: 同 hold 同一具体规范串 (含方向) 的后者指向前者
void mark_dups(std::vector<FactorRow> &rows) {
  std::map<std::tuple<int, std::string>, std::string> seen;
  for (FactorRow &w : rows) {
    w.dup_of.clear();
    if (w.expr.empty())
      continue;
    if (const auto [it, added] = seen.try_emplace(std::tuple{w.hold_src, w.expr}, w.key); !added)
      w.dup_of = it->second;
  }
}

// 一个因子的行追加进 out, 带本池缺库 (LackOf)
void rows_of(const FactorScope &sc, const Factor &f, std::vector<FactorRow> &out) {
  const size_t b = out.size();
  RowsOf(f, *sc.ft, out);
  const std::string lack = LackOf(sc, f);
  for (size_t i = b; i < out.size(); ++i)
    out[i].lack = lack;
}

// ============================================================================
// Search
// ============================================================================

struct RunLog {
  std::ofstream f;
  Clock::time_point t0;
  __attribute__((format(printf, 2, 3))) void operator()(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    const std::string s = vstrf(fmt, ap);
    va_end(ap);
    f << strf("[%8.1fs] ", secs(t0)) << s << '\n';
    f.flush();
  }
};

std::string slot_text(const space::Slot &s, double v) { return s.integer ? strf("%d", static_cast<int>(v)) : strf("%.4g", v); }
std::string slot_val(const space::Slot &s, double u) { return slot_text(s, space::to_v(s, u)); }
std::string params_of(const std::vector<space::Slot> &slots, const SearchCand &c) {
  std::string out = factor::expr::negated(c.expr) ? "取反 " : "";
  for (size_t j = 0; j < slots.size(); ++j)
    out += (j ? ", " : "") + slots[j].name + "=" + slot_text(slots[j], c.v[j]);
  return out;
}
const char *coord_name(const space::Slot &s) {
  if (s.key == space::Key::D)
    return "log2";
  if (s.key == space::Key::W)
    return s.proj ? "tan" : "线性";
  switch (s.kdom) {
  case factor::KDom::OPEN01:
    return "logit";
  case factor::KDom::GE0:
  case factor::KDom::ANY:
    return "logit分位";
  case factor::KDom::TOD:
    return "行";
  default:
    return "log2";
  }
}

int stride_of(int T) { return std::max(1, T / factor::search::kQtabRows); }
struct Samp {
  int t_first = 0, n_rows = 0;
};
// 块 0 (首块, 块首 = 评估域首行) 的统计行上每 stride 行取一行
Samp samp_of(int t_hi, int t_lo, int stride) {
  int t = t_lo;
  while (t % stride != 0)
    ++t;
  return {t, t < t_hi ? (t_hi - 1 - t) / stride + 1 : 0};
}

using SearchProbes = Probes<HoldP, TurnP>; // 三级 + 逐日 (自动定向; Search 恒一个持有期) + 逐日流水
using HeadProbes = Probes<>;               // 阈值槽分位表的一趟: 只取纯表达式根的平面
constexpr Days kHead{0, 1};                // 首块定参的日窗: 首个统计日 = 只装块 0

// 一次 Search: plan → qtabs → design → evaluate → finish, 各步 Rc 非 Ok 即止 (end 记日志); 一个作业, 首块定参几趟 + 候选一趟
struct Searcher {
  Lease &F;
  const FactorScope &sc;
  const FeatureTable &ft;
  Factor &f;
  const HoldId hold;
  const int seg;
  const Holds hd;
  SearchTrace &tr;
  RunLog lg;
  factor::expr::Expr e0;
  std::vector<space::Slot> slots;
  Job job;
  int A = 0, stride = 1;
  int n_pts = 1;                 // 采样点数 (fsearch::n_init; 具体式 = 1)
  std::vector<SearchCand> cands; // 候选 (采样序; 评完按 score 排进 tr.cands)
  std::set<std::string> seen;    // 候选的规范串

  Searcher(const FactorScope &s, Lease &l, Factor &x, HoldId h, SearchTrace &out)
      : F(l), sc(s), ft(*s.ft), f(x), hold(h), seg(ft.seg), hd(Holds::of({h})), tr(out) {
    assert(f.searchable() && "Search 只接模板解析过的因子");
    assert(ft.y.has(hold) && "Search 的持有期须是字段表标签组之一");
    assert(fsearch::search_hold(hold) && "Search 只搜 kSearchHolds 档");
    fs::assert_holds(hd, seg);
    tr = SearchTrace{};
    lg.t0 = Clock::now();
    const std::filesystem::path log_path = sc.dir.log_path(f.file);
    std::filesystem::create_directories(log_path.parent_path());
    lg.f.open(log_path, std::ios::trunc);
    assert(lg.f.is_open() && "Search log 打不开");
    const std::time_t now = std::time(nullptr);
    char ts[32];
    std::strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", std::localtime(&now));
    lg("Search %s  @ %s", f.file.c_str(), ts);
    lg("模板: %s", f.tmpl.c_str());
    lg("后端 %s, 池 %s, 持有期 %s, 收益口径 %s", backend_name(sc.gpu), sc.pool.c_str(), hold_name(hold).c_str(), fs::ret_name(f.ret));
  }

  Rc run() {
    for (Rc (Searcher::*step)() : {&Searcher::plan, &Searcher::qtabs, &Searcher::design, &Searcher::evaluate})
      if (const Rc rc = (this->*step)(); rc != Rc::Ok)
        return end(rc);
    finish();
    return Rc::Ok;
  }

  Rc end(Rc rc) {
    if (rc == Rc::Cancel) {
      lg("已取消");
    } else if (rc == Rc::Stale) {
      lg("中止: %s", kStaleMsg);
    } else {
      if (tr.why.empty())
        tr.why = job.why;
      lg("中止: %s", tr.why.c_str());
    }
    return rc;
  }
  Rc give_up(Rc rc, std::string why) {
    tr.why = std::move(why);
    return rc;
  }

  Rc plan() {
    const Clock::time_point t0 = Clock::now();
    e0 = ft.reparse_at(f.tmpl, hold);
    const int look = space::lookback(e0, seg);
    const factor::expr::Expr ep = e0.placeholder();
    assert(!e0.neg && "模板不带方向 (扫描时已拒)");
    const Root r0{&ep, {f.frame, fs::kFwd, f.ret}};
    const Forest f0 = plant_forest(ft, std::span<const Root>(&r0, 1), {}, /*fuse=*/false);
    const int n_slots = space::slot_count(e0);
    n_pts = n_slots > 0 ? fsearch::n_init(n_slots) : 1;
    if (const Rc rc = open_job(F, sc, forest_need<SearchProbes>(ft, std::span<const Forest>(&f0, 1), n_pts, look, hd, sc.gpu), job); rc != Rc::Ok)
      return rc;
    const int days = static_cast<int>(job.dm.stat_days());
    const Plan &P = job.P;
    const Budget &bud = job.b;
    A = static_cast<int>(job.dm.rs.axis.size());
    stride = stride_of(days * seg);
    tr.dates = job.dm.stat_dates();
    lg("评估期 %s ~ %s (%d 天, 所用库落盘日交集的最近 %d 年) + 预热 %zu 天; 滚动窗 %d 天 (评估期 / %d)", misc::dash(job.dm.first()).c_str(),
       misc::dash(job.dm.dates.back()).c_str(), days, sc.years, job.dm.warm, fs::roll_win(days), fs::kRollParts);
    lg("前带 %d 天 (模板回看 %d 行 + 持有期 %d 行 + 交接链 %d 天), 后带 %d 天", job.bands.front, look, fs::hold_reach(hd, seg), kChainDays, job.bands.back);
    lg("数据: %d 只 × %d 天, 特征 %d 列, 标签 %d 列, 共享 DAG 槽 %d; 每格 %.0f + %.0f 字节 (装载 + 工作区)", A, days, static_cast<int>(f0.d.feats.size()), hd.n,
       f0.d.n_slots, bud.load, bud.work);
    lg("预算: 内存 %.0f MB%s; %zu 块 (每块 ≤ %d 天), 全部常驻 %s; 每张森林 ≤ %d 候选; 开库 + 分块 %.1fs", P.host / kMiB,
       sc.gpu ? strf(", 显存 %.0f MB", P.vram / kMiB).c_str() : "", P.chunks.size(), P.D, P.cache + P.max_cells() * bud.work <= P.host ? "是" : "否 (逐块重读)",
       batch_of(sc.gpu), secs(t0));
    return Rc::Ok;
  }

  // 首块上定自由参数区间 (各趟日窗 kHead): 满仓只数 → 槽 → 阈值槽分位表 (槽间依次相依: 一槽一趟)
  Rc qtabs() {
    double n_full = 0.0;
    NoPass head;
    if (const Rc rc = run_job(
            F, job, head,
            [&](const Block &c) {
              const fs::Span &s0 = c.s;
              const std::vector<float> &cap = c.y.labels[0]->cap;
              for (int t = s0.t_lo; t < s0.t_hi(); ++t)
                n_full += cap[static_cast<size_t>(t)];
              n_full /= s0.t_hi() - s0.t_lo;
            },
            kHead);
        rc != Rc::Ok)
      return rc;
    const double a_eff = n_full * fs::kGroups;
    slots = space::slots_of(e0, seg, a_eff);
    assert(slots.empty() == !e0.is_template());
    for (const space::Slot &s : slots)
      tr.slots.push_back(s.name);
    lg("满仓一组 %.1f 只 (首块逐行 池内标签有效格数 / %d 组 的均值); 自由参数 %d 个 (区间按池内平均有效资产数 %.0f 定)", n_full, fs::kGroups, static_cast<int>(slots.size()),
       a_eff);
    for (const space::Slot &s : slots)
      lg("  %-24s 坐标 %-8s 区间 [%.3g, %.3g] 中性 u0=%.3g%s", s.name.c_str(), coord_name(s), s.u_lo, s.u_hi, s.u0, s.integer ? " 整数" : "");
    for (size_t jj = slots.size(); jj-- > 0;)
      if (space::needs_qtab(slots[jj]))
        if (const Rc rc = qtab(slots[jj]); rc != Rc::Ok)
          return rc;
    return Rc::Ok;
  }

  // 阈值槽 sl 的分位表: 中性式里该槽算子的输入子式 = 纯表达式根, 一趟取它在块 0 抽样行上的池内值
  Rc qtab(space::Slot &sl) {
    const factor::expr::Expr ec = space::neutral(e0, slots, seg);
    const factor::expr::Node &nd = ec.nodes[static_cast<size_t>(sl.node)];
    assert(factor::expr::kOps[nd.op].arity >= 1);
    const std::string key = factor::expr::to_string(ec, nd.args[0]);
    const factor::expr::Expr in = ft.reparse(key);
    ForestPass<HeadProbes> q(hd);
    const int k = q.add_plain(in);
    std::vector<float> tab;
    if (const Rc rc = run_job(
            F, job, q,
            [&](const Block &c) {
              assert(c.k == 0 && "分位表只取首块");
              const factor::check::Plane *p = q.plane(F, k);
              if (!p)
                return;
              const fs::Span &s = c.s;
              const Samp sm = samp_of(s.t_hi(), s.t_lo, stride);
              const uint8_t *gate = c.y.gate;
              for (int r = 0; r < sm.n_rows; ++r)
                for (int a = 0; a < A; ++a) {
                  const size_t i = static_cast<size_t>(sm.t_first + r * stride) * A + a;
                  if (p->m[i] && gate[i])
                    tab.push_back(sl.kdom == factor::KDom::GE0 ? std::fabs(p->v[i]) : p->v[i]);
                }
            },
            kHead);
        rc != Rc::Ok)
      return rc;
    if (const std::string why = q.cause(job, k, Rc::Ok); !why.empty())
      return give_up(Rc::Broken, why);
    std::sort(tab.begin(), tab.end());
    if (tab.size() < 2 || !(tab.front() < tab.back()))
      return give_up(Rc::Empty, "阈值槽 " + sl.name + " 的输入在块 0 抽样行上是常量, 搜不动");
    const size_t n_tab = tab.size();
    space::set_qtab(sl, std::move(tab));
    lg("分位表: %s ← %zu 个值 (输入 %s), 区间 [%s, %s], 中性 %s", sl.name.c_str(), n_tab, key.c_str(), slot_val(sl, sl.u_lo).c_str(), slot_val(sl, sl.u_hi).c_str(),
       slot_val(sl, sl.u0).c_str());
    return Rc::Ok;
  }

  // 一个采样点 → 候选 (取整后与已有的同串即并); 参数不合法 → false
  bool add_cand(const std::vector<double> &u) {
    factor::expr::Expr e;
    if (!space::apply(e0, slots, u, seg, e))
      return false;
    if (!seen.insert(e.canon).second)
      return true;
    SearchCand &c = cands.emplace_back();
    c.expr = e.canon;
    for (size_t j = 0; j < slots.size(); ++j) {
      const double raw = space::to_v(slots[j], u[j]);
      c.v.push_back(slots[j].key == space::Key::D ? raw : static_cast<double>(factor::expr::kv_of(raw)));
    }
    return true;
  }
  Rc design() {
    if (slots.empty()) {
      [[maybe_unused]] const bool ok = add_cand({});
      assert(ok && "具体式恒合法");
      return Rc::Ok;
    }
    assert(static_cast<int>(slots.size()) == space::slot_count(e0));
    int n_bad = 0;
    for (const std::vector<double> &u : space::design(slots, n_pts, space::seed_of(e0.canon)))
      n_bad += !add_cand(u);
    lg("采样: %zu 槽 R_d %d 点 → 不合法 %d, 取整去重后 %d 候选", slots.size(), n_pts, n_bad, static_cast<int>(cands.size()));
    return cands.empty() ? give_up(Rc::Empty, "采样点无一参数合法 (值域互斥?), 文件不动") : Rc::Ok;
  }

  // 候选一趟 (全期): 候选 = 因子根 (规范串各不同, 根号 = 候选序), 作业已按模板占位开好, 直接跑 (init 时种森林批).
  //   正向评 (模板不带方向; 收益口径 = 因子文件 type), 逐根自动定向 (HoldP::orient): 号为负即规范串加前导 '-'
  Rc evaluate() {
    const Clock::time_point t0 = Clock::now();
    ForestPass<SearchProbes> p(hd);
    for (const SearchCand &c : cands)
      p.add(ft, {c.expr, f.frame, f.ret});
    for (SearchProbes &q : p.ps)
      q.at<HoldP>().orient = true;
    double load_s = 0.0;
    if (const Rc rc = run_job(F, job, p, [&](const Block &c) { load_s += c.load_s; }); rc != Rc::Ok)
      return rc == Rc::Broken ? give_up(rc, p.cause(job, 0, rc)) : rc;
    for (size_t k = 0; k < cands.size(); ++k) {
      if (!p.cause(job, static_cast<int>(k), Rc::Ok).empty())
        continue;
      SearchCand &c = cands[k];
      const HoldP &hp = p.ps[k].at<HoldP>();
      c.roll = hp.roll[0];
      c.line.assign(hp.wins[0].begin(), hp.wins[0].end());
      c.stat = hp.hold[0];
      c.turn = p.ps[k].at<TurnP>().turn(0, 0, hp.day[0].size()).lv[0];
      if (hp.sign < 0)
        c.expr = factor::expr::flipped(c.expr);
    }
    const double n = static_cast<double>(cands.size() * job.P.chunks.size()), pass_s = secs(t0);
    tr.cands = std::move(cands);
    std::stable_sort(tr.cands.begin(), tr.cands.end(), [](const SearchCand &a, const SearchCand &b) { return fs::score_of(a.roll) > fs::score_of(b.roll); });
    lg("评完: %zu 候选 × %zu 块, %.1fs (装载 %.1fs, 评估 %.1f ms/候选·块) | 有滚动窗 %d", tr.cands.size(), job.P.chunks.size(), pass_s, load_s, 1e3 * (pass_s - load_s) / n,
       static_cast<int>(std::ranges::count_if(tr.cands, [](const SearchCand &c) { return c.roll.ok(); })));
    return Rc::Ok;
  }

  // 结局: 该档整项换成 {评估期, 最高的一个 (tr.cands 已按 score 降序, 无窗的在末)}
  void finish() {
    const SearchCand *best = tr.best();
    for (size_t i = 0; i < std::min(tr.cands.size(), kLogTop) && tr.cands[i].roll.ok(); ++i) {
      const SearchCand &c = tr.cands[i];
      lg("  %s 中位 %s %+.4f (平均 %+.4f, %d 窗 × %d 天) · 年化多空 中位 %+.1f%% · 全期 mono %+.3f rIC %+.4f 每期毛多空 %.2fbp @ %s", i == 0 ? "*" : " ",
         fs::kTargetName, c.roll.med, c.roll.mean, c.roll.n, c.roll.win, 100.0 * c.roll.ann_med, c.stat.mono, c.stat.ric.mean, 1e4 * fs::ls_period(c.stat), params_of(slots, c).c_str());
    }
    if (!best)
      tr.why = strf("没有一个参数点算得出滚动窗 (每窗 ok 行 ≥ %d): 该 Hold 无权重", fs::kRollMinRows);
    lg("完成: %s", best ? "最高的一个即该 Hold 的权重" : "该 Hold 无权重");
    FactorHold h{.mark = {hold, job.dm.first(), job.dm.dates.back(), static_cast<int>(job.dm.stat_days())}, .expr = best ? best->expr : std::string()};
    if (FactorHold *x = f.find(hold))
      *x = std::move(h);
    else
      f.holds.insert(std::ranges::find_if(f.holds, [&](const FactorHold &y) { return y.mark.hold > hold; }), std::move(h)); // 档序
  }
};

// ============================================================================
// Run
// ============================================================================

using RunProbes = EvalProbes<>;
using DayProbes = EvalProbes<NavP>;

DayLine day_of(const DayProbes &p, const EvalStat &st, HoldId hold) {
  const factor::stat::HoldStat *h = st.find_hold(hold);
  assert(h && "逐日序列的持有期须是本层标签组之一");
  const int hi = static_cast<int>(h - st.hold);
  const HoldP &hp = p.at<HoldP>();
  DayLine o{.ric = {}, .nav = p.at<NavP>().out};
  for (size_t i = 0; i < hp.day[hi].size(); ++i)
    o.ric.push_back(hp.day_ric(hi, i));
  for (int l = 0; l < kNavLs; ++l)
    o.turn[l] = static_cast<float>(factor::stat::turn_annual(*h, st.turn_of(*h).lv[l]));
  return o;
}

// 一组因子的有效权重档 = 森林的条目 (条目 e → (因子 i, 档 k)), 共享一个作业
template <class Ps>
Rc run_with(const FactorScope &sc, Lease &F, std::span<Factor *const> fs, RunTrace &tr) {
  constexpr bool kDay = std::is_same_v<Ps, DayProbes>;
  ForestPass<Ps> p(sc.ft->y.holds);
  std::vector<std::pair<size_t, size_t>> at;
  tr.dates.clear();
  tr.lines.assign(fs.size(), {});
  for (size_t i = 0; i < fs.size(); ++i) {
    const Factor &f = *fs[i];
    if constexpr (kDay)
      tr.lines[i].resize(f.holds.size());
    for (size_t k = 0; k < f.holds.size(); ++k)
      if (f.holds[k].weighted()) {
        p.add(*sc.ft, {f.holds[k].expr, f.frame, f.ret});
        at.emplace_back(i, k);
      }
  }
  if (at.empty())
    return Rc::Ok;
  if constexpr (kDay)
    for (Ps &q : p.ps)
      q.template at<NavP>().only = *tr.day;
  Job j;
  const Rc rc = eval_job(F, sc, p, j);
  p.each(j, rc, [&](int e, int k, const std::string &why) {
    const auto [i, h] = at[static_cast<size_t>(e)];
    FactorHold &o = fs[i]->holds[h];
    o.fail = why;
    if (!why.empty()) {
      o.stat.reset();
      return;
    }
    p.fill(j, k, o.stat.emplace());
    if constexpr (kDay)
      tr.lines[i][h] = day_of(p.ps[static_cast<size_t>(k)], *o.stat, *tr.day);
  });
  if constexpr (kDay)
    if (rc == Rc::Ok)
      tr.dates = j.dm.stat_dates();
  return rc;
}

// 有有效权重且不缺库的因子按评估域 (所用库) 分组, 组内按原序, 一组至多 kRunFiles 个
std::vector<std::vector<Factor *>> run_groups(const FactorScope &sc, std::span<Factor *const> fs) {
  const PoolId pool = pool_id(sc.pool);
  std::map<LibMask, std::vector<Factor *>> by;
  for (Factor *f : fs)
    if (std::ranges::any_of(f->holds, &FactorHold::weighted) && LackOf(sc, *f).empty())
      by[libs_of(*sc.ft, pool, f->tmpl)].push_back(f);
  std::vector<std::vector<Factor *>> gs;
  for (const auto &[_, v] : by)
    for (size_t b = 0; b < v.size(); b += kRunFiles)
      gs.emplace_back(v.begin() + static_cast<std::ptrdiff_t>(b), v.begin() + static_cast<std::ptrdiff_t>(std::min(v.size(), b + kRunFiles)));
  return gs;
}

} // namespace

// ============================================================================
// 计算核: Search ⇄ Run
// ============================================================================

std::string LackOf(const FactorScope &sc, const Factor &f) {
  const PoolId pool = pool_id(sc.pool);
  if (!f.searchable() || !sc.libs[label_lib(pool)].ready()) // 作用域没建成 (资产轴 / 标签库): 整表本就不可评, 不逐个标
    return {};
  for (const factor::expr::Node &n : sc.ft->reparse(f.tmpl).nodes)
    if (n.op < 0 && !n.target)
      if (const LibId l = lib_id(pool, sc.ft->x.find(n.feat)->tier); !sc.libs[l].ready())
        return lib_name(l) + " 特征库未建";
  return {};
}

Rc Search(const FactorScope &sc, Lease &F, Factor &f, HoldId hold, SearchTrace &tr) {
  TraceN("Search");
  return Searcher(sc, F, f, hold, tr).run();
}

Rc Run(const FactorScope &sc, Lease &F, std::span<Factor *const> fs, RunTrace &tr) {
  TraceN("Run");
  return tr.day ? run_with<DayProbes>(sc, F, fs, tr) : run_with<RunProbes>(sc, F, fs, tr);
}

// ============================================================================
// 作业: Work
// ============================================================================

Rc Work(const FactorScope &sc, const FactorFlow &fl, std::span<Factor> fs, std::span<const FileJob> jobs, bool save, const WorkHooks &h) {
  const auto at = [&](const std::string &what, const std::string &file, size_t i, size_t n) {
    if (h.at)
      h.at(what, file, i, n);
  };
  const auto land = [&](const Factor &f) {
    if (save)
      SaveFactor(sc.dir, f);
  };
  const auto run = [&](std::span<Factor *const> ps) {
    const std::vector<std::vector<Factor *>> gs = run_groups(sc, ps);
    for (size_t gi = 0; gi < gs.size(); ++gi) {
      const std::vector<Factor *> &g = gs[gi];
      at("Run", g[0]->file + (g.size() > 1 ? strf(" (+%zu)", g.size() - 1) : ""), gi + 1, gs.size());
      RunTrace tr{.day = h.day};
      Rc rc = Rc::Cancel;
      if (Lease F(fl); F)
        rc = Run(sc, F, g, tr);
      if (aborted(rc))
        return rc;
      if (rc == Rc::Ok)
        for (const Factor *f : g)
          land(*f);
      if (h.ran)
        h.ran(g, rc, tr);
    }
    return Rc::Ok;
  };
  std::vector<Factor *> runs; // 不带档的作业: 末了合起来一次 Run
  for (size_t ji = 0; ji < jobs.size(); ++ji) {
    const FileJob &job = jobs[ji];
    const auto it = std::ranges::find(fs, job.file, &Factor::file);
    if (it == fs.end()) // 扫描后外部删了
      continue;
    Factor &f = *it;
    if (job.search.n == 0) {
      runs.push_back(&f);
      continue;
    }
    if (!f.searchable() || !LackOf(sc, f).empty()) // 外部改坏了 / 缺库: 不搜
      continue;
    bool dirty = job.prune && f.keep(job.search);
    if (dirty)
      land(f);
    for (int i = 0; i < job.search.n; ++i) {
      const HoldId hold = job.search.k[i];
      at("Search " + hold_name(hold), f.file, ji + 1, jobs.size());
      SearchTrace tr;
      Rc rc = Rc::Cancel;
      if (Lease F(fl); F)
        rc = Search(sc, F, f, hold, tr);
      if (aborted(rc))
        return rc;
      if (rc == Rc::Ok) {
        dirty = true;
        land(f);
      }
      if (h.searched)
        h.searched(f, hold, rc, tr);
    }
    Factor *one[] = {&f};
    if (const Rc rc = dirty ? run(one) : Rc::Ok; aborted(rc))
      return rc;
  }
  return run(runs);
}

// ============================================================================
// 线程壳
// ============================================================================

bool MakeFactorsRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                        FactorsRequest &req) {
  req = FactorsRequest{.spec = std::move(spec)};
  return MakeFactorScope(data, std::move(ft), pool, years, gpu, req.scope) || req.spec.jobs.empty();
}

int FactorsService::broken() const {
  std::lock_guard<std::mutex> lock(mutex);
  return static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return !r.error.empty(); }));
}

// 扫描 → Work; fs 是 worker 的底稿 (work = 其行, 一个因子的行连续), rows 是它的发布: 每个单位做完即换上该因子的行重发
bool FactorsService::run(FactorsRequest &req) {
  const FactorScope &sc = req.scope;
  PruneFactorDir(sc.dir);
  std::vector<Factor> fs;
  for (const std::string &file : sc.dir.files())
    fs.push_back(LoadFactor(sc.dir, file, *sc.ft));
  std::vector<FactorRow> work;
  for (const Factor &f : fs)
    rows_of(sc, f, work);
  const auto sync = [&] {
    mark_dups(work);
    {
      std::lock_guard<std::mutex> lock(mutex);
      rows = work;
    }
    publish();
  };
  const auto refresh = [&](const Factor &f) {
    const auto b = std::ranges::find(work, f.file, &FactorRow::file);
    const auto e = std::find_if(b, work.end(), [&](const FactorRow &r) { return r.file != f.file; });
    std::vector<FactorRow> fr;
    rows_of(sc, f, fr);
    work.insert(work.erase(b, e), fr.begin(), fr.end());
  };
  {
    std::lock_guard<std::mutex> lock(mutex);
    current = req;
    message.clear();
    step.clear(), step_file.clear(), step_i = step_n = 0;
  }
  sync();
  const Rc rc = Work(sc, flow(), fs, req.spec.jobs, /*save=*/true,
                     {.at =
                          [&](const std::string &what, const std::string &file, size_t i, size_t n) {
                            {
                              std::lock_guard<std::mutex> lock(mutex);
                              step = what, step_file = file, step_i = i, step_n = n;
                            }
                            publish();
                          },
                      .searched =
                          [&](const Factor &f, HoldId h, Rc, const SearchTrace &tr) {
                            if (!tr.why.empty()) {
                              std::lock_guard<std::mutex> lock(mutex);
                              message = f.file + " " + hold_name(h) + ": " + tr.why;
                            }
                            refresh(f);
                            sync();
                          },
                      .ran =
                          [&](std::span<Factor *const> g, Rc, const RunTrace &) {
                            for (const Factor *f : g)
                              refresh(*f);
                            sync();
                          },
                      .day = {}});
  {
    std::lock_guard<std::mutex> lock(mutex);
    step.clear(), step_file.clear(), step_i = step_n = 0;
  }
  if (!settle(rc))
    return false;
  publish();
  return true;
}

} // namespace GUI::Engine
