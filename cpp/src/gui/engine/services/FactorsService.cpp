// FactorsService — 见头文件. include 因子 CPU 后端头 (EvalCpu → TS/CS Cpu.hpp, Stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "gui/engine/services/FactorsService.hpp"

#include "factor/Dag.hpp"
#include "factor/Search/Config.hpp"
#include "factor/Search/Space.hpp"
#include "gui/engine/Engine.hpp"
#include "misc/profiler.hpp"
#include "nlohmann/json.hpp"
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

template <class Ps>
Rc run_rows(const FactorScope &sc, Lease &F, std::span<FactorRow> rows, const std::vector<size_t> &idx, const std::function<void(size_t)> &on_row,
            DayLines *day, bool write) {
  constexpr bool kDay = std::is_same_v<Ps, DayProbes>;
  ForestPass<Ps> p(sc.ft->y.holds);
  for (const size_t i : idx)
    p.add(*sc.ft, rows[i].expr, rows[i].frame, rows[i].ret);
  if constexpr (kDay)
    for (Ps &q : p.ps)
      q.template at<NavP>().only = day->hold;
  std::vector<const FactorRow *> fin;

  Job j;
  const Rc rc = eval_job(F, sc, p, j);
  p.each(j, rc, [&](int e, int k, const std::string &why) {
    const size_t ri = idx[static_cast<size_t>(e)];
    FactorRow &r = rows[ri];
    assert(r.status != RowState::Done && "每行至多收尾一次");
    r.status = RowState::Done;
    if (!why.empty()) {
      r.error = why;
    } else {
      p.fill(j, k, r);
      r.has_stat = true;
      r.stat_from_file = false;
      fin.push_back(&r);
      if constexpr (kDay)
        day->rows[ri] = day_of(p.ps[static_cast<size_t>(k)], r, day->hold);
    }
    if (on_row)
      on_row(ri);
  });
  if (write && rc == Rc::Ok && !fin.empty())
    WriteFactorStats(sc.dir, fin);
  if constexpr (kDay)
    if (rc == Rc::Ok)
      day->dates = j.dm.stat_dates();
  return rc;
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
    f << strf("[%8.1fs] ", std::chrono::duration<double>(Clock::now() - t0).count()) << s << '\n';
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

using SearchProbes = Probes<HoldP, TurnP>; // 三级 + 逐日 (HoldP::day, 按块拼回评估期; Search 恒一个持有期) + 逐日流水
using HeadProbes = Probes<>;               // 首块定参的几趟: 只看块 (满仓只数) / 纯表达式根的平面 (阈值槽输入)
constexpr Days kHead{0, 1};                // 首块定参的日窗: 首个统计日 = 只装块 0

// 一次 Search: plan → qtab → design → evaluate → finish, 各步 Rc 非 Ok 即止 (end 记日志); 一个作业, 首块定参几趟 + 候选一趟
struct Searcher {
  Lease &F;
  const FactorScope &sc;
  const FeatureTable &ft;
  const FactorRow &row;
  const HoldId hold;
  const bool fresh;
  const int seg;
  const Holds hd;
  SearchResult &res;
  RunLog lg;
  factor::expr::Expr e0;
  std::vector<space::Slot> slots;
  Job job;
  int A = 0, stride = 1, n_chunks = 0;
  int n_pts = 1;                 // 采样点数 (fsearch::n_init; 具体式 = 1)
  std::vector<SearchCand> cands; // 候选 (采样序; 评完按 score 排进 res.cands)
  std::set<std::string> seen;    // 候选的规范串

  Searcher(const FactorScope &s, Lease &f, const FactorRow &r, HoldId h, bool fr, SearchResult &out)
      : F(f), sc(s), ft(*s.ft), row(r), hold(h), fresh(fr), seg(ft.seg), hd(Holds::of({h})), res(out) {
    assert(searchable(row) && "Search 只接模板解析过的因子");
    assert(ft.y.has(hold) && "Search 的持有期须是字段表标签组之一");
    assert(fsearch::search_hold(hold) && "Search 只搜 kSearchHolds 档");
    fs::assert_holds(hd, seg);
    res = SearchResult{};
    lg.t0 = Clock::now();
    PruneFactorDir(sc.dir);
    const std::filesystem::path log_path = sc.dir.log_path(row.file);
    std::filesystem::create_directories(log_path.parent_path());
    lg.f.open(log_path, std::ios::trunc);
    assert(lg.f.is_open() && "Search log 打不开");
    const std::time_t now = std::time(nullptr);
    char ts[32];
    std::strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", std::localtime(&now));
    lg("Search %s  @ %s", row.file.c_str(), ts);
    lg("模板: %s", row.tmpl.c_str());
    lg("后端 %s, 池 %s, 持有期 %s, 收益口径 %s", backend_name(sc.gpu), sc.pool.c_str(), hold_name(hold).c_str(),
       fs::ret_name(row.ret));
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
      if (res.why.empty())
        res.why = job.why;
      lg("中止: %s", res.why.c_str());
    }
    return rc;
  }
  Rc give_up(Rc rc, std::string why) {
    res.why = std::move(why);
    return rc;
  }

  Rc plan() {
    e0 = ft.reparse_at(row.tmpl, hold);
    const int look = space::lookback(e0, seg);
    const factor::expr::Expr ep = e0.placeholder();
    assert(!e0.neg && "模板不带方向 (扫描时已拒)");
    const Root r0{&ep, {row.frame, fs::kFwd, row.ret}};
    const Forest f0 = plant_forest(ft, std::span<const Root>(&r0, 1), {}, /*fuse=*/false);
    const Clock::time_point t_plan = Clock::now();
    const int n_slots = space::slot_count(e0);
    n_pts = n_slots > 0 ? fsearch::n_init(n_slots) : 1;
    if (const Rc rc = open_job(F, sc, forest_need<SearchProbes>(ft, std::span<const Forest>(&f0, 1), n_pts, look, hd, sc.gpu), job); rc != Rc::Ok)
      return rc;
    lg("前带: 模板回看 %d 行 + 持有期 %d 行 + 交接链 %d 天 → %d 天; 后带 %d 天", look, fs::hold_reach(hd, seg), kChainDays, job.bands.front,
       job.bands.back);
    const std::vector<misc::Ymd> &dates = job.dm.dates;
    const int days = static_cast<int>(job.dm.stat_days());
    A = static_cast<int>(job.dm.rs.axis.size());
    lg("评估期 %s ~ %s (%d 天, 所用库落盘日交集的最近 %d 年) + 预热 %zu 天; 滚动窗 %d 天 (评估期 / %d)", misc::dash(job.dm.first()).c_str(),
       misc::dash(dates.back()).c_str(), days, sc.years, job.dm.warm, fs::roll_win(days), fs::kRollParts);
    res.dates = job.dm.stat_dates();
    stride = stride_of(days * seg);
    const Plan &P = job.P;
    const Budget &bud = job.b;
    n_chunks = static_cast<int>(P.chunks.size());
    lg("开库 + 分块: %.1fs", std::chrono::duration<double>(Clock::now() - t_plan).count());
    lg("数据: %d 只 × %d 天, 特征 %d 列, 标签 %d 列, 共享 DAG 槽 %d; 每格 %.0f 字节 (宿主装载) + %.0f (CPU 工作区)", A, days, static_cast<int>(f0.d.feats.size()),
       hd.n, f0.d.n_slots, bud.load, bud.work);
    lg("预算: 内存 %.0f MB%s; 块 ≤ %d 天 + 前带 %d 天 + 后带 %d 天, 共 %d 块, 全部常驻 %s (需 %.0f MB); 每张森林 ≤ %d 候选", P.host / kMiB,
       sc.gpu ? strf(", 显存 %.0f MB", P.vram / kMiB).c_str() : "", P.D, job.bands.front, job.bands.back, n_chunks,
       P.cache + P.max_cells() * bud.work <= P.host ? "是" : "否 (逐块重读)", P.cache / kMiB, batch_of(sc.gpu));
    for (int ci = 0; ci < n_chunks; ++ci) {
      const Chunk &k = P.chunks[static_cast<size_t>(ci)];
      lg("  块 %d: 统计 %s ~ %s (%d 天), 装载 %d 天, %.0f MB", ci + 1, misc::dense(dates[k.s0]).c_str(), misc::dense(dates[k.s1 - 1]).c_str(),
         static_cast<int>(k.s1 - k.s0), k.days(), k.days() * P.per_day * bud.load / kMiB);
    }
    return Rc::Ok;
  }

  // 块后钩子 (各趟同一份): 新装的块记装载日志
  void loaded(const Block &c) {
    if (c.load_s > 0.0)
      lg("装载块 %d/%d: %d 天, %.1fs", static_cast<int>(c.k) + 1, n_chunks, c.ck.days(), c.load_s);
  }

  // 首块上定自由参数区间 (各趟日窗 kHead): 满仓只数 → 槽 → 阈值槽分位表 (槽间依次相依: 一槽一趟)
  Rc qtabs() {
    double n_full = 0.0;
    ForestPass<HeadProbes> head(hd);
    if (const Rc rc = run_job(
            F, job, head,
            [&](const Block &c) {
              loaded(c);
              const fs::Span &s0 = c.s;
              const std::vector<float> &cap = c.y.labels[0]->cap;
              for (int t = s0.t_lo; t < s0.t_hi(); ++t)
                n_full += cap[static_cast<size_t>(t)];
              n_full /= s0.t_hi() - s0.t_lo;
            },
            kHead);
        rc != Rc::Ok)
      return rc;
    lg("满仓一组 %.1f 只 (首块统计行逐行满仓 = 池内标签有效格数 / %d 组的均值; 定参数区间用)", n_full, fs::kGroups);
    const double a_eff = n_full * fs::kGroups;
    slots = space::slots_of(e0, seg, a_eff);
    assert(slots.empty() == !e0.is_template());
    for (const space::Slot &s : slots)
      res.slots.push_back(s.name);
    if (slots.empty())
      lg("无自由参数: 只评模板本身 (定方向)");
    else
      lg("自由参数 %d 个 (区间按池内平均有效资产数 %.0f 定):", static_cast<int>(slots.size()), a_eff);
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
  //   正向评 (模板不带方向; 收益口径 = 因子文件 type); 号 (sign_of) 为负 = 由 roll_of / oriented 改读反向, 规范串加前导 '-'
  Rc evaluate() {
    const Clock::time_point t_pass = Clock::now();
    ForestPass<SearchProbes> p(hd);
    for (const SearchCand &c : cands)
      p.add(ft, c.expr, row.frame, row.ret);
    double load_s = 0.0;
    if (const Rc rc = run_job(F, job, p,
                              [&](const Block &c) {
                                loaded(c);
                                load_s += c.load_s;
                              });
        rc != Rc::Ok)
      return rc == Rc::Broken ? give_up(rc, p.cause(job, 0, rc)) : rc;
    int n_ok = 0;
    for (size_t k = 0; k < cands.size(); ++k) {
      SearchCand &c = cands[k];
      if (!p.cause(job, static_cast<int>(k), Rc::Ok).empty())
        continue;
      const HoldP &hp = p.ps[k].at<HoldP>();
      assert(hp.n_hold == 1);
      const std::vector<fs::Sum> &day = hp.day[0];
      const bool flip = fs::sign_of(hp.roll[0]) < 0;
      std::vector<double> wins;
      c.roll = !flip ? hp.roll[0] : fs::roll_of(day, hold, seg, -1, &wins);
      const std::vector<double> &line = !flip ? hp.wins[0] : wins;
      c.line.assign(line.begin(), line.end());
      c.stat = !flip ? hp.hold[0] : fs::stat_of(fs::oriented(day, -1), hold, seg);
      c.turn = p.ps[k].at<TurnP>().turn(0, 0, day.size()).lv[0];
      if (flip)
        c.expr = factor::expr::flipped(c.expr);
      n_ok += c.roll.ok();
    }
    const int n_cands = static_cast<int>(cands.size());
    res.cands = std::move(cands);
    std::stable_sort(res.cands.begin(), res.cands.end(), [](const SearchCand &a, const SearchCand &b) { return fs::score_of(a.roll) > fs::score_of(b.roll); });
    const double pass_s = std::chrono::duration<double>(Clock::now() - t_pass).count();
    lg("评完: %d 候选 × %d 块, %.1fs (装载 %.1fs, 评估 %.1fs, %.1f ms/候选·块) | 有滚动窗 %d", n_cands, n_chunks, pass_s, load_s, pass_s - load_s,
       1e3 * (pass_s - load_s) / (static_cast<double>(n_cands) * n_chunks), n_ok);
    return Rc::Ok;
  }

  // 最高的一个写成该档权重 (cands 已按 score 降序, 无窗的在末)
  void finish() {
    const std::vector<SearchCand> &cs = res.cands;
    for (size_t i = 0; i < std::min(cs.size(), kLogTop) && cs[i].roll.ok(); ++i) {
      const SearchCand &c = cs[i];
      lg("  %s 中位 %s %+.4f (平均 %+.4f, %d 窗 × %d 天) · 年化多空 中位 %+.1f%% · 全期 mono %+.3f rIC %+.4f 每期毛多空 %.2fbp @ %s", i == 0 ? "*" : " ",
         fs::kTargetName, c.roll.med, c.roll.mean, c.roll.n, c.roll.win, 100.0 * c.roll.ann_med, c.stat.mono, c.stat.ric.mean, 1e4 * fs::ls_period(c.stat), params_of(slots, c).c_str());
    }
    std::vector<SearchWeight> ws;
    if (!cs.empty() && cs.front().roll.ok())
      ws.push_back(SearchWeight{hold, cs.front().expr});
    const SearchMark mk{hold, job.dm.first(), job.dm.dates.back(), static_cast<int>(job.dm.stat_days())};
    WriteFactorSearch(sc.dir, row, fresh, mk, ws);
    res.n_weights = static_cast<int>(ws.size());
    if (ws.empty())
      res.why = strf("没有一个参数点算得出滚动窗 (每窗 ok 行 ≥ %d), 已清掉该 Hold 的权重", fs::kRollMinRows);
    lg("完成: 写入 %d 个权重, 共评 %d 候选", res.n_weights, static_cast<int>(cs.size()));
  }
};

} // namespace

// ============================================================================
// 纯计算核
// ============================================================================

bool MakeFactorsRequest(const SharedData &data, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                        FactorsRequest &req) {
  req = FactorsRequest{.spec = std::move(spec)};
  return MakeFactorScope(data, std::move(ft), pool, years, gpu, req.scope) || req.spec.jobs.empty();
}

SearchTargets SearchTargets::load() {
  SearchTargets t;
  disk::load_config(disk::TargetsFile, [&](const std::string &text) {
    nlohmann::json::parse(text).get_to(t.v);
    return true;
  });
  return t;
}

Holds SearchTargets::of(const std::string &pool, const FeatureTable &ft) const {
  Holds out;
  const std::vector<std::string> *toks = nullptr;
  if (const auto p = v.find(pool); p != v.end())
    if (const auto l = p->second.find(factor_level(ft.lv).name); l != p->second.end())
      toks = &l->second;
  if (!toks) {
    for (int i = 0; i < ft.y.holds.n; ++i)
      if (fsearch::search_hold(ft.y.holds.k[i]))
        out = out.with(ft.y.holds.k[i]);
    return out;
  }
  for (const std::string &tok : *toks)
    if (HoldId h = kHoldT1; hold_parse(tok, h) && ft.y.has(h) && fsearch::search_hold(h))
      out = out.with(h);
  return out;
}

void SearchTargets::set(const std::string &pool, const FeatureTable &ft, Holds hs) {
  std::vector<std::string> &toks = v[pool][factor_level(ft.lv).name];
  toks.clear();
  for (int i = 0; i < hs.n; ++i) {
    assert(ft.y.has(hs.k[i]) && fsearch::search_hold(hs.k[i]));
    toks.emplace_back(hold_token(hs.k[i]));
  }
  disk::write(disk::TargetsFile, {}, nlohmann::json(v).dump(2) + "\n");
}

Holds Unsearched(const FactorRow &r, Holds goal) {
  Holds out;
  if (!searchable(r))
    return out;
  for (int i = 0; i < goal.n; ++i)
    if (std::none_of(r.searched.begin(), r.searched.end(), [&](const SearchMark &m) { return m.hold == goal.k[i]; }))
      out = out.with(goal.k[i]);
  return out;
}

void MarkLack(const FactorScope &sc, std::span<FactorRow> rows) {
  const PoolId pool = pool_id(sc.pool);
  if (!sc.libs[label_lib(pool)].ready()) // 作用域没建成 (资产轴 / 标签库): 整表本就不可评, 不逐行标
    return;
  for (FactorRow &r : rows) {
    if (r.tmpl.empty() || !r.error.empty())
      continue;
    const factor::expr::Expr t = sc.ft->reparse(r.tmpl);
    for (const factor::expr::Node &n : t.nodes)
      if (n.op < 0 && !n.target)
        if (const LibId l = lib_id(pool, sc.ft->x.find(n.feat)->tier); !sc.libs[l].ready()) {
          r.lack = lib_name(l) + " 特征库未建";
          break;
        }
  }
}

void ScanFactors(const FactorScope &sc, std::vector<FactorRow> &out) {
  TraceN("ScanFactors");
  out.clear();
  PruneFactorDir(sc.dir);
  for (const std::string &file : sc.dir.files())
    ScanFactorFile(sc.dir, file, *sc.ft, out);
  MarkLack(sc, out);
  mark_dups(out);
}

Rc SearchFactor(const FactorScope &sc, Lease &F, const FactorRow &tmpl, HoldId hold, bool fresh, SearchResult &out) {
  TraceN("SearchFactor");
  return Searcher(sc, F, tmpl, hold, fresh, out).run();
}

Rc RunFactor(const FactorScope &sc, Lease &F, std::span<FactorRow> rows, const std::function<void(size_t)> &on_row, DayLines *day, bool write) {
  TraceN("RunFactor");
  assert(std::all_of(rows.begin(), rows.end(), [&](const FactorRow &r) { return r.file == rows.front().file; }) && "一次只评一个文件");
  std::vector<size_t> idx;
  for (size_t i = 0; i < rows.size(); ++i)
    if (inspectable(rows[i]))
      idx.push_back(i);
  if (day)
    day->rows.assign(rows.size(), DayLine{});
  if (idx.empty())
    return Rc::Ok;
  return day ? run_rows<DayProbes>(sc, F, rows, idx, on_row, day, write) : run_rows<RunProbes>(sc, F, rows, idx, on_row, nullptr, write);
}

// ============================================================================
// 线程壳
// ============================================================================

int FactorsService::broken() const {
  std::lock_guard<std::mutex> lock(mutex);
  return static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return !r.error.empty(); }));
}

// 扫描 → 逐作业: 逐档 Search (首个落盘后 fresh 让给不清) → 有档落盘则重扫该文件拼回 → Run. work 是 worker 的底稿, rows 是它的发布
bool FactorsService::run(FactorsRequest &req) {
  const FactorScope &sc = req.scope;
  const std::vector<FileJob> &jobs = req.spec.jobs;
  std::vector<FactorRow> work;
  ScanFactors(sc, work);
  for (FactorRow &r : work)
    if (!inspectable(r) || std::none_of(jobs.begin(), jobs.end(), [&](const FileJob &j) { return j.file == r.file; }))
      r.status = RowState::Done;
  const auto sync_all = [&] {
    {
      std::lock_guard<std::mutex> lock(mutex);
      rows = work;
    }
    publish();
  };
  const auto sync = [&](size_t b, size_t n) {
    {
      std::lock_guard<std::mutex> lock(mutex);
      std::copy_n(work.begin() + static_cast<std::ptrdiff_t>(b), n, rows.begin() + static_cast<std::ptrdiff_t>(b));
    }
    publish();
  };
  const auto mark = [&](size_t b, size_t n, RowState s) { // 只有效权重行有状态可言, 别的恒 Done
    for (size_t i = b; i < b + n; ++i)
      work[i].status = inspectable(work[i]) ? s : RowState::Done;
    sync(b, n);
  };
  const auto stop = [&] {
    std::lock_guard<std::mutex> lock(mutex);
    for (FactorRow &r : rows)
      r.status = RowState::Done;
    step.clear();
    return false;
  };
  {
    std::lock_guard<std::mutex> lock(mutex);
    current = req;
    message.clear();
    step.clear();
  }
  sync_all();

  for (size_t ji = 0; ji < jobs.size(); ++ji) {
    const FileJob &job = jobs[ji];
    const auto at = [&](const std::string &what) {
      {
        std::lock_guard<std::mutex> lock(mutex);
        step = strf("[%zu/%zu] %s · %s", ji + 1, jobs.size(), job.file.c_str(), what.c_str());
      }
      publish();
    };
    // 该文件的行 work[b, b + n) (同文件连续)
    const auto first = std::find_if(work.begin(), work.end(), [&](const FactorRow &r) { return r.file == job.file; });
    const size_t b = static_cast<size_t>(first - work.begin());
    size_t n = static_cast<size_t>(std::find_if(first, work.end(), [&](const FactorRow &r) { return r.file != job.file; }) - first);
    if (n == 0) // 扫描时已不在 (外部删了)
      continue;
    mark(b, n, RowState::Running);

    bool wrote = false, fresh = job.fresh;
    const std::span<const FactorRow> file(work.data() + b, n);
    const auto tmpl = std::find_if(file.begin(), file.end(), searchable);
    for (const HoldId h : job.search) {
      if (tmpl == file.end()) // BROKEN (扫描时外部改坏了)
        break;
      at("Search " + hold_name(h));
      SearchResult out;
      Rc rc = Rc::Cancel;
      if (Lease F = lease(); F)
        rc = SearchFactor(sc, F, *tmpl, h, fresh, out);
      if (!settle(rc))
        return stop();
      if (!out.why.empty()) {
        std::lock_guard<std::mutex> lock(mutex);
        message = job.file + " " + hold_name(h) + ": " + out.why;
      }
      wrote = wrote || rc == Rc::Ok;
      fresh = fresh && rc != Rc::Ok;
    }
    if (wrote) { // 权重换了: 该文件重扫拼回 (行数可变)
      std::vector<FactorRow> fr;
      ScanFactorFile(sc.dir, job.file, *sc.ft, fr);
      MarkLack(sc, fr);
      const auto at_b = work.begin() + static_cast<std::ptrdiff_t>(b);
      work.insert(work.erase(at_b, at_b + static_cast<std::ptrdiff_t>(n)), fr.begin(), fr.end());
      n = fr.size();
      mark_dups(work);
      sync_all();
    }
    if (!job.search.empty() && !wrote) { // 各档都放弃了: 文件没动, 不必 Run
      mark(b, n, RowState::Done);
      continue;
    }

    at("Run");
    mark(b, n, RowState::Running);
    Rc rc = Rc::Cancel;
    if (Lease F = lease(); F)
      rc = RunFactor(sc, F, std::span(work).subspan(b, n), [&](size_t i) { sync(b + i, 1); });
    if (!settle(rc))
      return stop();
  }
  {
    std::lock_guard<std::mutex> lock(mutex);
    step.clear();
  }
  publish();
  return true;
}

} // namespace GUI::Engine
