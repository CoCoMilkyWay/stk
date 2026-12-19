// FactorsService — 见头文件. include 因子 CPU 后端头 (EvalCpu → TS/CS Cpu.hpp, stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/app/FactorsService.hpp"

#include "alpha/engine/Engine.hpp"
#include "base/Format.hpp"
#include "base/Profiler.hpp"
#include "factor/search/Config.hpp"
#include "factor/search/Space.hpp"
#include "state/SharedData.hpp"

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

namespace alpha::app {

namespace {

namespace space = factor::search::space;
namespace st = factor::stat;
namespace search = factor::search;
using Clock = std::chrono::steady_clock;

constexpr double kMiB = 1024.0 * 1024.0;
constexpr size_t kLogTop = 10;    // 日志里列的最好点数
constexpr double kCandFrac = 0.5; // Search 一趟候选的常驻统计 (SearchProbes 逐日) 至多占内存预算的份额; 多出的分趟评

using base::strf;
using base::vstrf;

double secs(Clock::time_point t0) { return std::chrono::duration<double>(Clock::now() - t0).count(); }

// 跨文件查重: 同一模板 (不看参数 / 方向 / 持有期) 的两边都标: 后来者各行指向首个用它的文件, 首个文件各行 (连续) 指向它遇到的第一个后来者
void mark_dups(std::vector<engine::FactorRow> &rows) {
  for (engine::FactorRow &w : rows)
    w.dup_of.clear();
  std::map<std::string, size_t> seen; // 模板 → 首个用它的文件的首行
  for (size_t i = 0; i < rows.size(); ++i) {
    engine::FactorRow &w = rows[i];
    if (w.tmpl.empty())
      continue;
    const auto [it, added] = seen.try_emplace(w.tmpl, i);
    const std::string &first = rows[it->second].file;
    if (added || first == w.file)
      continue;
    w.dup_of = first;
    for (size_t j = it->second; j < rows.size() && rows[j].file == first && rows[j].dup_of.empty(); ++j)
      rows[j].dup_of = w.file;
  }
}

// 一个因子的行追加进 out, 带本池缺库 (lack_of)
void rows_of(const engine::FactorScope &sc, const engine::Factor &f, std::vector<engine::FactorRow> &out) {
  const size_t b = out.size();
  engine::rows_of(f, *sc.ft, out);
  const std::string lack = lack_of(sc, f);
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

std::string holds_name(const rule::Holds &hd) {
  std::string s;
  for (int i = 0; i < hd.n; ++i)
    s += (i ? " " : "") + hold_name(hd.k[i]);
  return s;
}

using SearchProbes = engine::Probes<engine::HoldP, engine::TurnP>; // 三级 + 逐日 (逐档自动定向) + 逐日流水
using HeadProbes = engine::Probes<>;                               // 首块定参的趟: 只钉块 (有效数) / 只取纯表达式根的平面 (阈值槽分位表)
constexpr engine::Days kHead{0, 1};                                // 首块定参的日窗: 首个统计日 = 只装块 0

// Search 的一个作业 = 落 h 后同一模板 e0 的一组档 hd (Search 分出): plan → qtabs → design → evaluate → finish, 各步 Rc 非 Ok 即止 (end 记日志);
//   首块定参几趟 + 候选按内存分趟 (每趟森林走一遍, Stat 各档各一份; 块走 Store 缓存). 结局写本组各档: tr 的 SearchHold ⇄ f 的 FactorHold
struct Searcher {
  engine::Lease &F;
  const engine::FactorScope &sc;
  const engine::FeatureTable &ft;
  engine::Factor &f;
  const factor::expr::Expr e0;
  const rule::Holds hd;
  const int seg;
  const int pts; // 力度 (单槽采样点数)
  SearchTrace &tr;
  RunLog &lg;
  std::vector<space::Slot> slots;
  engine::Job job;
  int A = 0, stride = 1;
  int n_pts = 1;                 // 采样点数 (search::n_init; 具体式 = 1; 不含现权重)
  int batch = 1;                 // 一趟的候选数上限 (kCandFrac; 作业按它开)
  std::vector<SearchCand> cands; // 候选 (采样序, 正向; 评完逐档定向后按 score 排进各档 SearchHold)
  std::set<std::string> seen;    // 候选的规范串
  std::string why;               // 放弃原因 (Empty / Broken)

  Searcher(const engine::FactorScope &s, engine::Lease &l, engine::Factor &x, factor::expr::Expr e, rule::Holds h, int p, SearchTrace &out, RunLog &log)
      : F(l), sc(s), ft(*s.ft), f(x), e0(std::move(e)), hd(h), seg(ft.seg), pts(p), tr(out), lg(log) {
    for (int i = 0; i < hd.n; ++i)
      assert(ft.y.has(hd.k[i]) && "Search 的持有期须是字段表标签组之一");
    st::assert_holds(hd, seg);
  }

  SearchHold &held(rule::HoldId h) {
    const auto it = std::ranges::find(tr.holds, h, &SearchHold::hold);
    assert(it != tr.holds.end());
    return *it;
  }

  engine::Rc run() {
    lg("持有期 %s 同一个作业", holds_name(hd).c_str());
    for (engine::Rc (Searcher::*step)() : {&Searcher::plan, &Searcher::qtabs, &Searcher::design, &Searcher::evaluate})
      if (const engine::Rc rc = (this->*step)(); rc != engine::Rc::Ok)
        return end(rc);
    finish();
    return engine::Rc::Ok;
  }

  engine::Rc end(engine::Rc rc) {
    if (rc == engine::Rc::Cancel) {
      lg("已取消");
    } else if (rc == engine::Rc::Stale) {
      lg("中止: %s", engine::kStaleMsg);
    } else {
      if (why.empty())
        why = job.why;
      lg("中止: %s", why.c_str());
      for (int i = 0; i < hd.n; ++i) {
        SearchHold &h = held(hd.k[i]);
        h.rc = rc, h.why = why;
      }
    }
    return rc;
  }
  engine::Rc give_up(engine::Rc rc, std::string w) {
    why = std::move(w);
    return rc;
  }

  engine::Rc plan() {
    const Clock::time_point t0 = Clock::now();
    const int look = space::lookback(e0, seg);
    assert(!e0.neg && "模板不带方向 (扫描时已拒)");
    engine::Roots r0;
    r0.add(e0.placeholder(), {f.frame, st::kFwd, f.ret});
    const engine::ForestPass<SearchProbes> tp(sc, hd, std::move(r0)); // 模板的森林: 只取需求 (候选与它同叶同结构; 回看取模板的, 自由参数按上界)
    const int n_slots = space::n_slots(e0);
    n_pts = n_slots > 0 ? search::n_init(n_slots, pts) : 1;
    // 作业先按一个候选开 (定域), 按评估域形状算一个候选的常驻统计 → 一趟的候选数, 按它重排
    if (const engine::Rc rc = engine::open_job(F, sc, tp.need(1, look), job); rc != engine::Rc::Ok)
      return rc;
    const double per = SearchProbes::bytes(hd.n).at(engine::dom_shape(job.dm, seg));
    batch = std::clamp(static_cast<int>(kCandFrac * F.S.budget() / per), 1, n_pts + hd.n); // 候选至多 = 采样点 + 各档现权重
    job.n = tp.need(batch, look);
    if (const engine::Rc rc = engine::plan_job(F, job); rc != engine::Rc::Ok)
      return rc;
    const int days = static_cast<int>(job.dm.stat_days());
    const engine::Plan &P = job.P;
    A = static_cast<int>(job.dm.rs.axis.size());
    stride = stride_of(days * seg);
    std::vector<base::Ymd> dates = job.dm.stat_dates();
    assert((tr.dates.empty() || tr.dates == dates) && "各作业的评估期同一份");
    tr.dates = std::move(dates);
    lg("评估期 %s ~ %s (%d 天, 所用库落盘日交集的最近 %d 年) + 预热 %zu 天; 滚动窗 %d 天 (评估期 / %d)", base::dash(job.dm.first()).c_str(),
       base::dash(job.dm.dates.back()).c_str(), days, sc.years, job.dm.warm, st::roll_win(days), st::kRollParts);
    lg("前带 %d 天 (模板回看 %d 行 + 持有期 %d 行 + 交接链 %d 天), 后带 %d 天", job.n.bands.front, look, st::hold_reach(hd, seg), rule::kChainDays, job.n.bands.back);
    lg("数据: %d 只 × %d 天, 特征 %d 列, 标签 %d 列; 每格 %.0f + %.0f 字节 (装载 + 工作区)", A, days, static_cast<int>(job.n.x.size()), hd.n, P.load, job.n.work);
    lg("预算: 内存 %.0f MB%s; %zu 块 (每块 ≤ %d 天), 全部常驻 %s; 每趟 ≤ %d 候选 (每个常驻 %.1f MB), 每张森林 ≤ %d 候选; 定域 + 开库 + 分块 %.1fs", P.host / kMiB,
       sc.gpu ? strf(", 显存 %.0f MB", P.vram / kMiB).c_str() : "", P.chunks.size(), P.D, P.cache + P.max_cells() * job.n.work <= P.host ? "是" : "否 (逐块重读)",
       batch, per / kMiB, engine::batch_of(sc.gpu), secs(t0));
    return engine::Rc::Ok;
  }

  // 首块上定自由参数区间 (各趟日窗 kHead): 池内平均有效资产数 → 槽 → 阈值槽分位表 (槽间依次相依: 一槽一趟)
  //   池内有效数取门控 (cs_valid ∧ 当日至此已有成交, 与持有期无关): 同一模板各档的候选同一组
  engine::Rc qtabs() {
    double a_eff = 0.0;
    engine::ForestPass<HeadProbes> head(sc, hd, engine::Roots{});
    F.progress.at(base::ProgressLevel::Prep, 1, 1); // 定参各步: 首块有效数 (1) + 各阈值槽分位表 (槽数要等这一步才知)
    if (const engine::Rc rc = engine::run_job(
            F, job, head,
            [&](const engine::Block &c) {
              const st::Span &s0 = c.s;
              size_t n = 0;
              for (size_t i = static_cast<size_t>(s0.t_lo) * s0.A; i < static_cast<size_t>(s0.t_hi()) * s0.A; ++i)
                n += c.y.gate[i];
              a_eff = static_cast<double>(n) / (s0.t_hi() - s0.t_lo);
            },
            kHead);
        rc != engine::Rc::Ok)
      return rc;
    slots = space::slots_of(e0, seg, a_eff);
    assert(slots.empty() == !e0.is_template());
    std::vector<std::string> names;
    for (const space::Slot &s : slots)
      names.push_back(s.name);
    assert((tr.slots.empty() || tr.slots == names) && "各作业的自由参数同一组");
    tr.slots = std::move(names);
    lg("池内平均有效资产数 %.0f (首块逐行 门控格数的均值); 自由参数 %d 个 (区间按它定)", a_eff, static_cast<int>(slots.size()));
    for (const space::Slot &s : slots)
      lg("  %-24s 坐标 %-8s 区间 [%.3g, %.3g] 中性 u0=%.3g%s", s.name.c_str(), coord_name(s), s.u_lo, s.u_hi, s.u0, s.integer ? " 整数" : "");
    const size_t n_q = static_cast<size_t>(std::ranges::count_if(slots, [](const space::Slot &s) { return space::needs_qtab(s); }));
    size_t i_q = 1;
    for (size_t jj = slots.size(); jj-- > 0;)
      if (space::needs_qtab(slots[jj])) {
        F.progress.at(base::ProgressLevel::Prep, ++i_q, 1 + n_q);
        if (const engine::Rc rc = qtab(slots[jj]); rc != engine::Rc::Ok)
          return rc;
      }
    F.progress.at(base::ProgressLevel::Prep, 0, 0);
    return engine::Rc::Ok;
  }

  // 阈值槽 sl 的分位表: 中性式里该槽算子的输入子式 = 纯表达式根, 一趟取它在块 0 抽样行上的池内值
  engine::Rc qtab(space::Slot &sl) {
    const factor::expr::Expr ec = space::neutral(e0, slots, seg);
    const factor::expr::Node &nd = ec.nodes[static_cast<size_t>(sl.node)];
    assert(factor::expr::kOps[nd.op].arity >= 1);
    const std::string key = factor::expr::to_str(ec, nd.args[0]);
    const factor::expr::Expr in = ft.reparse(key);
    engine::Roots rs;
    const int k = rs.add_plain(in);
    engine::ForestPass<HeadProbes> q(sc, hd, std::move(rs));
    std::vector<float> tab;
    if (const engine::Rc rc = engine::run_job(
            F, job, q,
            [&](const engine::Block &c) {
              assert(c.k == 0 && "分位表只取首块");
              const factor::check::Plane *p = q.plane(F, k);
              if (!p)
                return;
              const st::Span &s = c.s;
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
        rc != engine::Rc::Ok)
      return rc;
    if (const std::string why = q.why(k, engine::Rc::Ok, job); !why.empty())
      return give_up(engine::Rc::Broken, why);
    std::sort(tab.begin(), tab.end());
    if (tab.size() < 2 || !(tab.front() < tab.back()))
      return give_up(engine::Rc::Empty, "阈值槽 " + sl.name + " 的输入在块 0 抽样行上是常量, 搜不动");
    const size_t n_tab = tab.size();
    space::set_qtab(sl, std::move(tab));
    lg("分位表: %s ← %zu 个值 (输入 %s), 区间 [%s, %s], 中性 %s", sl.name.c_str(), n_tab, key.c_str(), slot_val(sl, sl.u_lo).c_str(), slot_val(sl, sl.u_hi).c_str(),
       slot_val(sl, sl.u0).c_str());
    return engine::Rc::Ok;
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
  // 本组各档的现权重 (是模板的实例才入; 去方向, 评时重新定向) 作候选, 排在采样点之前: 同分时留它
  int add_held() {
    int n = 0;
    for (int i = 0; i < hd.n; ++i)
      if (const engine::FactorHold *h = f.find(hd.k[i]); h && h->weighted()) {
        const factor::expr::Expr x = ft.reparse(factor::expr::unsigned_of(h->expr));
        std::vector<double> v;
        if (!space::values_of(e0, slots, x, v) || !seen.insert(x.canon).second)
          continue;
        cands.push_back({.expr = x.canon, .v = std::move(v)});
        ++n;
      }
    return n;
  }
  engine::Rc design() {
    const int n_held = add_held();
    if (slots.empty()) {
      [[maybe_unused]] const bool ok = add_cand({});
      assert(ok && "具体式恒合法");
      return engine::Rc::Ok;
    }
    assert(static_cast<int>(slots.size()) == space::n_slots(e0));
    int n_bad = 0;
    for (const std::vector<double> &u : space::design(slots, n_pts, space::seed_of(e0.canon)))
      n_bad += !add_cand(u);
    lg("采样: %zu 槽, 力度 %d → R_d %d 点, 不合法 %d; 现权重 %d 个; 取整去重后 %d 候选", slots.size(), pts, n_pts, n_bad, n_held, static_cast<int>(cands.size()));
    return cands.empty() ? give_up(engine::Rc::Empty, "采样点无一参数合法 (值域互斥?), 文件不动") : engine::Rc::Ok;
  }

  // 候选按趟 (全期, 每趟 ≤ batch 个): 候选 = 因子条目 (规范串各不同, 条目号 = 趟内候选序), 作业已按 batch 排好, 直接跑; 每趟森林走一遍, Stat 本组各档各一份.
  //   正向评 (模板不带方向; 收益口径 = 因子文件 type), 逐根逐档自动定向 (HoldP::orient): 该档号为负即该档的规范串加前导 '-'. 全部趟的根都坏 = Broken
  engine::Rc evaluate() {
    const Clock::time_point t0 = Clock::now();
    for (int hi = 0; hi < hd.n; ++hi)
      held(hd.k[hi]).cands = cands;
    double load_s = 0.0;
    bool any = false;
    std::string broken;
    const size_t B = static_cast<size_t>(batch);
    for (size_t b0 = 0; b0 < cands.size(); b0 += B) {
      const size_t b1 = std::min(cands.size(), b0 + B);
      F.progress.at(base::ProgressLevel::Pass, b0 / B + 1, (cands.size() + B - 1) / B);
      std::vector<engine::FactorRef> refs;
      for (size_t k = b0; k < b1; ++k)
        refs.push_back({cands[k].expr, f.frame, f.ret});
      engine::ForestPass<SearchProbes> p(sc, hd, engine::Roots(ft, refs), [](SearchProbes &q) { q.at<engine::HoldP>().orient = true; });
      if (const engine::Rc rc = engine::run_job(F, job, p, [&](const engine::Block &c) { load_s += c.load_s; }); rc != engine::Rc::Ok) {
        if (rc != engine::Rc::Broken)
          return rc;
        broken = p.why(0, rc, job);
        continue;
      }
      any = true;
      for (int hi = 0; hi < hd.n; ++hi) {
        std::vector<SearchCand> &out = held(hd.k[hi]).cands;
        for (size_t k = b0; k < b1; ++k) {
          const int e = static_cast<int>(k - b0);
          if (!p.why(e, engine::Rc::Ok, job).empty())
            continue;
          SearchCand &c = out[k];
          const SearchProbes &q = p.probes(e);
          const engine::HoldP &hp = q.at<engine::HoldP>();
          c.roll = hp.roll[hi];
          c.line.assign(hp.wins[hi].begin(), hp.wins[hi].end());
          c.stat = hp.hold[hi];
          c.turn = q.at<engine::TurnP>().turn(hi, 0, hp.day[hi].size()).lv[0];
          if (hp.sign[hi] < 0)
            c.expr = factor::expr::flipped(c.expr);
        }
      }
    }
    if (!any)
      return give_up(engine::Rc::Broken, broken);
    for (int hi = 0; hi < hd.n; ++hi) {
      std::vector<SearchCand> &out = held(hd.k[hi]).cands;
      std::stable_sort(out.begin(), out.end(), [](const SearchCand &a, const SearchCand &b) { return st::score_of(a.roll) > st::score_of(b.roll); });
    }
    const size_t passes = (cands.size() + B - 1) / B;
    const double n = static_cast<double>(cands.size() * job.P.chunks.size()), pass_s = secs(t0);
    lg("评完: %zu 候选 (%zu 趟) × %zu 块 × %d 档, %.1fs (装载 %.1fs, 评估 %.1f ms/候选·块)", cands.size(), passes, job.P.chunks.size(), hd.n, pass_s, load_s,
       1e3 * (pass_s - load_s) / n);
    return engine::Rc::Ok;
  }

  // 结局: 本组各档整项换成 {评估期, 该档最高的一个 (各档 cands 已按 score 降序, 无窗的在末)}
  void finish() {
    for (int hi = 0; hi < hd.n; ++hi) {
      const rule::HoldId hold = hd.k[hi];
      SearchHold &sh = held(hold);
      sh.rc = engine::Rc::Ok;
      const SearchCand *best = sh.best();
      lg("持有期 %s: 有滚动窗 %d / %zu 候选", hold_name(hold).c_str(), static_cast<int>(std::ranges::count_if(sh.cands, [](const SearchCand &c) { return c.roll.ok(); })),
         sh.cands.size());
      for (size_t i = 0; i < std::min(sh.cands.size(), kLogTop) && sh.cands[i].roll.ok(); ++i) {
        const SearchCand &c = sh.cands[i];
        lg("  %s 中位 %s %+.4f (平均 %+.4f, %d 窗 × %d 天) · 年化多空 中位 %+.1f%% · 全期 mono %+.3f rIC %+.4f 每期毛多空 %.2fbp @ %s", i == 0 ? "*" : " ",
           st::kTargetName, c.roll.med, c.roll.mean, c.roll.n, c.roll.win, 100.0 * c.roll.ann_med, c.stat.mono, c.stat.ric.mean, 1e4 * st::ls_period(c.stat),
           params_of(slots, c).c_str());
      }
      if (!best)
        sh.why = strf("没有一个参数点算得出滚动窗 (每窗 ok 行 ≥ %d): 该 Hold 无权重", st::kRollMinRows);
      lg("完成: %s", best ? "最高的一个即该 Hold 的权重" : "该 Hold 无权重");
      engine::FactorHold h{.mark = {hold, job.dm.first(), job.dm.dates.back(), static_cast<int>(job.dm.stat_days())}, .expr = best ? best->expr : std::string()};
      if (engine::FactorHold *x = f.find(hold))
        *x = std::move(h);
      else
        f.holds.insert(std::ranges::find_if(f.holds, [&](const engine::FactorHold &y) { return y.mark.hold > hold; }), std::move(h)); // 档序
    }
  }
};

// 日志 (每因子一份, 每次 Search 覆盖): 头 = 因子 / 模板 / 作用域 / 所搜各档
RunLog open_log(const engine::FactorScope &sc, const engine::Factor &f, const rule::Holds &hd, size_t n_jobs) {
  const std::filesystem::path path = sc.dir.log_path(f.file);
  std::filesystem::create_directories(path.parent_path());
  RunLog lg{std::ofstream(path, std::ios::trunc), Clock::now()};
  assert(lg.f.is_open() && "Search log 打不开");
  const std::time_t now = std::time(nullptr);
  char ts[32];
  std::strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", std::localtime(&now));
  lg("Search %s  @ %s", f.file.c_str(), ts);
  lg("模板: %s", f.tmpl.c_str());
  lg("后端 %s, 池 %s, 收益口径 %s; 持有期 %s → %zu 个作业 (落 h 后模板相同的档同一个)", engine::backend_name(sc.gpu), sc.pool.c_str(), st::ret_name(f.ret), holds_name(hd).c_str(), n_jobs);
  return lg;
}

// ============================================================================
// Run
// ============================================================================

DayLine day_of(const engine::DayProbes &p, const engine::EvalStat &st, rule::HoldId hold) {
  const factor::stat::HoldStat *h = st.find_hold(hold);
  assert(h && "逐日序列的持有期须是本层标签组之一");
  const int hi = static_cast<int>(h - st.hold);
  const engine::HoldP &hp = p.at<engine::HoldP>();
  DayLine o{.ric = {}, .nav = p.at<engine::NavP>().out};
  for (size_t i = 0; i < hp.day[hi].size(); ++i)
    o.ric.push_back(hp.day_ric(hi, i));
  for (int l = 0; l < engine::kNavLs; ++l)
    o.turn[l] = static_cast<float>(factor::stat::turn_ann(*h, st.turn_of(*h).lv[l]));
  return o;
}

// 各档的权重 (at[h] 有才入, 按其调仓时刻) → 条目 refs; 返回 [条目] 档
std::vector<size_t> holds_of(const engine::Factor &f, const std::vector<std::optional<rule::HoldRows>> &at, std::vector<engine::FactorRef> &refs) {
  std::vector<size_t> hs;
  for (size_t h = 0; h < f.holds.size(); ++h)
    if (at[h]) {
      refs.push_back({.expr = f.holds[h].expr, .frame = f.frame, .ret = f.ret, .at = *at[h]});
      hs.push_back(h);
    }
  return hs;
}

// 一个因子的有效权重档 = 森林的条目 (条目 e → 档 h), 同一作业两趟同形 (调仓时刻 stat_at ⇄ peak_at [档], 空 = 不入):
//   stat = 每行一批 (作业按这一趟开) ⇄ peak = 择时口径 (timed) 各档按 stat 那一趟同根的日内 rIC 定的调仓时刻
//   (同根的档调仓时刻相同, 去重即并: 根数不增, 叶 / 持有期同; 日内 rIC 小图沿用 stat 的: 全部开仓行)
template <class Ps>
engine::Rc run_with(const engine::FactorScope &sc, engine::Lease &F, engine::Factor &f, RunTrace &tr) {
  constexpr bool kDay = std::is_same_v<Ps, engine::DayProbes>;
  const engine::FeatureTable &ft = *sc.ft;
  const rule::Holds &hd = ft.y.holds;
  tr.dates.clear();
  tr.lines.assign(kDay ? f.holds.size() : 0, {});
  std::vector<std::optional<rule::HoldRows>> stat_at(f.holds.size()), peak_at(f.holds.size());
  for (size_t h = 0; h < f.holds.size(); ++h)
    if (f.holds[h].weighted())
      stat_at[h] = rule::HoldRows{};

  std::vector<engine::FactorRef> rp;
  const std::vector<size_t> hp = holds_of(f, stat_at, rp);
  if (hp.empty())
    return engine::Rc::Ok;
  engine::ForestPass<Ps> p(sc, hd, engine::Roots(ft, rp), [&]([[maybe_unused]] Ps &q) {
    if constexpr (kDay)
      q.template at<engine::NavP>().only = *tr.day;
  });
  engine::Job j;
  engine::Rc rc = engine::eval_job(F, sc, p, j);
  if (engine::aborted(rc))
    return rc;
  for (int e = 0; e < static_cast<int>(hp.size()); ++e) {
    const size_t h = hp[static_cast<size_t>(e)];
    engine::FactorHold &o = f.holds[h];
    o.fail = p.why(e, rc, j);
    o.peak.reset();
    if (!o.fail.empty()) {
      o.stat.reset();
      continue;
    }
    p.fill(e, j, o.stat.emplace());
    peak_at[h] = engine::peak_rows(p.probes(e).template at<engine::IcPdfP>().tod, hd);
    if constexpr (kDay)
      tr.lines[h] = day_of(p.probes(e), *o.stat, *tr.day);
  }
  if constexpr (kDay)
    if (rc == engine::Rc::Ok)
      tr.dates = j.dm.stat_dates();
  if (rc != engine::Rc::Ok || !engine::timed(f.frame, ft.seg))
    return rc;

  std::vector<engine::FactorRef> rq;
  const std::vector<size_t> hq = holds_of(f, peak_at, rq);
  if (hq.empty())
    return rc;
  engine::ForestPass<engine::RunProbes> q(sc, hd, engine::Roots(ft, rq));
  rc = engine::run_job(F, j, q);
  if (engine::aborted(rc))
    return rc;
  for (int e = 0; e < static_cast<int>(hq.size()); ++e) {
    engine::FactorHold &o = f.holds[hq[static_cast<size_t>(e)]];
    o.fail = q.why(e, rc, j);
    if (!o.fail.empty()) {
      o.stat.reset();
      continue;
    }
    engine::EvalStat &st = o.peak.emplace();
    q.fill(e, j, st);
    std::copy_n(o.stat->tod, rule::kHoldCount, st.tod);
  }
  return rc;
}

} // namespace

// ============================================================================
// 计算核: Search ⇄ Run
// ============================================================================

std::string lack_of(const engine::FactorScope &sc, const engine::Factor &f) {
  const features::PoolId pool = features::store::pool_id(sc.pool);
  if (!f.searchable() || !sc.libs[engine::label_lib(pool)].ready()) // 作用域没建成 (资产轴 / 标签库): 整表本就不可评, 不逐个标
    return {};
  for (const factor::expr::Node &n : sc.ft->reparse(f.tmpl).nodes)
    if (n.op < 0 && !n.target)
      if (const features::LibId l = features::lib_id(pool, sc.ft->x.find(n.feature)->tier); !sc.libs[l].ready())
        return features::store::lib_name(l) + " 特征库未建";
  return {};
}

engine::Rc search_factor(const engine::FactorScope &sc, engine::Lease &F, engine::Factor &f, int pts, SearchTrace &tr) {
  TRACE_N("Search");
  assert(f.searchable() && "Search 只接模板解析过的因子");
  const rule::Holds hd = sc.ft->y.holds;
  assert(hd.n > 0 && "本层无标签档, 不能搜");
  tr = SearchTrace{};
  std::vector<std::pair<factor::expr::Expr, rule::Holds>> js; // 作业 = (落 h 后的模板, 其档); 档序
  for (int i = 0; i < hd.n; ++i) {
    tr.holds.push_back({.hold = hd.k[i]});
    factor::expr::Expr e = sc.ft->reparse_at(f.tmpl, hd.k[i]);
    if (const auto it = std::ranges::find_if(js, [&](const auto &x) { return x.first.canon == e.canon; }); it != js.end())
      it->second = it->second.with(hd.k[i]);
    else
      js.emplace_back(std::move(e), rule::Holds::of({hd.k[i]}));
  }
  RunLog lg = open_log(sc, f, hd, js.size());
  for (size_t g = 0; g < js.size(); ++g) {
    F.progress.at(base::ProgressLevel::Group, g + 1, js.size());
    F.progress.at(base::ProgressLevel::Prep, 0, 0), F.progress.at(base::ProgressLevel::Pass, 0, 0); // 定参 / 采样时还没有趟
    auto &[e, h] = js[g];
    if (const engine::Rc rc = Searcher(sc, F, f, std::move(e), h, pts, tr, lg).run(); engine::aborted(rc))
      return rc;
  }
  return engine::Rc::Ok;
}

engine::Rc run_factor(const engine::FactorScope &sc, engine::Lease &F, engine::Factor &f, RunTrace &tr) {
  TRACE_N("Run");
  return tr.day ? run_with<engine::DayProbes>(sc, F, f, tr) : run_with<engine::RunProbes>(sc, F, f, tr);
}

// ============================================================================
// 作业: run_jobs
// ============================================================================

engine::Rc run_jobs(const engine::FactorScope &sc, const engine::FactorFlow &fl, std::span<engine::Factor> fs, std::span<const FileJob> jobs, bool save, const WorkHooks &h) {
  const auto at = [&](const std::string &what, const std::string &file, size_t i, size_t n) {
    if (h.at)
      h.at(what, file, i, n);
  };
  const auto land = [&](const engine::Factor &f) {
    if (save)
      engine::save_factor(sc.dir, f);
  };
  for (size_t ji = 0; ji < jobs.size(); ++ji) {
    fl.progress.clear_at(); // 外层计数逐文件重来 (Search 报 组 / 趟, 块循环报 块; Run 只有块)
    const FileJob &job = jobs[ji];
    const auto it = std::ranges::find(fs, job.file, &engine::Factor::file);
    if (it == fs.end()) // 扫描后外部删了
      continue;
    engine::Factor &f = *it;
    if (job.pts > 0) {
      if (!f.searchable() || !lack_of(sc, f).empty()) // 外部改坏了 / 缺库: 不搜
        continue;
      at("Search", f.file, ji + 1, jobs.size());
      SearchTrace tr;
      engine::Rc rc = engine::Rc::Cancel;
      if (engine::Lease F(fl); F)
        rc = search_factor(sc, F, f, job.pts, tr);
      const bool dirty = std::ranges::any_of(tr.holds, [](const SearchHold &x) { return x.rc == engine::Rc::Ok; }); // 中断前已搜完的作业也落
      if (dirty)
        land(f);
      if (engine::aborted(rc))
        return rc;
      if (h.searched)
        h.searched(f, tr);
      if (!dirty)
        continue;
    }
    if (!std::ranges::any_of(f.holds, &engine::FactorHold::weighted) || !lack_of(sc, f).empty()) // 无有效权重 / 缺库: 不评
      continue;
    fl.progress.clear_at();
    at("Run", f.file, ji + 1, jobs.size());
    RunTrace tr{.day = h.day};
    engine::Rc rc = engine::Rc::Cancel;
    if (engine::Lease F(fl); F)
      rc = run_factor(sc, F, f, tr);
    if (engine::aborted(rc))
      return rc;
    if (rc == engine::Rc::Ok)
      land(f);
    if (h.ran)
      h.ran(f, rc, tr);
  }
  return engine::Rc::Ok;
}

// ============================================================================
// 线程壳
// ============================================================================

bool make_factors_req(const state::SharedData &data, std::shared_ptr<const engine::FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorsSpec spec,
                      FactorsRequest &req) {
  req = FactorsRequest{.spec = std::move(spec)};
  return engine::make_factor_scope(!data.asset.items.empty(), data.cfg.cost, std::move(ft), pool, years, gpu, req.scope) || req.spec.jobs.empty();
}

int FactorsService::broken() const {
  std::lock_guard<std::mutex> lock(mutex);
  return static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const engine::FactorRow &r) { return !r.error.empty(); }));
}

// 扫描 → run_jobs; fs 是 worker 的底稿 (work = 其行, 一个因子的行连续), rows 是它的发布: 每个单位做完即换上该因子的行重发
bool FactorsService::run(FactorsRequest &req) {
  const engine::FactorScope &sc = req.scope;
  engine::prune_factor_dir(sc.dir);
  std::vector<engine::Factor> fs;
  for (const std::string &file : sc.dir.files())
    fs.push_back(engine::load_factor(sc.dir, file, *sc.ft));
  std::vector<engine::FactorRow> work;
  for (const engine::Factor &f : fs)
    rows_of(sc, f, work);
  const auto sync = [&] {
    mark_dups(work);
    edit([&] { rows = work; });
  };
  const auto refresh = [&](const engine::Factor &f) {
    const auto b = std::ranges::find(work, f.file, &engine::FactorRow::file);
    const auto e = std::find_if(b, work.end(), [&](const engine::FactorRow &r) { return r.file != f.file; });
    std::vector<engine::FactorRow> fr;
    rows_of(sc, f, fr);
    work.insert(work.erase(b, e), fr.begin(), fr.end());
  };
  {
    std::lock_guard<std::mutex> lock(mutex);
    cur = req;
    msg.clear();
    step.clear(), step_file.clear(), step_i = step_n = 0;
  }
  sync();
  const engine::Rc rc = run_jobs(sc, flow(), fs, req.spec.jobs, /*save=*/true,
                                 {.at =
                                      [&](const std::string &what, const std::string &file, size_t i, size_t n) {
                                        edit([&] { step = what, step_file = file, step_i = i, step_n = n; });
                                      },
                                  .searched =
                                      [&](const engine::Factor &f, const SearchTrace &tr) {
                                        std::string why;
                                        for (const SearchHold &x : tr.holds)
                                          if (!x.why.empty())
                                            why += (why.empty() ? "" : "; ") + hold_name(x.hold) + ": " + x.why;
                                        if (!why.empty()) {
                                          std::lock_guard<std::mutex> lock(mutex);
                                          msg = f.file + " " + why;
                                        }
                                        refresh(f);
                                        sync();
                                      },
                                  .ran =
                                      [&](const engine::Factor &f, engine::Rc, const RunTrace &) {
                                        refresh(f);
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

} // namespace alpha::app
