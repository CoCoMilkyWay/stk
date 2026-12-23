// Jobs — include 因子 CPU 后端头 (eval/Cpu.hpp → TS/CS Cpu.hpp, stat/reduce/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/engine/factors/jobs/Jobs.hpp"
#include "alpha/engine/cost/Model.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "alpha/engine/factors/evaluate/Engine.hpp"
#include "alpha/engine/factors/evaluate/Replay.hpp"
#include "alpha/engine/factors/load/Job.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/text/Format.hpp"
#include "lib/factor/search/Config.hpp"
#include "lib/factor/search/Space.hpp"
#include "lib/rule/Geo.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdarg>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <type_traits>
#include <utility>

namespace alpha::factors {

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

// ============================================================================
// Search
// ============================================================================

struct RunLog {
  std::ofstream f;
  Clock::time_point t0;
  std::string *buffer = nullptr;
  bool active() const { return buffer || f.is_open(); }
  __attribute__((format(printf, 2, 3))) void operator()(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    const std::string s = vstrf(fmt, ap);
    va_end(ap);
    const std::string line = strf("[%8.1fs] ", secs(t0)) + s + '\n';
    if (buffer)
      *buffer += line;
    else
      f << line << std::flush;
  }
};

struct PassTime : StageMs {
  Clock::time_point start = Clock::now();
  int blocks = 0, days = 0, loaded = 0;
  int width = 0;
  size_t cells = 0;
  void operator()(const Block &c) {
    ++blocks;
    days += c.s.days(), loaded += c.ck.days();
    width = std::max(width, c.s.A);
    cells += c.s.n();
    load += c.ms.load, transfer += c.ms.transfer, dag += c.ms.dag;
    eval.rank += c.ms.eval.rank, eval.stat += c.ms.eval.stat;
    turn += c.ms.turn, buf += c.ms.buf;
  }
  void report(RunLog &lg, const std::string &file, const char *phase, const char *backend) const {
    const std::string line = strf("%s (%s): %d 块, 统计 %d / 含带 %d 天, 块轴最多 %d 只, %.2f M格; ms: 总计 %.1f, 装载 %.1f, GPU 传输及出口准备 %.1f, DAG %.1f, Rank %.1f, Stat %.1f, Turn %.1f, BufGrid %.1f",
                                  phase, backend, blocks, days, loaded, width, cells / 1e6, 1e3 * secs(start), load, transfer, dag, eval.rank, eval.stat, turn, buf);
    if (lg.active())
      lg("%s", line.c_str());
    else
      std::printf("[factor] %s %s\n", file.c_str(), line.c_str());
  }
};

// 先按实际森林的槽数定工作区。最小块也装不进显存时排给宿主, 不截短评估期或前带。
template <class Ps>
Rc plan_pass(Lease &F, Job &j, ForestPass<Ps> &p, bool calibrate = false) {
  // 定参样本由模板的库轴预算决定, 与候选批宽和成员压缩无关。
  if (calibrate || p.checks_full_axis())
    j.members.reset();
  else if (const Rc rc = F.S.prepare_members(F, j); rc != Rc::Ok)
    return rc;
  const auto plan = [&](const Need &n) {
    j.n.work = n.work, j.n.dev = n.dev, j.n.y.ry = n.y.ry;
    return plan_job(F, j);
  };
  const Rc rc = plan(p.need());
  if (rc != Rc::Empty || j.n.dev.empty())
    return rc;
  j.why.clear();
  if (p.single_stat()) {
    if (const Rc single = plan(p.need()); single != Rc::Empty)
      return single;
    j.why.clear();
  }
  return plan(p.need(false));
}

std::string slot_text(const space::Slot &s, double v) { return s.integer ? strf("%d", static_cast<int>(v)) : strf("%.4g", v); }
std::string slot_val(const space::Slot &s, double u) { return slot_text(s, space::to_v(s, u)); }
struct Candidate {
  std::string expr;
  std::vector<double> v;
};
std::string params_of(const std::vector<space::Slot> &slots, const Candidate &c, int sign) {
  std::string out = sign < 0 ? "取反 " : "";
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

using SearchProbes = Probes<HoldP>; // 候选的趟: 逐日 Sum (逐档自动定向) → 三级 + 滚动窗
using PlainProbes = Probes<>;       // 阈值槽分位表的趟: 只取纯表达式根的平面
constexpr Days kHead{0, 1};         // 首块定参的日窗: 首个统计日 = 只装块 0

struct FixedSignal {
  Job job;
  SignalProbes probes;
  double ms;
  uint64_t epoch;
};
struct FileWork {
  RunLog log;
  std::unique_ptr<FixedSignal> signal;
};

// 首块定参的第一趟的块消费者 (⇄ ForestPass / BasketPass, 同一契约): 不评根, 只数块 0 统计行上的门控格 → 池内平均有效资产数
//   (门控 = cs_valid ∧ 当日至此已有成交, 与持有期无关: 同一模板各档的候选同一组)
struct GatePass {
  double a_eff = 0.0;
  Rc init(Lease &, const Job &) { return Rc::Ok; }
  Rc block(Lease &, const Block &c) {
    const st::Span &s = c.s;
    size_t n = 0;
    for (size_t i = static_cast<size_t>(s.t_lo) * s.A; i < static_cast<size_t>(s.t_hi()) * s.A; ++i)
      n += c.y.gate[i];
    a_eff = static_cast<double>(n) / s.rows();
    return Rc::Ok;
  }
  void finish(const Job &) {}
};

// 同分保留采样序 (现权重在前)。普通档只留日志前列, 明细档保留全部有效点。
struct Ranking {
  struct Entry {
    size_t id;
    st::Summary result;
    std::vector<float> line;
  };
  size_t valid = 0;
  std::vector<Entry> top;
  static bool better(const Entry &a, const Entry &b) { return a.result.roll.med > b.result.roll.med; }
  void add(size_t id, const st::Summary &s, const std::vector<double> &wins) {
    if (!s.roll.ok())
      return;
    ++valid;
    if (!wins.empty()) {
      top.push_back({id, s, std::vector<float>(wins.begin(), wins.end())});
      return;
    }
    if (top.size() == kLogTop && s.roll.med <= top.back().result.roll.med)
      return;
    const Entry x{id, s};
    top.insert(std::upper_bound(top.begin(), top.end(), x, better), x);
    if (top.size() > kLogTop)
      top.pop_back();
  }
};

// Search 的一个作业 = 落 h 后同一模板 e0 的一组档 hd (Search 分出): plan → qtabs → design → evaluate → finish, 各步 Rc 非 Ok 即止 (end 记日志);
//   首块定参几趟 + 候选按内存分趟 (每趟森林走一遍, Stat 各档各一份; 块走 Store 缓存). 结局写本组各档: tr 的 SearchHold ⇄ f 的 FactorHold
struct Searcher {
  Lease &F;
  const FactorScope &sc;
  const FeatureTable &ft;
  Factor &f;
  const factor::expr::Expr e0;
  const rule::Holds hd;
  const int seg;
  const int pts; // 力度 (单槽采样点数)
  SearchTrace &tr;
  RunLog &lg;
  FileWork &work;
  std::vector<space::Slot> slots;
  Job job;
  int stride = 1;
  int n_pts = 1; // 采样点数 (search::n_init; 具体式 = 1; 不含现权重)
  int batch = 1; // 一趟的候选数上限 (kCandFrac; 作业按它开)
  const int trace;
  std::vector<Candidate> cands;
  Ranking ranks[rule::kHoldCount];
  std::set<std::string> seen; // 候选的规范串
  std::string why;            // 放弃原因 (Empty / Broken)

  Searcher(const FactorScope &s, Lease &l, Factor &x, factor::expr::Expr e, rule::Holds h, const FileJob &spec, SearchTrace &out, FileWork &file)
      : F(l), sc(s), ft(*s.ft), f(x), e0(std::move(e)), hd(h), seg(ft.seg), pts(spec.pts), tr(out), lg(file.log), work(file), trace(spec.focus ? h.at(*spec.focus) : -1) {
    for (int i = 0; i < hd.n; ++i)
      assert(ft.y.has(hd.k[i]) && "Search 的持有期须是字段表标签组之一");
    st::assert_holds(hd, seg);
  }

  Rc run() {
    lg("持有期 %s 同一个作业", holds_name(hd).c_str());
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
      if (why.empty())
        why = job.why;
      lg("中止: %s", why.c_str());
      for (int i = 0; i < hd.n; ++i) {
        SearchHold &h = tr.at(hd.k[i]);
        h.rc = rc, h.why = why;
      }
    }
    return rc;
  }
  Rc give_up(Rc rc, std::string w) {
    why = std::move(w);
    return rc;
  }

  Rc plan() {
    const Clock::time_point t0 = Clock::now();
    const int look = space::lookback(e0, seg);
    assert(!e0.neg && "模板不带方向 (扫描时已拒)");
    Roots r0;
    r0.add(e0.placeholder(), {f.frame, st::kFwd, f.ret});
    // 作业按模板的森林开 (候选与它同叶同结构; 前带按模板的回看, 自由参数取上界) = 一个候选定域,
    //   按评估域形状算一个候选的常驻统计 → 一趟的候选数, 常驻按它改了重排
    ForestPass<SearchProbes> p(sc, hd, std::move(r0));
    Need n = p.need();
    n.bands = bands_of(look, hd, seg);
    slots = space::slots_of(e0);
    n_pts = slots.empty() ? 1 : search::n_init(static_cast<int>(slots.size()), pts);
    if (const Rc rc = bind_job(F, sc, std::move(n), job); rc != Rc::Ok)
      return rc;
    const Bytes cand = SearchProbes{}.bytes(hd.n);
    const double per = cand.at(dom_shape(job.dm, seg));
    batch = std::clamp(static_cast<int>(kCandFrac * F.S.budget() / per), 1, n_pts + hd.n); // 候选至多 = 采样点 + 各档现权重
    job.n.fixed = cand * batch;
    if (const Rc rc = plan_pass(F, job, p, !slots.empty()); rc != Rc::Ok)
      return rc;
    const int days = static_cast<int>(job.dm.stat_days());
    const Plan &P = job.P;
    stride = rule::row_step<int>(days * seg / factor::search::kQtabRows, seg);
    if (trace >= 0)
      tr.dates = job.dm.stat_dates();
    lg("评估期 %s ~ %s (%d 天, 所用库落盘日交集的最近 %d 年) + 预热 %zu 天; 滚动窗 %d 天 (评估期 / %d)", base::dash(job.dm.first()).c_str(),
       base::dash(job.dm.dates.back()).c_str(), days, sc.years, job.dm.warm, st::roll_win(days), st::kRollParts);
    const int reach = st::hold_reach(hd, seg);
    lg("前带 %d 天 (模板回看 %d 行 + 持有期 %d 行 + 交接链 %d 天), 后带 %d 天", job.n.bands.front, look, reach, job.n.bands.front - (look + reach + seg - 1) / seg, job.n.bands.back);
    lg("数据: 库轴 %d 只 × %d 天, 特征 %d 列, 标签 %d 列; 块内每日最多 %.2f + %.2f MB (装载 + 工作区)", job.A(), days, static_cast<int>(job.n.x.size()), hd.n, P.load / kMiB, P.work / kMiB);
    lg("模板预算: 内存 %.0f MB%s; %zu 块 (每块 ≤ %d 天), 全部常驻 %s; 每趟 ≤ %d 候选 (每个常驻 %.1f MB), 每张森林 ≤ %d 候选; 定域 + 开库 + 分块 %.1fs", P.host / kMiB,
       P.vram > 0 ? strf(", 显存 %.0f MB", P.vram / kMiB).c_str() : "", P.chunks.size(), P.D, P.cache + P.peak_work <= P.host ? "是" : "否 (逐块重读)",
       batch, per / kMiB, batch_of(sc.gpu), secs(t0));
    return Rc::Ok;
  }

  // 首块上定自由参数区间 (各趟日窗 kHead): 池内平均有效资产数 (GatePass) → 槽 → 阈值槽分位表 (槽间依次相依: 一槽一趟)
  Rc qtabs() {
    if (slots.empty())
      return Rc::Ok;
    PassTime time;
    GatePass gp;
    Job head = job;
    head.n.x.clear();
    head.n.y = {};
    F.progress.at(base::ProgressLevel::Prep, 1, 1); // 定参各步: 首块有效数 (1) + 各阈值槽分位表 (槽数要等这一步才知)
    if (const Rc rc = run_job(F, head, gp, time, kHead); rc != Rc::Ok)
      return rc;
    const double a_eff = gp.a_eff;
    space::set_ranges(slots, e0, seg, a_eff);
    assert(slots.empty() == !e0.is_template());
    if (trace >= 0)
      for (const space::Slot &s : slots)
        tr.slots.push_back(s.name);
    lg("池内平均有效资产数 %.0f (首块逐行 门控格数的均值); 自由参数 %d 个 (区间按它定)", a_eff, static_cast<int>(slots.size()));
    for (const space::Slot &s : slots)
      lg("  %-24s 坐标 %-8s 区间 [%.3g, %.3g] 中性 u0=%.3g%s", s.name.c_str(), coord_name(s), s.u_lo, s.u_hi, s.u0, s.integer ? " 整数" : "");
    const size_t n_q = static_cast<size_t>(std::ranges::count_if(slots, [](const space::Slot &s) { return space::needs_qtab(s); }));
    size_t i_q = 1;
    for (size_t jj = slots.size(); jj-- > 0;)
      if (space::needs_qtab(slots[jj])) {
        F.progress.at(base::ProgressLevel::Prep, ++i_q, 1 + n_q);
        if (const Rc rc = qtab(head, slots[jj], time); rc != Rc::Ok)
          return rc;
      }
    F.progress.at(base::ProgressLevel::Prep, 0, 0);
    time.report(lg, f.file, "Search 定参", "cpu");
    return Rc::Ok;
  }

  // 阈值槽 sl 的分位表: 中性式里该槽算子的输入子式 = 纯表达式根, 一趟取它在块 0 抽样行上的池内值
  Rc qtab(Job &head, space::Slot &sl, PassTime &time) {
    const factor::expr::Expr ec = space::neutral(e0, slots, seg);
    const factor::expr::Node &nd = ec.nodes[static_cast<size_t>(sl.node)];
    assert(factor::expr::kOps[nd.op].arity >= 1);
    const std::string key = factor::expr::to_str(ec, nd.args[0]);
    const factor::expr::Expr in = ft.reparse(key);
    Roots rs;
    const int k = rs.add_plain(in);
    ForestPass<PlainProbes> q(sc, hd, std::move(rs));
    const Need n = q.need();
    head.n.x = n.x;
    head.P.peak_work = n.work.at({head.P.chunks.front().days() * seg, head.A(), factor::geo_of(seg)});
    std::vector<float> tab;
    if (const Rc rc = run_job(
            F, head, q,
            [&](const Block &c) {
              assert(c.k == 0 && "分位表只取首块");
              time(c);
              const factor::HostPlane *p = q.plane(F, k);
              if (!p)
                return;
              const st::Span &s = c.s;
              const Samp sm = samp_of(s.t_hi(), s.t_lo, stride);
              const uint8_t *gate = c.y.gate;
              for (int r = 0; r < sm.n_rows; ++r)
                for (int a = 0; a < s.A; ++a) {
                  const size_t i = static_cast<size_t>(sm.t_first + r * stride) * s.A + a;
                  if (p->m[i] && gate[i])
                    tab.push_back(sl.kdom == factor::KDom::GE0 ? std::fabs(p->v[i]) : p->v[i]);
                }
            },
            kHead);
        rc != Rc::Ok)
      return rc;
    if (const std::string why = q.why(k, Rc::Ok, job); !why.empty())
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
    Candidate &c = cands.emplace_back();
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
      if (const FactorHold *h = f.find(hd.k[i]); h && h->weighted()) {
        const factor::expr::Expr x = ft.reparse(factor::expr::unsigned_of(h->expr));
        std::vector<double> v;
        if (!space::values_of(e0, slots, x, v) || !seen.insert(x.canon).second)
          continue;
        cands.push_back({.expr = x.canon, .v = std::move(v)});
        ++n;
      }
    return n;
  }
  Rc design() {
    const int n_held = add_held();
    if (slots.empty()) {
      [[maybe_unused]] const bool ok = add_cand({});
      assert(ok && "具体式恒合法");
      return Rc::Ok;
    }
    int n_bad = 0;
    for (const std::vector<double> &u : space::design(slots, n_pts, space::seed_of(e0.canon)))
      n_bad += !add_cand(u);
    lg("采样: %zu 槽, 力度 %d → R_d %d 点, 不合法 %d; 现权重 %d 个; 取整去重后 %d 候选", slots.size(), pts, n_pts, n_bad, n_held, static_cast<int>(cands.size()));
    return cands.empty() ? give_up(Rc::Empty, "采样点无一参数合法 (值域互斥?), 文件不动") : Rc::Ok;
  }

  // 候选按趟 (全期, 每趟 ≤ batch 个): 候选 = 因子条目 (规范串各不同, 条目号 = 趟内候选序), 按这一趟的森林排块, Stat 本组各档各一份.
  //   正向评 (模板不带方向; 收益口径 = 因子文件 type), 逐根逐档自动定向 (HoldP::orient): 该档号为负即该档的规范串加前导 '-'. 全部趟的根都坏 = Broken
  Rc evaluate() {
    PassTime time;
    if (slots.empty() && trace < 0 && hd == ft.y.holds && seg > 1) {
      assert(cands.size() == 1);
      Roots roots;
      roots.add(ft.reparse(cands.front().expr), {f.frame, st::kFwd, f.ret});
      ForestPass<SignalProbes> signal(sc, hd, std::move(roots), [](SignalProbes &p) {
        p.at<HoldP>().orient = true;
        p.at<RankTapeP>().record = true;
      });
      const Rc plan = plan_pass(F, job, signal);
      if (aborted(plan))
        return plan;
      if (plan == Rc::Ok && reserve_tape(job, 1, true)) {
        F.progress.at(base::ProgressLevel::Pass, 1, 1);
        if (const Rc rc = run_job(F, job, signal, time); rc != Rc::Ok)
          return rc == Rc::Broken ? give_up(rc, signal.why(0, rc, job)) : rc;
        const HoldP &hp = signal.probes(0).at<HoldP>();
        for (int hi = 0; hi < hd.n; ++hi)
          ranks[hi].add(0, hp.summary[hi], hp.wins[hi]);
        time.report(lg, f.file, "Search 固定式", backend_name(!job.n.dev.empty()));
        work.signal = std::make_unique<FixedSignal>(job, std::move(signal.probes(0)), signal.eval_ms(0), F.S.epoch());
        return Rc::Ok;
      }
      job.why.clear();
    }
    double units = 0;
    bool any = false;
    std::string broken;
    const size_t B = static_cast<size_t>(batch);
    for (size_t b0 = 0; b0 < cands.size(); b0 += B) {
      const size_t b1 = std::min(cands.size(), b0 + B);
      F.progress.at(base::ProgressLevel::Pass, b0 / B + 1, (cands.size() + B - 1) / B);
      std::vector<FactorRef> refs;
      for (size_t k = b0; k < b1; ++k)
        refs.push_back({cands[k].expr, f.frame, f.ret});
      ForestPass<SearchProbes> p(sc, hd, Roots(ft, refs), [&](SearchProbes &q) {
        HoldP &hp = q.at<HoldP>();
        hp.orient = true, hp.trace = trace;
      });
      if (const Rc rc = plan_pass(F, job, p); rc != Rc::Ok)
        return rc;
      units += static_cast<double>((b1 - b0) * job.P.chunks.size());
      lg("候选 %zu ~ %zu: %s, %zu 块, 首块统计 %zu 天, 每块至多 %d 天", b0 + 1, b1, backend_name(!job.n.dev.empty()), job.P.chunks.size(),
         job.P.chunks.front().s1 - job.P.chunks.front().s0, job.P.D);
      if (const Rc rc = run_job(F, job, p, time); rc != Rc::Ok) {
        if (rc != Rc::Broken)
          return rc;
        broken = p.why(0, rc, job);
        continue;
      }
      any = true;
      for (size_t k = b0; k < b1; ++k) {
        const int e = static_cast<int>(k - b0);
        if (!p.why(e, Rc::Ok, job).empty())
          continue;
        const HoldP &hp = p.probes(e).at<HoldP>();
        for (int hi = 0; hi < hd.n; ++hi)
          ranks[hi].add(k, hp.summary[hi], hp.wins[hi]);
      }
    }
    if (!any)
      return give_up(Rc::Broken, broken);
    if (trace >= 0)
      std::ranges::stable_sort(ranks[trace].top, Ranking::better);
    const size_t passes = (cands.size() + B - 1) / B;
    lg("评完: %zu 候选 (%zu 趟) × %d 档, 评估 %.1f ms/候选·块", cands.size(), passes, hd.n, (1e3 * secs(time.start) - time.load) / units);
    time.report(lg, f.file, "Search 候选", passes == 1 ? backend_name(!job.n.dev.empty()) : "逐趟");
    return Rc::Ok;
  }

  // 各档取首点落权重; 全组读完共享参数后, 明细档接走参数和窗线。
  void finish() {
    for (int hi = 0; hi < hd.n; ++hi) {
      const rule::HoldId hold = hd.k[hi];
      SearchHold &sh = tr.at(hold);
      sh.rc = Rc::Ok;
      const Ranking &rank = ranks[hi];
      lg("持有期 %s: 有滚动窗 %zu / %zu 候选", hold_name(hold).c_str(), rank.valid, cands.size());
      for (size_t i = 0; i < std::min(rank.top.size(), kLogTop); ++i) {
        const auto &[stat, roll, sign] = rank.top[i].result;
        lg("  %s 中位 %s %+.4f (平均 %+.4f, %d 窗 × %d 天) · 年化多空 中位 %+.1f%% · 全期 mono %+.3f rIC %+.4f 每期毛多空 %.2fbp @ %s", i == 0 ? "*" : " ",
           st::kTargetName, roll.med, roll.mean, roll.n, roll.win, 100.0 * roll.ann_med, stat.mono, stat.ric.mean, 1e4 * st::ls_period(stat),
           params_of(slots, cands[rank.top[i].id], sign).c_str());
      }
      FactorHold h{.mark = {hold, job.dm.first(), job.dm.dates.back(), static_cast<int>(job.dm.stat_days())}};
      if (rank.top.empty())
        sh.why = strf("没有一个参数点算得出滚动窗 (每窗 ok 行 ≥ %d): 该 Hold 无权重", st::kRollMinRows);
      else {
        const Ranking::Entry &best = rank.top.front();
        const std::string &expr = cands[best.id].expr;
        h.expr = best.result.sign < 0 ? factor::expr::flipped(expr) : expr;
      }
      lg("完成: %s", rank.top.empty() ? "该 Hold 无权重" : "最高的一个即该 Hold 的权重");
      if (FactorHold *x = f.find(hold))
        *x = std::move(h);
      else
        f.holds.insert(std::ranges::find_if(f.holds, [&](const FactorHold &y) { return y.mark.hold > hold; }), std::move(h)); // 档序
    }
    if (trace >= 0)
      for (Ranking::Entry &x : ranks[trace].top)
        tr.points.push_back({x.result.sign, std::move(cands[x.id].v), x.result.roll.med, std::move(x.line), x.result.hold});
  }
};

// 日志 (每因子一份, 每次 Search 覆盖): 头 = 因子 / 模板 / 作用域 / 所搜各档
void open_log(RunLog &lg, const FactorScope &sc, const Factor &f, const rule::Holds &hd, size_t n_jobs) {
  if (!lg.buffer) {
    const std::filesystem::path path = sc.dir.log_path(f.file);
    std::filesystem::create_directories(path.parent_path());
    lg.f.open(path, std::ios::trunc);
    assert(lg.f.is_open() && "Search log 打不开");
  }
  lg.t0 = Clock::now();
  const std::time_t now = std::time(nullptr);
  char ts[32];
  std::strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", std::localtime(&now));
  lg("Search %s  @ %s", f.file.c_str(), ts);
  lg("模板: %s", f.tmpl.c_str());
  lg("后端 %s, 池 %s, 收益口径 %s; 持有期 %s → %zu 个作业 (落 h 后模板相同的档同一个)", backend_name(sc.gpu), sc.pool.c_str(), st::ret_name(f.ret), holds_name(hd).c_str(), n_jobs);
}

// ============================================================================
// Run
// ============================================================================

// 一档权重 (stat 已填) 在持有期 day 上的逐日序列
RunHold day_of(const DayProbes &p, const EvalStat &st, rule::HoldId hold, rule::HoldId day) {
  const int hi = st.index_of(day);
  assert(hi >= 0 && "逐日序列的持有期须是本层标签组之一");
  const HoldEval &h = st.by_hold[static_cast<size_t>(hi)];
  const HoldP &hp = p.at<HoldP>();
  // 多档可指向同一根, 探针的日线不能从首档移走。
  RunHold o{.hold = hold, .ric = {}, .nav = p.at<NavP>().out};
  o.ric.reserve(hp.day(hi).size());
  for (const auto &d : hp.day(hi))
    o.ric.push_back(static_cast<float>(d.ric_mean()));
  for (int l = 0; l < kNavLs; ++l)
    o.turn[l] = static_cast<float>(factor::stat::turn_ann(h, h.turn.lv[l]));
  return o;
}

// 一趟的结局按条目写回。择时趟只接第一趟的好根及其全行日内统计。
template <class Ps>
void land(const ForestPass<Ps> &p, Rc rc, const Job &j, std::span<FactorHold *const> ws, std::span<const Tod *const> all_rows = {}) {
  assert(all_rows.empty() || all_rows.size() == ws.size());
  for (size_t k = 0; k < ws.size(); ++k) {
    const int e = static_cast<int>(k);
    FactorHold &o = *ws[k];
    if (!(o.fail = p.why(e, rc, j)).empty())
      o.stat.reset(), o.peak.reset();
    else if (all_rows.empty()) {
      o.peak.reset();
      p.fill(e, j, o.stat.emplace());
    } else
      p.fill(e, j, o.peak.emplace(), all_rows[k]);
  }
}

// 回放保持原块几何, 不再装叶。一个定向根可对应多个搜参档。
Rc replay(Lease &F, Job &j, ReplayPass &pass, std::span<FactorHold *const> ws, PassTime &time) {
  assert(!pass.roots.empty());
  j.n.x.clear();
  j.n.y.imp = true;
  j.n.y.ry = !pass.peak && std::ranges::any_of(pass.roots, &ReplayRoot::flip);
  const Rc rc = run_job(F, j, pass, time);
  if (rc != Rc::Ok)
    return rc;
  const StatScope scope = stat_scope(*j.sc, j.dm, backend_name(!j.n.dev.empty()));
  for (const ReplayRoot &r : pass.roots) {
    EvalStat result;
    r.out.fill(j, result, pass.peak ? &r.ic.tod : nullptr);
    result.eval_ms = r.ms;
    result.scope = scope;
    for (FactorHold *w : ws)
      if (w->expr == r.expr) {
        w->fail.clear();
        (pass.peak ? w->peak : w->stat) = result;
      }
  }
  return Rc::Ok;
}

template <class Ps>
void add_peak(ReplayPass &pass, const std::string &expr, const Ps &p, const RankTapeP &tape, st::Mode mode, bool flip, double ms, const rule::Holds &hd) {
  const auto &ic = p.template at<IcPdfP>();
  mode.at = peak_rows(ic.tod, hd);
  pass.roots.push_back({expr, tape, p.template at<HoldP>(), ic, p.template at<CoverP>(), p.template at<AlphaP>(), mode, flip, ms});
}

Rc run_fixed(Lease &F, Factor &f, FixedSignal &signal, RunTrace &tr, RunLog &lg) {
  PassTime time;
  Job &j = signal.job;
  F.S.lr.open(j.sc->libs, nullptr);
  const SignalProbes &p = signal.probes;
  std::vector<FactorHold *> ws;
  ReplayPass run{.peak = false};
  for (FactorHold &w : f.holds) {
    if (!w.weighted())
      continue;
    ws.push_back(&w);
    w.peak.reset();
    if (std::ranges::find(run.roots, w.expr, &ReplayRoot::expr) != run.roots.end())
      continue;
    const auto dir = factor::expr::dir_of(j.ft().reparse(w.expr));
    const bool flip = dir == st::kRev;
    const AlphaP &alpha = flip ? static_cast<const AlphaP &>(p.at<ReverseAlphaP>()) : p.at<AlphaP>();
    run.roots.push_back({w.expr, p.at<RankTapeP>(), p.at<HoldP>(), p.at<IcPdfP>(), p.at<CoverP>(), alpha, {f.frame, dir, f.ret}, flip, signal.ms});
  }
  tr.rc = replay(F, j, run, ws, time);
  time.report(lg, f.file, "Run 逐行", "秩回放");
  if (tr.rc == Rc::Ok && timed(f.frame, j.seg())) {
    PassTime peak;
    ReplayPass pass{.peak = true};
    for (const ReplayRoot &r : run.roots)
      add_peak(pass, r.expr, r.out, r.tape, r.mode, r.flip, r.ms, j.hd());
    tr.rc = replay(F, j, pass, ws, peak);
    peak.report(lg, f.file, "Run peak", "秩回放");
  }
  return tr.rc;
}

// 择时只评逐行统计成功的权重, 调仓时刻与日内 rIC 均取自第一趟。
Rc run_peak(Lease &F, Job &j, ForestPass<RecordedProbes> &p, std::span<FactorHold *const> ws, std::span<const FactorRef> refs, PassTime &time) {
  std::vector<FactorHold *> ok;
  std::vector<FactorRef> at;
  std::vector<const Tod *> all_rows;
  ReplayPass pass{.peak = true};
  for (size_t k = 0; k < ws.size(); ++k)
    if (ws[k]->stat) {
      const auto &q = p.probes(static_cast<int>(k));
      const auto &tape = q.at<RankTapeP>();
      if (tape.record && std::ranges::find(pass.roots, ws[k]->expr, &ReplayRoot::expr) == pass.roots.end()) {
        const auto dir = factor::expr::dir_of(j.ft().reparse(refs[k].expr));
        add_peak(pass, ws[k]->expr, q, tape, {refs[k].frame, dir, refs[k].ret}, false, ws[k]->stat->eval_ms, j.hd());
      }
      ok.push_back(ws[k]), at.push_back(refs[k]);
      all_rows.push_back(&p.tod(static_cast<int>(k)));
      at.back().at = p.peak(static_cast<int>(k));
    }
  if (ok.empty())
    return Rc::Ok;
  if (!pass.roots.empty())
    return replay(F, j, pass, ok, time);
  ForestPass<RunProbes> q(*j.sc, j.hd(), Roots(j.ft(), at));
  const Rc rc = run_job(F, j, q, time);
  if (!aborted(rc))
    land(q, rc, j, ok, all_rows);
  return rc;
}

// 森林条目 e ↔ 权重 ws[e]。会话只评目标档, 正式作业评全部档并按需择时。
template <class Ps>
Rc run_with(const FactorScope &sc, Lease &F, Factor &f, std::optional<rule::HoldId> focus, RunTrace &tr, RunLog &lg) {
  PassTime time;
  const FeatureTable &ft = *sc.ft;
  const rule::Holds hd = focus ? rule::Holds::of({*focus}) : ft.y.holds;
  std::vector<FactorHold *> ws;
  std::vector<FactorRef> refs;
  for (FactorHold &o : f.holds)
    if (o.weighted() && hd.has(o.mark.hold))
      ws.push_back(&o), refs.push_back({.expr = o.expr, .frame = f.frame, .ret = f.ret});
  assert(!ws.empty() && "Run 只接有有效权重的因子");
  ForestPass<Ps> p(sc, hd, Roots(ft, refs), [&]([[maybe_unused]] Ps &q) {
    if constexpr (std::is_same_v<Ps, DayProbes>)
      q.template at<NavP>().only = *focus;
  });
  Job j;
  tr = RunTrace{.rc = bind_job(F, sc, p.need(), j)};
  if (tr.rc == Rc::Ok)
    tr.rc = plan_pass(F, j, p);
  if constexpr (std::is_same_v<Ps, RecordedProbes>)
    if (tr.rc == Rc::Ok && timed(f.frame, ft.seg) && reserve_tape(j, p.root_count()))
      for (auto &q : p.all_probes())
        q.template at<RankTapeP>().record = true;
  if (tr.rc == Rc::Ok)
    tr.rc = run_job(F, j, p, time);
  if (aborted(tr.rc))
    return tr.rc;
  land(p, tr.rc, j, ws);
  time.report(lg, f.file, focus ? "Run 会话" : "Run 逐行", backend_name(!j.n.dev.empty()));
  if (tr.rc != Rc::Ok)
    return tr.rc;
  if constexpr (std::is_same_v<Ps, DayProbes>) {
    tr.dates = j.dm.stat_dates();
    for (size_t k = 0; k < ws.size(); ++k)
      if (const FactorHold &o = *ws[k]; o.stat)
        tr.holds.push_back(day_of(p.probes(static_cast<int>(k)), *o.stat, o.mark.hold, *focus));
  } else if constexpr (std::is_same_v<Ps, RecordedProbes>) {
    if (timed(f.frame, ft.seg)) {
      PassTime peak;
      tr.rc = run_peak(F, j, p, ws, refs, peak);
      peak.report(lg, f.file, "Run peak", j.n.x.empty() ? "秩回放" : backend_name(!j.n.dev.empty()));
    }
  }
  return tr.rc;
}

// ============================================================================
// 两核: Search ⇄ Run (只给 run_jobs; 结局直写 f, 细节进 tr; 返回 中断 (Cancel / Stale) 否则 tr.rc)
// ============================================================================

// 会话单搜一档, 入库保留过门槛的权重并补搜其余档。
Rc search_factor(const FactorScope &sc, Lease &F, Factor &f, const FileJob &spec, SearchTrace &tr, FileWork &work) {
  TRACE_N("Search");
  assert(f.searchable() && "Search 只接模板解析过的因子");
  const rule::Holds &all = sc.ft->y.holds;
  rule::Holds hd;
  for (int i = 0; i < all.n; ++i)
    if ((!spec.focus || all.k[i] == *spec.focus) && (!spec.publish || !f.find(all.k[i])))
      hd = hd.with(all.k[i]);
  assert(hd.n > 0 && "无待搜标签档");
  tr = SearchTrace{};
  std::vector<std::pair<factor::expr::Expr, rule::Holds>> js; // 作业 = (落 h 后的模板, 其档); 档序
  for (int i = 0; i < hd.n; ++i)
    tr.holds.push_back({.hold = hd.k[i]});
  factor::expr::Expr tmpl = sc.ft->reparse(f.tmpl);
  if (factor::expr::free_hold(tmpl)) {
    for (int i = 0; i < hd.n; ++i)
      js.emplace_back(sc.ft->reparse(factor::expr::bind_hold(tmpl, hd.k[i])), rule::Holds::of({hd.k[i]}));
  } else
    js.emplace_back(std::move(tmpl), hd);
  open_log(work.log, sc, f, hd, js.size());
  for (size_t g = 0; g < js.size(); ++g) {
    F.progress.at(base::ProgressLevel::Group, g + 1, js.size());
    F.progress.at(base::ProgressLevel::Prep, 0, 0), F.progress.at(base::ProgressLevel::Pass, 0, 0); // 定参 / 采样时还没有趟
    auto &[e, h] = js[g];
    const Rc rc = Searcher(sc, F, f, std::move(e), h, spec, tr, work).run();
    if (tr.rc != Rc::Ok)
      tr.rc = rc;
    if (aborted(rc))
      return rc;
  }
  return tr.rc;
}

Rc run_factor(const FactorScope &sc, Lease &F, Factor &f, const FileJob &spec, RunTrace &tr, FileWork &work) {
  TRACE_N("Run");
  if (work.signal && work.signal->epoch == F.S.epoch() && cost::cur())
    return run_fixed(F, f, *work.signal, tr, work.log);
  work.signal.reset();
  if (!spec.focus)
    return run_with<RecordedProbes>(sc, F, f, {}, tr, work.log);
  assert(sc.ft->y.has(*spec.focus));
  return spec.pts ? run_with<DayProbes>(sc, F, f, spec.focus, tr, work.log) : run_with<TrialProbes<>>(sc, F, f, spec.focus, tr, work.log);
}

} // namespace

std::string lack_of(const FactorScope &sc, const Factor &f) {
  const features::PoolId pool = features::store::pool_id(sc.pool);
  if (!f.searchable() || !sc.libs[label_lib(pool)].ready()) // 作用域没建成 (资产轴 / 标签库): 整表本就不可评, 不逐个标
    return {};
  const features::LibMask used = sc.ft->x.use(sc.ft->reparse(f.tmpl)).libs(pool);
  for (const features::LibId l : features::lib_ids())
    if ((used & features::lib_bit(l)) && !sc.libs[l].ready())
      return features::store::lib_name(l) + " 特征库未建";
  return {};
}

// ============================================================================
// 作业: run_jobs
// ============================================================================

Rc run_jobs(const FactorScope &sc, const FactorFlow &fl, std::span<Factor> fs, std::span<const FileJob> jobs, bool save, const WorkHooks &h) {
  // 一核 c (第 i 个文件作业的 f): 开做 → 持计算句柄跑 kernel(F) (结局直写 f, 细节进 tr) → 动过 (tr.rc Ok) 即落 → 中断即返回 ⇄ 交钩子 done
  const auto core = [&](Core c, size_t i, Factor &f, auto &tr, auto &&kernel, const auto &done) {
    fl.progress.clear_at(); // 外层计数逐核重来 (Search 报 组 / 趟, 块循环报 块; Run 只有块)
    if (h.at)
      h.at(c, f.file, i, jobs.size());
    Rc rc = Rc::Cancel;
    if (Lease F(fl); F)
      rc = kernel(F);
    if (save && tr.rc == Rc::Ok)
      save_factor(sc.dir, f);
    if (!aborted(rc) && done)
      done(f, std::move(tr));
    return rc;
  };
  for (size_t ji = 0; ji < jobs.size(); ++ji) {
    const FileJob &job = jobs[ji];
    const auto it = std::ranges::find(fs, job.file, &Factor::file);
    if (it == fs.end() || !lack_of(sc, *it).empty() || (job.pts > 0 && !it->searchable())) // 扫描后外部删了 / 缺库 / 要搜而外部改坏了: 不做
      continue;
    Factor &f = *it;
    assert(!job.focus || sc.ft->y.has(*job.focus));
    assert(!job.publish || (!save && !job.focus && job.pts > 0 && h.log && f.holds.size() == 1 && f.holds.front().weighted()));
    FileWork work{.log = {.t0 = Clock::now(), .buffer = h.log}};
    if (job.pts > 0 && (!job.publish || sc.ft->y.holds.n > 1)) {
      SearchTrace tr;
      const Rc rc = core(Core::Search, ji + 1, f, tr, [&](Lease &F) { return search_factor(sc, F, f, job, tr, work); }, h.searched);
      if (aborted(rc))
        return rc;
      if (rc != Rc::Ok) // 没动过: 不 Run
        continue;
    }
    if (std::ranges::any_of(f.holds, [&](const FactorHold &o) { return o.weighted() && (!job.focus || o.mark.hold == *job.focus); })) {
      RunTrace tr;
      if (const Rc rc = core(Core::Run, ji + 1, f, tr, [&](Lease &F) { return run_factor(sc, F, f, job, tr, work); }, h.ran); aborted(rc))
        return rc;
    }
  }
  return Rc::Ok;
}

} // namespace alpha::factors
