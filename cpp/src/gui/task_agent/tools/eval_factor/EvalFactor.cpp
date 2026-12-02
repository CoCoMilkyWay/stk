// eval_factor — 调参: 核验落盘 (GUI) → Search + Run (Lab) → 入表封存 (GUI 收尾 Commit)
//   → 有权重: 评估张量 / 表达式 / 调参 (判优表: 最佳 vs 全部参数点平均 · 累计分层 · 分年两张正负柱) ⇄ 无权重 / 没做成: 一行原因 → 版式; 展示的图见 ui/eval_factor/EvalFactor.cpp
#include "gui/task_agent/tools/eval_factor/EvalFactor.hpp"
#include "gui/task_agent/Text.hpp"
#include "gui/task_agent/tools/Bay.hpp"
#include "gui/task_agent/tools/Feed.hpp"

#include "factor/Expr.hpp"
#include "factor/Stat/Contract.hpp"
#include "gui/engine/File.hpp"
#include "gui/engine/Load.hpp"
#include "gui/engine/services/FactorsService.hpp"
#include "misc/date.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <utility>

namespace GUI::Agent {

using json = nlohmann::ordered_json;
using text::fmt;

namespace {

namespace fx = factor::expr;

// 正负柱两行: 上行 |值| 的柱 (8 档, 非零至少 1 档), 下行写号; 非有限值上行写 ·
std::vector<std::string> vbar_lines(const std::vector<double> &v) {
  static constexpr const char *kBar[8] = {"▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"};
  double top = 0.0;
  for (const double x : v)
    if (std::isfinite(x))
      top = std::max(top, std::abs(x));
  std::string up, sign;
  for (const double x : v) {
    const bool ok = std::isfinite(x) && x != 0.0 && top > 0.0;
    up += !std::isfinite(x) ? "·" : ok ? kBar[std::clamp(static_cast<int>(std::ceil(std::abs(x) / top * 8.0)), 1, 8) - 1]
                                       : " ";
    sign += !ok ? " " : x > 0.0 ? "+"
                                : "-";
  }
  return {up, sign};
}
std::pair<double, double> span_of(const std::vector<double> &v) {
  double lo = INFINITY, hi = -INFINITY;
  for (const double x : v)
    if (std::isfinite(x))
      lo = std::min(lo, x), hi = std::max(hi, x);
  return {lo, hi};
}

Sweep sweep_of(const Engine::SearchResult &r) {
  Sweep s{.slots = r.slots};
  for (const misc::Ymd d : r.dates)
    s.dates.push_back(static_cast<int>(d));
  int sign = 0; // 写进的权重的符号 (cands 按 score 降序, 首个有窗的即权重)
  for (const Engine::SearchCand &c : r.cands) {
    if (!c.roll.ok())
      continue;
    if (!sign)
      sign = c.sign;
    const double k = c.sign == sign ? 1.0 : -1.0;
    Point p{c.v, k * c.roll.med, k * c.mono, k * c.ls, k * c.ric, c.line};
    if (k < 0)
      for (float &x : p.line)
        x = -x;
    s.pts.push_back(std::move(p));
  }
  std::stable_sort(s.pts.begin(), s.pts.end(), [](const Point &a, const Point &b) { return a.score > b.score; });
  return s;
}

// Run 顺带的逐日序列 → 每个算出来的权重一份
std::vector<DayTrace> days_of(const std::vector<Engine::FactorRow> &rows, const Engine::DayLines &dl) {
  std::vector<DayTrace> out;
  for (size_t e = 0; e < rows.size(); ++e) {
    const Engine::DayLine &x = dl.rows[e];
    if (x.nav.n == 0)
      continue;
    assert(x.nav.n == Engine::kNavExcess && x.nav.P == static_cast<int>(dl.dates.size()) && x.ric.size() == dl.dates.size());
    DayTrace d{.expr = rows[e].expr, .sign = rows[e].sign, .dates = {}};
    for (const misc::Ymd t : dl.dates)
      d.dates.push_back(static_cast<int>(t));
    double s = 0.0, s2 = 0.0;
    int m = 0;
    for (const float v : x.ric) {
      if (!std::isnan(v))
        s += v, s2 += static_cast<double>(v) * v, ++m;
      d.cum.push_back(static_cast<float>(s));
    }
    const double mean = m ? s / m : 0.0, var = m > 1 ? (s2 - m * mean * mean) / (m - 1) : 0.0;
    d.ir = ann_ir(mean, var > 0.0 ? std::sqrt(var) : 0.0);
    for (int i = 0; i < Engine::kNavExcess; ++i)
      (i < Engine::kNavLayers ? d.lay : d.ls).emplace_back(x.nav.at(i), x.nav.at(i) + x.nav.P);
    d.turn.assign(std::begin(x.turn), std::end(x.turn));
    out.push_back(std::move(d));
  }
  return out;
}

// GUI 线程收尾: 候选目录按这趟的结局重扫, 入表封存 (BROKEN 之外都算做成)
Commit absorb(bool ok, std::string err, Sweep sweep, std::vector<DayTrace> days) {
  return [ok, err = std::move(err), sweep = std::move(sweep), days = std::move(days)](ToolOut &o, Desk &desk) mutable {
    auto r = std::static_pointer_cast<TrialRes>(o.res);
    assert(r);
    r->st.res = desk.absorb(r->st.file, ok, err, std::move(sweep), std::move(days));
    const bool fine = r->st.res.verdict != Verdict::Broken;
    o = Done(std::move(r), fine);
  };
}

// 与 Factors 页的一个文件作业同一序列, 只搜会话的一档: 扫 → Search (fresh) → 重扫 → Run (顺带逐日序列)
Commit run_eval(const Engine::FactorScope &fsc, const std::string &file, Bay &bay) {
  std::vector<Engine::FactorRow> rows;
  Engine::ScanFactorFile(fsc.dir, file, *fsc.ft, rows);
  assert(!rows.empty() && rows.front().error.empty() && !rows.front().tmpl.empty() && "候选已过 stage 查验");
  bay.step(LabStep::Search);
  Engine::SearchResult sres;
  Engine::Rc rc = Engine::Rc::Cancel;
  if (Engine::Lease l(bay.flow); l)
    rc = Engine::SearchFactor(fsc, bay.flow, rows.front(), bay.env.hold, /*fresh=*/true, sres);
  if (bay.cancelled())
    return {};
  if (rc != Engine::Rc::Ok)
    return absorb(false, rc == Engine::Rc::Stale ? Engine::kStaleMsg : sres.why.empty() ? "Search 中止"
                                                                                        : sres.why,
                  {}, {});
  Sweep sweep = sweep_of(sres);
  if (sres.n_weights == 0)
    return absorb(true, {}, std::move(sweep), {});
  bay.step(LabStep::Run);
  rows.clear();
  Engine::ScanFactorFile(fsc.dir, file, *fsc.ft, rows);
  Engine::DayLines dl{.hold = bay.env.hold};
  rc = Engine::Rc::Cancel;
  if (Engine::Lease l(bay.flow); l)
    rc = Engine::RunFactor(fsc, bay.flow, rows, {}, &dl);
  if (bay.cancelled())
    return {};
  if (rc != Engine::Rc::Ok)
    return absorb(false, rc == Engine::Rc::Stale ? Engine::kStaleMsg : "Run 中止", std::move(sweep), {});
  return absorb(true, {}, std::move(sweep), days_of(rows, dl));
}

std::string formula(const Weight &w) { return (w.sign < 0 ? "-" : "") + w.expr; }

// 模板里的首个叶 (无权重时提示先看它)
std::string first_leaf(const std::string &e) {
  for (const char *p : {"bar.", "lob."})
    if (const size_t a = e.find(p); a != std::string::npos) {
      size_t b = a;
      while (b < e.size() && (std::isalnum(static_cast<unsigned char>(e[b])) || e[b] == '_' || e[b] == '.'))
        ++b;
      return e.substr(a, b - a);
    }
  return e;
}

// 没落文件的原因的一句 (折叠后): 去掉括号里的补充, 只留 "只换了截面根" 的提示
std::string short_why(const std::string &err) {
  std::string s = err.substr(0, err.find(" ("));
  std::erase(s, '`');
  if (err.find("只换了截面根") != std::string::npos)
    s += " (只换了截面根)";
  return s;
}

} // namespace

const Weight *TrialRes::shown() const { return !hollow && st.res.visible && st.res.verdict == Verdict::Weights ? st.res.best() : nullptr; }

std::string TrialRes::verdict() const {
  if (hollow || st.res.verdict == Verdict::Null)
    return "无权重";
  if (st.res.verdict == Verdict::Weights)
    return shown() ? "有权重" : "有权重 (不在当前评估期上)";
  if (st.res.verdict == Verdict::Pending)
    return "未评完";
  return "没做成";
}

Page TrialRes::page() const {
  Page p;
  const Result &r = st.res;
  const Weight *w = shown();
  if (hollow || r.verdict == Verdict::Null) {
    p.line("Search 没有一个参数点算得出滚动窗 (几乎不触发 / 评估期太短); 先 `view {exprs: [\"" + first_leaf(st.cand.expr) + "\"]}` 看它为什么没有有效行");
    return p;
  }
  if (r.verdict == Verdict::Unstaged) {
    p.line("未落文件: " + r.error);
    return p;
  }
  if (r.verdict == Verdict::Broken) {
    p.line("BROKEN: " + r.error + "; 改了重交");
    return p;
  }
  if (r.verdict == Verdict::Pending) {
    p.line("未评完" + (r.error.empty() ? std::string() : ": " + r.error));
    return p;
  }
  if (!w) {
    p.line("候选的统计不在当前评估期上 (不可比), 重评或换名再交");
    return p;
  }
  const int nd = r.daily ? static_cast<int>(r.daily->dates.size()) : days;
  const std::string d0 = r.daily && !r.daily->dates.empty() ? misc::dash(r.daily->dates.front()) : "", d1 = r.daily && !r.daily->dates.empty() ? misc::dash(r.daily->dates.back()) : "";
  p.lines({"评估张量: 日 " + text::thou(nd) + " × 行 " + std::to_string(seg) + " × 只 " + text::thou(assets) + " = " + text::big(static_cast<double>(nd) * seg * assets) + " 格",
           "- 日 " + text::thou(nd) + ": " + (d0.empty() ? std::string() : d0 + " ~ " + d1 + "; ") + "评估期全段",
           "- 行 " + std::to_string(seg) + ": " + level + " 层, " + (seg == 1 ? std::string("每天 1 行 (收盘)") : "竞价 " + std::to_string(open) + " + 连续 " + std::to_string(seg - open)) +
               "; 持有期 " + HoldWhere(hold, seg),
           "- 只 " + text::thou(assets) + ": 进过池的资产; 每行在池 ≈ " + text::thou(w->inpool)});
  p.h3("表达式").bullets({"因子 `" + st.cand.name + "` → `" + formula(*w) + "` (最佳权重" + (w->sign < 0 ? "; 已整体取反: 根的输入越低越做多, 以下各数都按此方向" : "; 按模板原样排序") + ")",
                          "思路: " + st.cand.note});
  // 判优: 最佳 vs 全部参数点平均
  const std::vector<Point> pts = r.sweep ? r.sweep->pts : std::vector<Point>{};
  const size_t P = pts.size();
  const auto avg = [&](double Point::*f) {
    double s = 0.0;
    for (const Point &x : pts)
      s += x.*f;
    return P ? s / static_cast<double>(P) : NAN;
  };
  const std::string fills = Fills(st.cand.expr, w->expr);
  const std::string miss = GateMiss(gate, r), g = text::num(gate.min);
  p.h3("调参").h4("判优").bullets({"口径: Search " + std::to_string(r.sweep ? r.sweep->slots.size() : 0) + " 个自由参数, " + std::to_string(P) + " 个参数点算出了滚动窗; 平均列 = 这 " +
                                       std::to_string(P) + " 点各自的值取均值 (Search 只记 rIC / mono / 中位 mono / 毛多空, 其余写 —)",
                                   "读法: 最佳远高于平均 = 孤峰, 多半是挑出来的; 两列相近 = 对参数不敏感",
                                   (miss.empty() ? "达入库门槛: " + std::string(kGateName) + " " + text::r3(w->mono) + " ≥ " + g
                                                 : "未达入库门槛: " + std::string(kGateName) + " " + text::r3(w->mono) + " < " + g)});
  const std::string pc = std::to_string(P) + " 点平均";
  Tab t{{"指标", "最佳 `" + fills + "`", pc}, {}};
  const auto row = [&](const char *name, const std::string &best, double bt, const std::string &av, double at) { t.rows.push_back({name, Cell(best, bt), Cell(av, at)}); };
  row("rIC (评估期均值)", text::r4(w->ric), w->ric, text::r4(avg(&Point::ric)), avg(&Point::ric));
  row("全期 mono (门槛用)", text::r3(w->mono), w->mono, text::r3(avg(&Point::mono)), avg(&Point::mono));
  row("中位 mono (打分用)", text::r3(w->score), w->score, text::r3(avg(&Point::score)), avg(&Point::score));
  row("每期毛多 (G20 超额)", text::bp2(w->lng) + "bp", w->lng, "—", NAN);
  row("每期毛空 (G1 跑输, 正 = 跑输)", text::bp2(w->sht) + "bp", w->sht, "—", NAN);
  row("每期毛多空 (两者之半)", text::bp2(w->gross) + "bp", w->gross, text::bp2(avg(&Point::ls)) + "bp", avg(&Point::ls));
  row("每期成本", text::ubp2(w->cost) + "bp", NAN, "—", NAN);
  row("每期净多空 (毛多空 − 成本)", text::bp2(w->net) + "bp", w->net, "—", NAN);
  row("每期换手 买 / 卖 (占一批资金)", text::pct(w->buy) + " / " + text::pct(w->sell), NAN, "—", NAN);
  p.table(std::move(t));
  const std::string c = fmt("%.2gbp", (fee.commission + fee.transfer) * 1e4), im = fmt("%.1fbp", fee.impact * 1e4), sp = fmt("%.0fbp", fee.stamp * 1e4);
  p.bullets({"每期 = 一行建的那批仓从开仓到平仓, 不年化; 超额 = 减同一行的池内均值; 换手是多空两端的均值",
             "成本 = 买 × (固定冲击 " + im + " + 佣金 " + c + ") + 卖 × (固定冲击 " + im + " + 佣金 " + c + " + 印花税 " + sp + ")"});
  if (r.daily) {
    std::vector<double> v;
    for (int k = 0; k < factor::stat::kGroups; ++k) {
      double s = 0.0;
      for (const float x : r.daily->lay[static_cast<size_t>(k)])
        s += std::log1p(static_cast<double>(x));
      v.push_back(s);
    }
    const auto [lo, hi] = span_of(v);
    p.h4("累计分层")
        .bullets({"口径: 最佳权重, G1 → G20 各组超额在评估期上的对数累计; 上行柱高 ∝ |值|, 下行写号; [最小 " + fmt("%+.3f", lo) + ", 最大 " + fmt("%+.3f", hi) + "]",
                  "读法: 越单调越好 (真因子, 不是过拟合); 两端差得越大越好 (强度够, 打得赢成本)"})
        .lines(vbar_lines(v))
        .plot(0);
  }
  if (!w->years.empty()) {
    p.h4("分年").bullets({"口径: 最佳权重; 每年一字 (" + std::to_string(w->years.front().year) + " → " + std::to_string(w->years.back().year) + "); 上行柱高 ∝ |值|, 下行写号, 标题后接 [最小, 最大]",
                          "读法: 少数年份撑起 = 参数多半是挑出来的; 近年明显衰减 = 信号在失效; 某年换手突高 = 那段信号不稳"});
    const auto block = [&](const std::string &name, double Year::*f, std::string (*fm)(double), const char *unit) {
      std::vector<double> v;
      for (const Year &y : w->years)
        v.push_back(y.*f);
      const auto [lo, hi] = span_of(v);
      std::vector<std::string> ls{name + " [" + fm(lo) + ", " + fm(hi) + unit + "]"};
      for (std::string &s : vbar_lines(v))
        ls.push_back(std::move(s));
      p.lines(std::move(ls));
    };
    block("中位 mono", &Year::med, text::r3, "");
    block("rIC", &Year::ric, [](double x) { return fmt("%+.4f", x); }, "");
    block("年换手", &Year::turn, [](double x) { return fmt("%.0f", x); }, " 倍");
  }
  return p;
}

std::string TrialRes::fold(const Call &c) const {
  const std::string head = HeadOf(c) + " — " + verdict();
  const Weight *w = shown();
  if (hollow || st.res.verdict == Verdict::Null)
    return head + ": 没有一个参数点算得出滚动窗";
  if (!w)
    return head + ": " + short_why(st.res.error.empty() ? std::string(def(st.res.verdict).cn) : st.res.error);
  const bool pass = GateMiss(gate, st.res).empty();
  double avg = NAN;
  if (st.res.sweep && !st.res.sweep->pts.empty()) {
    avg = 0.0;
    for (const Point &x : st.res.sweep->pts)
      avg += x.score / static_cast<double>(st.res.sweep->pts.size());
  }
  return head + (pass ? ", 达门槛" : ", 未达门槛") + "\n- 思路: " + text::head(st.cand.note, 30) + "\n- 最佳 `" + formula(*w) + "` · 中位 mono " + text::r3(w->score) +
         (std::isfinite(avg) ? " (" + std::to_string(st.res.sweep->pts.size()) + " 点平均 " + text::r3(avg) + ")" : std::string()) + " · " + kGateName + " " + text::r3(w->mono) +
         (pass ? " ≥ " : " < ") + "门槛 " + text::num(gate.min) + " · 每期净多空 " + text::bp2(w->net) + "bp · 年换手 " + fmt("%.0f", w->turn) + " 倍";
}

std::string TrialRes::title() const { return st.cand.name + " " + st.cand.name_cn + " · " + (hollow ? std::string("无权重") : Brief(st.res)); }

Effect TrialRes::effect() const { return {.staged = st.file, .verdict = hollow ? Verdict::Null : st.res.verdict}; }

bool TrialRes::abort() {
  st.file.clear();
  st.res = Result{.name = st.cand.name,
                  .name_cn = st.cand.name_cn,
                  .tmpl = st.cand.expr,
                  .note = st.cand.note,
                  .error = "研究员取消了这次调参",
                  .verdict = Verdict::Unstaged,
                  .visible = false};
  return true;
}

json TrialRes::save() const { return {{"cand", st.cand}, {"file", st.file}, {"error", st.res.error}, {"hollow", hollow}}; }

namespace {
std::shared_ptr<TrialRes> fresh(Seat &s) {
  auto k = std::make_shared<TrialRes>();
  const Context &c = s.desk.ctx();
  k->gate = s.gate, k->fee = s.desk.fee(), k->hold = s.desk.scope().hold;
  k->seg = c.seg, k->open = c.open, k->days = static_cast<int>(c.days.size()), k->assets = static_cast<int>(c.codes.size()), k->level = c.level;
  return k;
}
} // namespace

ResPtr TrialRes::load(const Call &, const json &j, Seat &s) {
  auto k = fresh(s);
  j.at("cand").get_to(k->st.cand);
  j.at("file").get_to(k->st.file);
  k->hollow = j.at("hollow").get<bool>();
  const std::vector<Result> &rs = s.desk.results();
  const auto it = k->st.ok() ? std::ranges::find(rs, k->st.file, &Result::file) : rs.end();
  k->st.res = it != rs.end() ? *it
              : k->st.ok()   ? Result{.error = "候选文件已不在", .verdict = Verdict::Pending}
                             : Result{.error = j.at("error").get<std::string>(), .verdict = Verdict::Unstaged};
  return k;
}

Prep EvalFactor(const Call &c, Seat &s) {
  auto r = fresh(s);
  r->st = s.desk.stage({c.str("name"), c.str("name_cn"), c.str("expr"), c.str("note")});
  if (!r->st.ok())
    return {Done(std::move(r), false), {}};
  const Engine::FactorScope fsc = s.desk.factor_scope(s.gpu);
  const std::string file = r->st.file;
  if (s.hollow) {
    r->hollow = true;
    return {{.res = std::move(r)}, [](Bay &) { return absorb(true, {}, {}, {}); }};
  }
  return {{.res = std::move(r)}, [fsc, file](Bay &bay) { return run_eval(fsc, file, bay); }};
}

std::string HeadEvalFactor(const Call &c) { return "eval_factor " + c.str("name") + " (" + c.str("name_cn") + ")"; }

namespace {

// 模板 = 归一根 (窗口统计 (本层叶, 裸 d)); 全部拼法打乱后逐个试, 交第一个过 stage 全部查验的 (一个都不过才交末一个, 原因见结果)
Cand template_of(Feed &p) {
  constexpr std::string_view kWraps[] = {"TsMeanRoll", "TsStdRoll", "TsSumRoll", "TsDeltaRoll", "TsMaxRoll", "TsMinRoll", "TsSlopeRoll", "TsZRoll", "TsWmaRoll", "TsSkewRoll"};
  static_assert(std::ranges::all_of(kWraps, [](std::string_view n) { return fx::op_index(n) >= 0; }), "试样窗口算子须都在 OpTable 里");
  const auto open = [&](std::string_view n) { return std::ranges::any_of(p.ctx.ops, [&](const Op &o) { return o.name == n; }); };
  std::vector<std::string_view> roots, wraps;
  for (const int i : fx::kCsRoots)
    if (open(fx::kOps[i].name))
      roots.push_back(fx::kOps[i].name);
  for (const std::string_view w : kWraps)
    if (open(w))
      wraps.push_back(w);
  if (roots.empty())
    roots.push_back(fx::kOps[fx::kCsRoots[0]].name);
  if (wraps.empty())
    wraps.push_back(std::string_view());
  std::vector<std::string> leaves = p.grid();
  if (leaves.empty())
    leaves.push_back(p.leaf());
  struct Pick {
    size_t x, w, r;
  };
  std::vector<Pick> all;
  for (size_t x = 0; x < leaves.size(); ++x)
    for (size_t w = 0; w < wraps.size(); ++w)
      for (size_t r = 0; r < roots.size(); ++r)
        all.push_back({x, w, r});
  std::shuffle(all.begin(), all.end(), p.rng);
  Cand c{.name_cn = "样例"};
  for (const Pick &k : all) {
    const std::string &x = leaves[k.x];
    const std::string_view w = wraps[k.w], r = roots[k.r];
    c.name = "sample_" + std::to_string(p.below(1000000));
    c.name_cn = "样例" + std::to_string(p.below(100));
    c.expr = std::string(r) + "(" + (w.empty() ? x : std::string(w) + "(" + x + ", d)") + ")";
    c.note = "样例: 检验 " + x + (w.empty() ? "" : " 的 " + std::string(w)) + " 的截面排序";
    if (p.desk.vet(c).empty())
      break;
  }
  return c;
}

json args_of(const Cand &c) { return {{"name", c.name}, {"name_cn", c.name_cn}, {"expr", c.expr}, {"note", c.note}}; }

} // namespace

Draw SampleEvalWeights(Feed &p) { return {.tool = Tool::EvalFactor, .args = args_of(template_of(p))}; }

Draw SampleEvalNoWeights(Feed &p) { return {.tool = Tool::EvalFactor, .args = args_of(template_of(p)), .hollow = true}; }

// 与已试候选同式: 取最好的一个候选的模板, 换一个截面根 (CsRank ⇄ CsNormRank ⇄ CsZ)
Draw SampleEvalFail(Feed &p) {
  Cand c = template_of(p);
  if (const Result *b = p.best()) {
    std::string e = b->tmpl;
    for (const auto &[a, z] : {std::pair{"CsRank(", "CsNormRank("}, std::pair{"CsNormRank(", "CsZ("}, std::pair{"CsZ(", "CsRank("}})
      if (e.starts_with(a)) {
        e = z + e.substr(std::string_view(a).size());
        break;
      }
    c.expr = e, c.note = "相对 " + b->name + " 只换截面根";
  }
  c.name += "_twin";
  return {.tool = Tool::EvalFactor, .args = args_of(c)};
}

} // namespace GUI::Agent
