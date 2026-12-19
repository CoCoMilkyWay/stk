// eval_factor — 调参: 核验落盘 (GUI) → Search + Run (Lab) → 入表封存 (GUI 收尾 Commit)
//   → 有权重: 评估张量 / 表达式 / 调参 (判优表: 最佳 vs 全部参数点平均 · 累计分层 · 分年两张正负柱) ⇄ 无权重 / 没做成: 一行原因 → 版式; 展示的图见 agent/gui/tools/eval_factor/EvalFactor.cpp
#include "agent/app/tools/eval_factor/EvalFactor.hpp"
#include "agent/app/Text.hpp"
#include "agent/app/tools/Feed.hpp"

#include "alpha/app/FactorsService.hpp"
#include "alpha/engine/File.hpp"
#include "alpha/engine/Load.hpp"
#include "base/Date.hpp"
#include "factor/Expr.hpp"
#include "factor/search/Config.hpp"
#include "factor/stat/Contract.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace agent::app {

using json = nlohmann::ordered_json;
using text::fmt;

namespace {

namespace fx = factor::expr;

// 搜出的不加窗点 (fills_of 的 "<Op>.<键>=<值>" 项): 窗长 1 的 Sum / Mean / Max / Min / Wma / WMean / Quantile 与 k = 1 的 MeanEma 即输入本身
std::vector<std::string> idle_of(const std::string &fills) {
  static constexpr std::string_view kIdle[] = {"TsSumRoll.d=1", "TsMeanRoll.d=1", "TsMaxRoll.d=1", "TsMinRoll.d=1", "TsWmaRoll.d=1", "TsWMeanRoll.d=1", "TsQuantileRoll.d=1", "TsMeanEma.k=1"};
  std::vector<std::string> o;
  for (size_t b = 0; b < fills.size();) {
    const size_t e = std::min(fills.find(", ", b), fills.size());
    const std::string_view f = std::string_view(fills).substr(b, e - b);
    if (std::ranges::contains(kIdle, f))
      o.emplace_back(f);
    b = e + 2;
  }
  return o;
}

// 一档的扫参 (成本口径同候选权重: Config 口径段)
Sweep sweep_of(const alpha::app::SearchTrace &r, rule::HoldId hold, const rule::Fee &fee, const rule::CostSpec &cost) {
  Sweep s{.slots = r.slots};
  for (const base::Ymd d : r.dates)
    s.dates.push_back(static_cast<int>(d));
  const alpha::app::SearchCand *w = nullptr; // 写进的权重 (cands 按 score 降序, 首个有窗的即权重)
  for (const alpha::app::SearchCand &c : r.at(hold).cands) {
    if (!c.roll.ok())
      continue;
    if (!w)
      w = &c;
    Point p{Perf::of(c.roll.med, c.stat, c.turn, cost.amount, fee), c.v, c.line};
    if (fx::negated(c.expr) != fx::negated(w->expr)) { // 按权重方向读
      p.flip();
      for (float &x : p.line)
        x = -x;
    }
    s.pts.push_back(std::move(p));
  }
  std::stable_sort(s.pts.begin(), s.pts.end(), [](const Point &a, const Point &b) { return a.score > b.score; });
  return s;
}

// Run 顺带的逐日序列 → 每个算出来的权重一份
std::vector<DayTrace> days_of(const alpha::engine::Factor &f, const alpha::app::RunTrace &r) {
  std::vector<DayTrace> out;
  for (size_t e = 0; e < f.holds.size(); ++e) {
    const alpha::app::DayLine &x = r.lines[e];
    if (x.nav.n == 0)
      continue;
    assert(x.nav.n == alpha::engine::kNavExcess && x.nav.P == static_cast<int>(r.dates.size()) && x.ric.size() == r.dates.size());
    DayTrace d{.expr = f.holds[e].expr, .dates = {}};
    for (const base::Ymd t : r.dates)
      d.dates.push_back(static_cast<int>(t));
    rule::Daily ic;
    for (const float v : x.ric) {
      if (!std::isnan(v))
        ic.add(v);
      d.cum.push_back(static_cast<float>(ic.s1));
    }
    d.ir = ic.sharpe();
    for (int i = 0; i < alpha::engine::kNavExcess; ++i)
      (i < alpha::engine::kNavLayers ? d.lay : d.ls).emplace_back(x.nav.at(i), x.nav.at(i) + x.nav.P);
    d.turn.assign(std::begin(x.turn), std::end(x.turn));
    out.push_back(std::move(d));
  }
  return out;
}

// GUI 线程收尾: 候选目录按这趟的结局重扫, 入表封存 (做成与否随结局, 收尾时 redo 定)
Commit absorb(bool ok, std::string err, Sweep sweep, std::vector<DayTrace> days) {
  return [ok, err = std::move(err), sweep = std::move(sweep), days = std::move(days)](ResPtr o, Desk &desk) mutable {
    assert(o);
    TrialRes &r = static_cast<TrialRes &>(*o);
    r.st.res = desk.absorb(r.st.file, ok, err, std::move(sweep), std::move(days));
    return o;
  };
}

// 与 Factors 页的一个文件作业同一份 (run_jobs): Search 本层全部档落盘 → 有权重即 Run (顺带会话档的逐日序列) 落盘; 结局按会话的一档读
Commit run_eval(const alpha::engine::FactorScope &fsc, const std::string &file, Bay &bay) {
  const rule::HoldId hold = bay.env.ctx->hold;
  alpha::engine::Factor f = alpha::engine::load_factor(fsc.dir, file, *fsc.ft);
  assert(f.searchable() && "候选已过 stage 查验");
  bay.step(LabStep::Search);
  alpha::engine::Rc ran = alpha::engine::Rc::Cancel;
  alpha::app::SearchTrace st; // 没回调 (中断) = 空
  std::vector<DayTrace> days;
  const alpha::app::FileJob job{file, factor::search::kInit};
  const alpha::engine::Rc rc = alpha::app::run_jobs(fsc, bay.flow, std::span(&f, 1), std::span(&job, 1), /*save=*/true,
                                                    {.at = {},
                                                     .searched =
                                                         [&](const alpha::engine::Factor &, const alpha::app::SearchTrace &x) {
                                                           st = x;
                                                           if (st.at(hold).best())
                                                             bay.step(LabStep::Run);
                                                         },
                                                     .ran =
                                                         [&](const alpha::engine::Factor &, alpha::engine::Rc r, const alpha::app::RunTrace &x) {
                                                           ran = r;
                                                           days = days_of(f, x);
                                                         },
                                                     .day = hold});
  if (bay.cancelled())
    return {};
  if (rc == alpha::engine::Rc::Stale)
    return absorb(false, alpha::engine::kStaleMsg, {}, {});
  const alpha::app::SearchHold *sh = st.holds.empty() ? nullptr : &st.at(hold);
  if (!sh || sh->rc != alpha::engine::Rc::Ok)
    return absorb(false, !sh || sh->why.empty() ? "Search 中止" : sh->why, {}, {});
  Sweep sweep = sweep_of(st, hold, bay.env.ctx->fee, fsc.cost);
  if (!sh->best())
    return absorb(true, {}, std::move(sweep), {});
  if (ran != alpha::engine::Rc::Ok)
    return absorb(false, "Run 中止", std::move(sweep), {});
  return absorb(true, {}, std::move(sweep), std::move(days));
}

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

// 没落文件的原因的一句 (折叠后): 去掉括号里的补充与 "已试候选" 的称谓, 只留 "只换了截面根" 的提示
std::string short_why(const std::string &err) {
  std::string s = text::plain(err.substr(0, err.find(" (")));
  if (const size_t p = s.find("已试候选"); p != std::string::npos)
    s.erase(p, std::string_view("已试候选").size());
  if (err.find("只换了截面根") != std::string::npos)
    s += " (只换了截面根)";
  return s;
}

} // namespace

const Weight *TrialRes::shown() const { return st.res.verdict == Verdict::Weights && st.res.visible ? st.res.best() : nullptr; }

Page TrialRes::page() const {
  Page p;
  const Result &r = st.res;
  const Weight *w = shown();
  if (r.verdict == Verdict::Null) {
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
  const Context &cx = *ctx;
  const size_t nd = r.daily ? r.daily->dates.size() : cx.days.size();
  const std::string d0 = r.daily && !r.daily->dates.empty() ? base::dash(r.daily->dates.front()) : "", d1 = r.daily && !r.daily->dates.empty() ? base::dash(r.daily->dates.back()) : "";
  p.tensor("评估张量", {{"日", static_cast<double>(nd), (d0.empty() ? std::string() : d0 + " ~ " + d1 + "; ") + "评估期全段"},
                        {"行", static_cast<double>(cx.seg), rows_of(cx.level, cx.seg, cx.open) + "; 持有期 " + hold_where(cx.hold, cx.seg)},
                        {"只", static_cast<double>(cx.codes.size()), "进过池的资产; 每行在池 ≈ " + base::thou(w->inpool)}});
  p.h3("表达式").bullets({"因子 `" + st.cand.name + "` → `" + w->expr + "` (最佳权重" + (fx::negated(w->expr) ? "; 已整体取反: 根的输入越低越做多, 以下各数都按此方向" : "; 按模板原样排序") + ")",
                          "思路: " + st.cand.note});
  // 判优: 最佳 vs 全部参数点平均
  static const Sweep kNoSweep;
  const Sweep &sw = r.sweep ? *r.sweep : kNoSweep;
  const size_t P = sw.pts.size();
  const std::string fills = fills_of(r.tmpl, w->expr);
  const bool swept = !sw.slots.empty();
  const std::string gate_line = (gate_miss(gate, r).empty() ? "达入库门槛: " : "未达入库门槛: ") + gate_cmp(gate, r);
  const bool has_w = std::ranges::any_of(sw.slots, [](const std::string &s) { return s.find(".w") != std::string::npos; });
  const rule::Fee &fee = cx.fee;
  const std::string c = fmt("%.2gbp", (fee.commission + fee.transfer) * 1e4), am = amount_name(cx.cost.amount), sp = fmt("%.0fbp", fee.stamp * 1e4);
  std::vector<Item> how{"每期 = 一行建的那批仓从开仓到平仓, 不年化; 超额 = 减同一行的池内均值; 换手是多空两端的均值",
                        "成本 = 买 × (模型冲击 " + am + " + 佣金 " + c + ") + 卖 × (模型冲击 " + am + " + 佣金 " + c + " + 印花税 " + sp + ")"};
  if (swept)
    how.emplace_back("平均列 = Search 全部算出滚动窗的参数点各自的值按最佳的方向读后取均值 (Search 只正向评一趟, 取反由正向改读, 组边界上至多差一个秩位: 与最佳列 (按方向精确重评) 同一点可差千分位)");
  std::vector<Item> read{"最佳远高于平均 = 孤峰, 多半是挑出来的; 两列相近 = 对参数不敏感"};
  if (has_w)
    read.emplace_back("本模板有裸 w: w 的区间含正负两号, 平均混进了方向相反的组合, 偏低是常态, 不据它判孤峰");
  std::vector<Item> head{how_of(std::move(how))};
  if (swept)
    head.push_back(read_of(std::move(read)));
  head.emplace_back(swept ? "Search: " + std::to_string(sw.slots.size()) + " 个自由参数, " + std::to_string(P) + " 个参数点算出了滚动窗" : std::string("Search: 没有自由参数, 只评模板本身这一点"));
  if (const std::vector<std::string> idle = idle_of(fills); !idle.empty())
    head.emplace_back("窗退化: " + text::join(idle, " / ") + " 即输入本身, 这一层没起作用 (去掉它, 或说明为什么要窗)");
  head.emplace_back(gate_line);
  p.h3("调参").h4("判优").bullets(std::move(head));
  Tab t{{"指标", swept && !fills.starts_with('`') ? "最佳 `" + fills + "`" : std::string("最佳")}, {}};
  if (swept)
    t.head.push_back(std::to_string(P) + " 点平均");
  const auto row = [&](const char *name, const std::string &best, double bt, const std::string &av, double at) {
    t.rows.push_back(swept ? std::vector<Cell>{name, Cell(best, bt), Cell(av, at)} : std::vector<Cell>{name, Cell(best, bt)});
  };
  // 一量一行: 最佳 ⇄ 平均同一成员 (tint = 按号着色)
  const auto stat = [&](const char *name, double Perf::*f, std::string (*fm)(double), bool tint) {
    const double b = w->*f, a = sw.mean(f);
    row(name, fm(b), tint ? b : NAN, fm(a), tint ? a : NAN);
  };
  const auto bp = [](double x) { return text::bp2(x) + "bp"; };
  const auto ubp = [](double x) { return text::ubp2(x) + "bp"; };
  stat("rIC (评估期均值)", &Perf::ric, text::r4, true);
  stat("全期 mono (门槛用)", &Perf::mono, text::r3, true);
  stat("中位 mono (打分用)", &Perf::score, text::r3, true);
  stat("每期毛多 (G20 超额)", &Perf::lng, bp, true);
  stat("每期毛空 (G1 跑输, 正 = 跑输)", &Perf::sht, bp, true);
  stat("每期毛多空 (两者之半)", &Perf::gross, bp, true);
  stat("每期成本", &Perf::cost, ubp, false);
  stat("每期净多空 (毛多空 − 成本)", &Perf::net, bp, true);
  row("每期换手 买 / 卖 (占一批资金)", text::pct(w->buy) + " / " + text::pct(w->sell), NAN, text::pct(sw.mean(&Perf::buy)) + " / " + text::pct(sw.mean(&Perf::sell)), NAN);
  p.table(std::move(t));
  if (r.daily) {
    std::vector<double> v;
    for (int k = 0; k < factor::stat::kGroups; ++k) {
      double s = 0.0;
      for (const float x : r.daily->lay[static_cast<size_t>(k)])
        s += std::log1p(static_cast<double>(x));
      v.push_back(s);
    }
    const auto [lo, hi] = text::range(v);
    p.h4("累计分层")
        .bullets({how_of({"最佳权重, G1 → G20 各组超额在评估期上的对数累计", "每组一字, 上行柱高 ∝ 值 − 最小 (最低组 ▁, 最高组 █), 下行写号"}),
                  read_of({"柱由左到右逐级升高 = 单调 (真因子, 不是过拟合)", "两端差得越大越好 (强度够, 打得赢成本)"}), "[最小 " + fmt("%+.3f", lo) + ", 最大 " + fmt("%+.3f", hi) + "]"})
        .lines({text::bars(v, v.size()), text::vbars(v)[1]})
        .plot(0);
  }
  if (!w->years.empty()) {
    p.h4("分年").bullets({how_of({"最佳权重; 每年一字 (" + std::to_string(w->years.front().year) + " → " + std::to_string(w->years.back().year) + ")", "上行柱高 ∝ |值|, 下行写号, 标题后接 [最小, 最大]",
                                  "· = 该年算不出 (中位 mono: 该年没有收尾的滚动窗, 如评估期首年只有几周)"}),
                          read_of({"少数年份撑起 = 参数多半是挑出来的", "近年明显衰减 = 信号在失效", "某年换手突高 = 那段信号不稳"})});
    const auto block = [&](const std::string &name, double Year::*f, std::string (*fm)(double), const char *unit) {
      std::vector<double> v;
      for (const Year &y : w->years)
        v.push_back(y.*f);
      const auto [lo, hi] = text::range(v);
      std::vector<std::string> ls{name + " [" + fm(lo) + ", " + fm(hi) + unit + "]"};
      for (std::string &s : text::vbars(v))
        ls.push_back(std::move(s));
      p.lines(std::move(ls));
    };
    block("中位 mono", &Year::score, text::r3, "");
    block("rIC", &Year::ric, [](double x) { return fmt("%+.4f", x); }, "");
    block("年换手", &Year::turn, [](double x) { return fmt("%.0f", x); }, " 倍");
  }
  return p;
}

void TrialRes::redo() {
  const Verdict v = st.res.verdict;
  const Weight *w = shown();
  mode = v == Verdict::Null ? Mode::EvalNoWeights : w ? Mode::EvalWeights
                                                      : Mode::EvalFail;
  ok = mode != Mode::EvalFail;
  pg = page();
  title = st.cand.name + " " + st.cand.name_cn + " · " + brief_of(st.res);
  fx = {.staged = st.file, .verdict = v};
  keys.clear();
  const std::string cn = def(*mode).cn;
  if (v == Verdict::Null) {
    gist = cn + ": 没有一个参数点算得出滚动窗";
    return;
  }
  if (!w) {
    gist = cn + ": " + short_why(!st.res.error.empty() ? st.res.error : v == Verdict::Weights ? std::string("统计不在当前评估期上")
                                                                                              : std::string(def(v).cn));
    return;
  }
  const bool pass = gate_miss(gate, st.res).empty();
  const double mean = st.res.sweep && !st.res.sweep->slots.empty() ? st.res.sweep->mean(&Perf::score) : NAN;
  gist = cn + (pass ? ", 达门槛" : ", 未达门槛");
  keys = {"最佳 `" + w->expr + "` · 中位 mono " + text::r3(w->score) + (std::isfinite(mean) ? " (" + std::to_string(st.res.sweep->pts.size()) + " 点平均 " + text::r3(mean) + ")" : std::string()) +
          " · " + gate_cmp(gate, st.res) + " · 每期净多空 " + text::bp2(w->net) + "bp · 年换手 " + fmt("%.0f", w->turn) + " 倍"};
}

bool TrialRes::abort() {
  st.file.clear();
  st.res = unstaged(st.cand, "研究员取消了这次调参");
  return true;
}

json TrialRes::save() const { return {{"cand", st.cand}, {"file", st.file}, {"error", st.res.error}}; }

namespace {
std::shared_ptr<TrialRes> fresh(Seat &s) {
  auto k = std::make_shared<TrialRes>();
  k->ctx = s.desk.ctx(), k->gate = s.gate;
  return k;
}
} // namespace

ResPtr TrialRes::load(const Call &, const json &j, Seat &s) {
  auto k = fresh(s);
  j.at("cand").get_to(k->st.cand);
  j.at("file").get_to(k->st.file);
  const std::vector<Result> &rs = s.desk.results();
  const auto it = k->st.ok() ? std::ranges::find(rs, k->st.file, &Result::file) : rs.end();
  k->st.res = it != rs.end() ? *it
              : k->st.ok()   ? Result{.error = "候选文件已不在", .verdict = Verdict::Pending}
                             : Result{.error = j.at("error").get<std::string>(), .verdict = Verdict::Unstaged};
  return k;
}

Prep run_eval_factor(const Call &c, Seat &s) {
  auto r = fresh(s);
  r->st = s.desk.stage({c.str("name"), c.str("name_cn"), c.str("expr"), c.str("note")});
  if (!r->st.ok())
    return {std::move(r), {}};
  LabTask task = [fsc = s.desk.factor_scope(s.gpu), file = r->st.file](Bay &bay) { return run_eval(fsc, file, bay); };
  return {std::move(r), std::move(task)};
}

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
    c.note = "样例: 按 " + x + (w.empty() ? "" : " 的 " + std::string(w)) + " 截面高低排序";
    if (p.desk.vet(c).empty())
      break;
  }
  return c;
}

json args_of(const Cand &c) { return {{"name", c.name}, {"name_cn", c.name_cn}, {"expr", c.expr}, {"note", c.note}}; }

} // namespace

template <>
Draw sample<Mode::EvalWeights>(Feed &p) { return {.tool = Tool::EvalFactor, .args = args_of(template_of(p))}; }

// 无权重只由真数据落出: 取材同有权重的 (本作用域算不出滚动窗时才落到这里, 否则输出样例记 "造不出")
template <>
Draw sample<Mode::EvalNoWeights>(Feed &p) { return sample<Mode::EvalWeights>(p); }

// 与已试候选同式: 取最好的一个候选的模板, 换一个截面根 (CsRank ⇄ CsNormRank ⇄ CsZ); 没有候选 = 名字不合 (英文名只收 [A-Za-z0-9_])
template <>
Draw sample<Mode::EvalFail>(Feed &p) {
  Cand c = template_of(p);
  if (const Result *b = p.best()) {
    std::string e = b->tmpl;
    const size_t r = fx::body_at(e);
    for (const auto &[a, z] : {std::pair{"CsRank(", "CsNormRank("}, std::pair{"CsNormRank(", "CsZ("}, std::pair{"CsZ(", "CsRank("}})
      if (std::string_view(e).substr(r).starts_with(a)) {
        e = e.substr(0, r) + z + e.substr(r + std::string_view(a).size());
        break;
      }
    c.name += "_twin", c.expr = e, c.note = b->note;
  } else {
    c.name += "-twin";
  }
  return {.tool = Tool::EvalFactor, .args = args_of(c)};
}

} // namespace agent::app
