// eval_factor — 调参: 核验落盘 (GUI) → Search + Run (Lab) → 入表封存 (GUI 收尾 Commit)
//   → 有权重: 评估张量 / 表达式 / 调参 (判优表: 最佳 vs 全部参数点平均 · 累计分层 · 分年两张正负柱) ⇄ 无权重 / 没做成: 一行原因 → 版式; 展示的图见 ui/eval_factor/EvalFactor.cpp
#include "gui/task_agent/tools/eval_factor/EvalFactor.hpp"
#include "gui/task_agent/Text.hpp"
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
#include <string_view>
#include <utility>
#include <vector>

namespace GUI::Agent {

using json = nlohmann::ordered_json;
using text::fmt;

namespace {

namespace fx = factor::expr;

// 搜出的不加窗点 (Fills 的 "<Op>.<键>=<值>" 项): 窗长 1 的 Sum / Mean / Max / Min / Wma / WMean / Quantile 与 k = 1 的 MeanEma 即输入本身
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

// 成本口径同候选权重 (Config 口径段; Search 没装该段 → 固定段)
Sweep sweep_of(const Engine::SearchResult &r, const Fee &fee, const CostSpec &cost) {
  Sweep s{.slots = r.slots};
  for (const misc::Ymd d : r.dates)
    s.dates.push_back(static_cast<int>(d));
  const AmtId amt = amt_in(r.lob, cost.amt) ? cost.amt : kAmtFixed;
  int sign = 0; // 写进的权重的符号 (cands 按 score 降序, 首个有窗的即权重)
  for (const Engine::SearchCand &c : r.cands) {
    if (!c.roll.ok())
      continue;
    if (!sign)
      sign = c.sign;
    Point p{.v = c.v, .score = c.roll.med, .mono = c.stat.mono, .ric = c.stat.ric.mean, .line = c.line};
    FillMoney(p, c.stat, c.turn, amt, fee);
    if (c.sign != sign) { // 按权重方向读: 两端互换 (毛多 ⇄ −毛空), 成本与换手不变
      p.score = -p.score, p.mono = -p.mono, p.ric = -p.ric;
      const double l = p.lng;
      p.lng = -p.sht, p.sht = -l;
      p.gross = -p.gross, p.net = p.gross - p.cost;
      for (float &x : p.line)
        x = -x;
    }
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

// GUI 线程收尾: 候选目录按这趟的结局重扫, 入表封存 (做成与否随结局, 收尾时 redo 定)
Commit absorb(bool ok, std::string err, Sweep sweep, std::vector<DayTrace> days) {
  return [ok, err = std::move(err), sweep = std::move(sweep), days = std::move(days)](ResPtr &o, Desk &desk) mutable {
    assert(o);
    TrialRes &r = static_cast<TrialRes &>(*o);
    r.st.res = desk.absorb(r.st.file, ok, err, std::move(sweep), std::move(days));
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
    rc = Engine::SearchFactor(fsc, bay.flow, rows.front(), bay.env.ctx->hold, /*fresh=*/true, sres);
  if (bay.cancelled())
    return {};
  if (rc != Engine::Rc::Ok)
    return absorb(false, rc == Engine::Rc::Stale ? Engine::kStaleMsg : sres.why.empty() ? "Search 中止"
                                                                                        : sres.why,
                  {}, {});
  Sweep sweep = sweep_of(sres, bay.env.fee, fsc.cost);
  if (sres.n_weights == 0)
    return absorb(true, {}, std::move(sweep), {});
  bay.step(LabStep::Run);
  rows.clear();
  Engine::ScanFactorFile(fsc.dir, file, *fsc.ft, rows);
  Engine::DayLines dl{.hold = bay.env.ctx->hold};
  rc = Engine::Rc::Cancel;
  if (Engine::Lease l(bay.flow); l)
    rc = Engine::RunFactor(fsc, bay.flow, rows, {}, &dl);
  if (bay.cancelled())
    return {};
  if (rc != Engine::Rc::Ok)
    return absorb(false, rc == Engine::Rc::Stale ? Engine::kStaleMsg : "Run 中止", std::move(sweep), {});
  return absorb(true, {}, std::move(sweep), days_of(rows, dl));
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
  const std::string d0 = r.daily && !r.daily->dates.empty() ? misc::dash(r.daily->dates.front()) : "", d1 = r.daily && !r.daily->dates.empty() ? misc::dash(r.daily->dates.back()) : "";
  p.tensor("评估张量", {{"日", static_cast<double>(nd), (d0.empty() ? std::string() : d0 + " ~ " + d1 + "; ") + "评估期全段"},
                        {"行", static_cast<double>(cx.seg), RowsOf(cx.level, cx.seg, cx.open) + "; 持有期 " + HoldWhere(cx.hold, cx.seg)},
                        {"只", static_cast<double>(cx.codes.size()), "进过池的资产; 每行在池 ≈ " + text::thou(w->inpool)}});
  p.h3("表达式").bullets({"因子 `" + st.cand.name + "` → `" + Formula(*w) + "` (最佳权重" + (w->sign < 0 ? "; 已整体取反: 根的输入越低越做多, 以下各数都按此方向" : "; 按模板原样排序") + ")",
                          "思路: " + st.cand.note});
  // 判优: 最佳 vs 全部参数点平均
  static const Sweep kNoSweep;
  const Sweep &sw = r.sweep ? *r.sweep : kNoSweep;
  const size_t P = sw.pts.size();
  const std::string fills = Fills(st.cand.expr, w->expr);
  const bool swept = !sw.slots.empty();
  const std::string gate_line = (GateMiss(gate, r).empty() ? "达入库门槛: " : "未达入库门槛: ") + GateCmp(gate, r);
  const bool has_w = std::ranges::any_of(sw.slots, [](const std::string &s) { return s.find(".w") != std::string::npos; });
  const std::string c = fmt("%.2gbp", (fee.commission + fee.transfer) * 1e4), im = fmt("%.1fbp", fee.impact * 1e4), sp = fmt("%.0fbp", fee.stamp * 1e4);
  std::vector<Item> how{"每期 = 一行建的那批仓从开仓到平仓, 不年化; 超额 = 减同一行的池内均值; 换手是多空两端的均值",
                        "成本 = 买 × (固定冲击 " + im + " + 佣金 " + c + ") + 卖 × (固定冲击 " + im + " + 佣金 " + c + " + 印花税 " + sp + ")"};
  if (swept)
    how.emplace_back("平均列 = Search 全部算出滚动窗的参数点各自的值按最佳的方向读后取均值 (Search 只正向评一趟, 取反由正向改读, 组边界上至多差一个秩位: 与最佳列 (按方向精确重评) 同一点可差千分位)");
  std::vector<Item> read{"最佳远高于平均 = 孤峰, 多半是挑出来的; 两列相近 = 对参数不敏感"};
  if (has_w)
    read.emplace_back("本模板有裸 w: w 的区间含正负两号, 平均混进了方向相反的组合, 偏低是常态, 不据它判孤峰");
  std::vector<Item> head{How(std::move(how))};
  if (swept)
    head.push_back(Read(std::move(read)));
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
  row("rIC (评估期均值)", text::r4(w->ric), w->ric, text::r4(sw.mean(&Point::ric)), sw.mean(&Point::ric));
  row("全期 mono (门槛用)", text::r3(w->mono), w->mono, text::r3(sw.mean(&Point::mono)), sw.mean(&Point::mono));
  row("中位 mono (打分用)", text::r3(w->score), w->score, text::r3(sw.mean(&Point::score)), sw.mean(&Point::score));
  const auto bps = [&](const char *name, double Weight::*fw, double Point::*fp) {
    const double b = (*w).*fw, a = sw.mean(fp);
    row(name, text::bp2(b) + "bp", b, text::bp2(a) + "bp", a);
  };
  bps("每期毛多 (G20 超额)", &Weight::lng, &Point::lng);
  bps("每期毛空 (G1 跑输, 正 = 跑输)", &Weight::sht, &Point::sht);
  bps("每期毛多空 (两者之半)", &Weight::gross, &Point::gross);
  row("每期成本", text::ubp2(w->cost) + "bp", NAN, text::ubp2(sw.mean(&Point::cost)) + "bp", NAN);
  bps("每期净多空 (毛多空 − 成本)", &Weight::net, &Point::net);
  row("每期换手 买 / 卖 (占一批资金)", text::pct(w->buy) + " / " + text::pct(w->sell), NAN, text::pct(sw.mean(&Point::buy)) + " / " + text::pct(sw.mean(&Point::sell)), NAN);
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
        .bullets({How({"最佳权重, G1 → G20 各组超额在评估期上的对数累计", "每组一字, 上行柱高 ∝ 值 − 最小 (最低组 ▁, 最高组 █), 下行写号"}),
                  Read({"柱由左到右逐级升高 = 单调 (真因子, 不是过拟合)", "两端差得越大越好 (强度够, 打得赢成本)"}), "[最小 " + fmt("%+.3f", lo) + ", 最大 " + fmt("%+.3f", hi) + "]"})
        .lines({text::bars(v, v.size()), text::vbars(v)[1]})
        .plot(0);
  }
  if (!w->years.empty()) {
    p.h4("分年").bullets({How({"最佳权重; 每年一字 (" + std::to_string(w->years.front().year) + " → " + std::to_string(w->years.back().year) + ")", "上行柱高 ∝ |值|, 下行写号, 标题后接 [最小, 最大]",
                               "· = 该年算不出 (中位 mono: 该年没有收尾的滚动窗, 如评估期首年只有几周)"}),
                          Read({"少数年份撑起 = 参数多半是挑出来的", "近年明显衰减 = 信号在失效", "某年换手突高 = 那段信号不稳"})});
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
  ok = def(v).ok;
  pg = page();
  verdict = std::string(def(v).out) + (v == Verdict::Weights && !w ? " (不在当前评估期上)" : "");
  title = st.cand.name + " " + st.cand.name_cn + " · " + Brief(st.res);
  fx = {.staged = st.file, .verdict = v};
  keys.clear();
  if (v == Verdict::Null) {
    gist = verdict + ": 没有一个参数点算得出滚动窗";
    return;
  }
  if (!w) {
    gist = verdict + ": " + short_why(st.res.error.empty() ? std::string(def(st.res.verdict).cn) : st.res.error);
    return;
  }
  const bool pass = GateMiss(gate, st.res).empty();
  const double avg = st.res.sweep && !st.res.sweep->slots.empty() ? st.res.sweep->mean(&Point::score) : NAN;
  gist = verdict + (pass ? ", 达门槛" : ", 未达门槛");
  keys = {"最佳 `" + Formula(*w) + "` · 中位 mono " + text::r3(w->score) + (std::isfinite(avg) ? " (" + std::to_string(st.res.sweep->pts.size()) + " 点平均 " + text::r3(avg) + ")" : std::string()) +
          " · " + GateCmp(gate, st.res) + " · 每期净多空 " + text::bp2(w->net) + "bp · 年换手 " + fmt("%.0f", w->turn) + " 倍"};
}

bool TrialRes::abort() {
  st.file.clear();
  st.res = Unstaged(st.cand, "研究员取消了这次调参");
  return true;
}

json TrialRes::save() const { return {{"cand", st.cand}, {"file", st.file}, {"error", st.res.error}}; }

namespace {
std::shared_ptr<TrialRes> fresh(Seat &s) {
  auto k = std::make_shared<TrialRes>();
  k->ctx = s.desk.ctx(), k->gate = s.gate, k->fee = s.desk.fee();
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

Prep EvalFactor(const Call &c, Seat &s) {
  auto r = fresh(s);
  r->st = s.desk.stage({c.str("name"), c.str("name_cn"), c.str("expr"), c.str("note")});
  if (!r->st.ok())
    return {std::move(r), {}};
  const Engine::FactorScope fsc = s.desk.factor_scope(s.gpu);
  const std::string file = r->st.file;
  if (s.hollow) { // 不跑 Search, 按 "没有一个点算得出滚动窗" 收尾
    assert(s.desk.test() && "跳过 Search 的后门只在测试目录 (输出样例)");
    return {std::move(r), [](Bay &) -> Commit {
              return [](ResPtr &o, Desk &desk) {
                TrialRes &t = static_cast<TrialRes &>(*o);
                t.st.res = desk.absorb(t.st.file, true, {}, {}, {});
                t.st.res.verdict = Verdict::Null;
              };
            }};
  }
  return {std::move(r), [fsc, file](Bay &bay) { return run_eval(fsc, file, bay); }};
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

// 与已试候选同式: 取最好的一个候选的模板, 换一个截面根 (CsRank ⇄ CsNormRank ⇄ CsZ); 没有候选 = 名字不合 (英文名只收 [A-Za-z0-9_])
Draw SampleEvalFail(Feed &p) {
  Cand c = template_of(p);
  if (const Result *b = p.best()) {
    std::string e = b->tmpl;
    for (const auto &[a, z] : {std::pair{"CsRank(", "CsNormRank("}, std::pair{"CsNormRank(", "CsZ("}, std::pair{"CsZ(", "CsRank("}})
      if (e.starts_with(a)) {
        e = z + e.substr(std::string_view(a).size());
        break;
      }
    c.name += "_twin", c.expr = e, c.note = "相对 " + b->name + " 只换截面根";
  } else {
    c.name += "-twin";
  }
  return {.tool = Tool::EvalFactor, .args = args_of(c)};
}

} // namespace GUI::Agent
