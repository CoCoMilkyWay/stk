#include "agent/engine/lab/Result.hpp"
#include "agent/engine/base/Text.hpp"

#include "lib/factor/expr/Expr.hpp" // negated
#include "lib/factor/stat/model/Pnl.hpp"
#include "lib/factor/stat/model/Roll.hpp" // kTargetName

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <utility>

namespace agent {

namespace {

const char *sign_cn(const Weight &w) { return factor::expr::negated(w.expr) ? "负" : "正"; } // 权重符号: 负 = 因子已整体取反 (具体式前导 '-')

// 一个权重的统计一行
std::string weight_line(const Weight &w) {
  if (!w.has)
    return "无该持有期统计";
  char b[192];
  std::snprintf(b, sizeof(b), "中位 %s %.4f · 全期 mono %.3f · 每期毛多空 %+.2fbp · 每期净多空 %+.2fbp · 年换手 %.0f 倍", factor::stat::kTargetName, w.score, w.mono,
                w.gross * 1e4, w.net * 1e4, w.turn);
  return b;
}

} // namespace

const Weight *Result::best() const {
  const auto it = std::find_if(ws.begin(), ws.end(), [](const Weight &w) { return w.has && std::isfinite(w.score); });
  return it != ws.end() ? &*it : ws.empty() || !ws.front().has ? nullptr
                                                               : &ws.front();
}

void Weight::bind(const factor::expr::Expr &base, const factor::expr::Expr &value, rule::HoldId hold) {
  namespace fx = factor::expr;
  static constexpr std::string_view windows[] = {"TsSumRoll", "TsMeanRoll", "TsMaxRoll", "TsMinRoll", "TsWmaRoll", "TsWMeanRoll", "TsQuantileRoll"};
  std::vector<int> to;
  [[maybe_unused]] const bool ok = fx::instance_of(base, value, &to, &hold);
  assert(ok && fills.empty() && idle.empty());
  std::vector<std::string> named;
  for (size_t i = 0; i < base.nodes.size(); ++i) {
    const fx::Node &n = base.nodes[i];
    if (!n.free)
      continue;
    const auto &p = value.nodes[to[i]].p;
    const std::string op = fx::kOps[n.op].name;
    const auto add = [&](std::string key, std::string val) {
      const int k = fx::tag_index(key);
      if (k >= 0 && !n.tag[k].empty()) {
        key += ":" + n.tag[k];
        if (std::ranges::contains(named, key))
          return;
        named.push_back(key);
      } else
        key = op + "." + key;
      fills += (fills.empty() ? "" : ", ") + key + "=" + val;
    };
    if (n.free & fx::kFreeD) {
      add("d", std::to_string(p.d));
      if (p.d == 1 && std::ranges::contains(windows, op))
        idle.push_back(op + ".d=1");
    }
    if (n.free & fx::kFreeK) {
      add("k", fx::k_text(p.k));
      if (p.k == 1 && op == "TsMeanEma")
        idle.push_back(op + ".k=1");
    }
    if (n.free & fx::kFreeK2)
      add("k2", fx::k_text(p.k2));
    if (n.free & fx::kFreeH)
      add("h", std::string(hold_token(p.h)));
    if (n.free & fx::kFreeW) {
      std::string w = "[";
      for (int a = 0; a < n.n_args; ++a)
        w += (a ? ", " : "") + fx::k_text(p.w[a]);
      add("w", w + "]");
    }
  }
  if (fills.empty())
    fills = "(即模板)";
}

std::string sign_line(const Result &r) {
  const Weight *w = r.best();
  return w ? std::string("符号: ") + sign_cn(*w) : std::string();
}

std::string brief_of(const Result &r) {
  if (r.verdict == Verdict::Weights)
    return std::to_string(r.ws.size()) + " 个权重, 最佳 " + weight_line(*r.best());
  return std::string(def(r.verdict).cn) + (r.error.empty() ? "" : ": " + r.error);
}

std::string detail_of(const Result &r) {
  if (!r.visible && r.verdict != Verdict::Unstaged && r.verdict != Verdict::Broken)
    return "- 统计不在当前评估期上 (不可比), 不作数\n";
  if (r.verdict == Verdict::Null)
    return "- Search 无权重 (没有一个参数点算得出该持有期的滚动窗)\n";
  if (r.verdict != Verdict::Weights)
    return "- " + brief_of(r) + "\n";
  const bool neg = factor::expr::negated(r.best()->expr);
  std::string s = "- " + sign_line(r) + "\n";
  for (const Weight &w : r.ws)
    s += "- 权重 " + w.fills + (factor::expr::negated(w.expr) == neg ? "" : std::string(" (符号 ") + sign_cn(w) + ")") + ": " + weight_line(w) + "\n";
  return s;
}

const Weight *gate_weight(const Gate &g, const Result &r) {
  const auto it = std::ranges::find_if(r.ws, [&](const Weight &w) { return g.pass(w); });
  return it != r.ws.end() ? &*it : r.best();
}

Gross Gross::of(double score, const factor::stat::HoldStat &h) {
  namespace st = factor::stat;
  return {.score = score, .ric = h.ric.mean, .mono = h.mono, .lng = st::end_period(h, st::kTop), .sht = -st::end_period(h, st::kBot), .gross = st::ls_period(h)};
}

void Gross::flip() {
  score = -score, ric = -ric, mono = -mono;
  std::swap(lng, sht);
  lng = -lng, sht = -sht;
  gross = -gross;
}

Perf Perf::of(double score, const factor::stat::HoldStat &h, const factor::stat::Pnl &p) {
  return {Gross::of(score, h), p.net(), p.cost, p.buy, p.sell, p.turn()};
}

double Sweep::mean(double Gross::*f) const {
  double s = 0.0;
  for (const Point &p : pts)
    s += p.*f;
  return pts.empty() ? NAN : s / static_cast<double>(pts.size());
}

std::string gate_cmp(const Gate &g, const Result &r) {
  const Weight *w = gate_weight(g, r);
  if (!w)
    return "本持有期无权重";
  return std::string(kGateName) + " " + text::r3(w->mono) + (w->mono >= g.min ? " ≥ " : " < ") + "门槛 " + text::num(g.min) + " · 年换手 " + text::fmt("%.0f", w->turn) + " 倍" +
         (w->turn < g.turn ? " < " : " ≥ ") + "上限 " + text::num(g.turn);
}

std::string gate_miss(const Gate &g, const Result &r) {
  if (r.verdict == Verdict::Broken)
    return std::string(def(r.verdict).cn) + ": " + r.error;
  const Weight *w = gate_weight(g, r);
  if (w && g.pass(*w))
    return {};
  return w ? "未达入库门槛: " + gate_cmp(g, r) : "本持有期无权重";
}

} // namespace agent
