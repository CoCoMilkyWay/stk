// Result — 见头文件
#include "agent/app/Result.hpp"
#include "agent/app/Text.hpp"

#include "factor/Expr.hpp" // negated
#include "factor/stat/Book.hpp"
#include "factor/stat/Roll.hpp" // kTargetName

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <utility>

namespace agent::app {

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

std::string fills_of(const std::string &tmpl_canon, const std::string &expr_canon) {
  const std::string whole = "`" + expr_canon + "`";
  const std::string tmpl = factor::expr::expand_text(tmpl_canon), expr = factor::expr::expand_text(expr_canon); // 复用的各处展开, 参数逐处对齐
  std::string s;
  std::vector<std::string> named;                        // 键:名 的同一个搜索维只写一次
  size_t i = 0, j = factor::expr::negated(expr) ? 1 : 0; // 方向记号不计 (模板不带方向)
  while (i < tmpl.size() && j < expr.size()) {
    if (tmpl[i] == expr[j]) {
      ++i, ++j;
      continue;
    }
    const size_t e = expr.find_first_of(",)", j + 1 < expr.size() && expr[j + 1] == '[' ? expr.find(']', j) : j);
    const size_t n = tmpl[i] == ':' ? tmpl.find_first_of(",)", i) : i;
    if (expr[j] != '=' || n == std::string::npos || (tmpl[n] != ',' && tmpl[n] != ')') || e == std::string::npos)
      return whole;
    size_t k = i;
    while (k > 0 && std::isalnum(static_cast<unsigned char>(tmpl[k - 1])))
      --k;
    if (n != i) { // 键:名 → "d:fast=20"
      std::string f = tmpl.substr(k, n - k) + expr.substr(j, e - j);
      if (!std::ranges::contains(named, f))
        s += (s.empty() ? "" : ", ") + f, named.push_back(std::move(f));
      i = n, j = e;
      continue;
    }
    size_t p = k;
    for (int depth = 0; p > 0; --p)
      if (tmpl[p - 1] == ')')
        ++depth;
      else if (tmpl[p - 1] == '(' && depth-- == 0)
        break;
    size_t q = p > 0 ? p - 1 : 0;
    while (q > 0 && std::isalnum(static_cast<unsigned char>(tmpl[q - 1])))
      --q;
    s += (s.empty() ? "" : ", ") + tmpl.substr(q, p > 0 ? p - 1 - q : 0) + "." + tmpl.substr(k, i - k) + expr.substr(j, e - j);
    j = e;
  }
  if (i != tmpl.size() || j != expr.size())
    return whole;
  return s.empty() ? "(即模板)" : s;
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
    s += "- 权重 " + fills_of(r.tmpl, w.expr) + (factor::expr::negated(w.expr) == neg ? "" : std::string(" (符号 ") + sign_cn(w) + ")") + ": " + weight_line(w) + "\n";
  return s;
}

const Weight *gate_weight(const Gate &g, const Result &r) {
  const auto it = std::ranges::find_if(r.ws, [&](const Weight &w) { return g.pass(w); });
  return it != r.ws.end() ? &*it : r.best();
}

Perf Perf::of(double score, const factor::stat::HoldStat &h, const rule::TurnFlow &f, rule::AmountId amount, const rule::Fee &fee) {
  namespace st = factor::stat;
  const st::Pnl p = st::pnl(h, st::ls_period(h), f, amount, fee);
  return {.score = score,
          .ric = h.ric.mean,
          .mono = h.mono,
          .lng = st::end_period(h, st::kTop),
          .sht = -st::end_period(h, st::kBot),
          .gross = p.gross,
          .net = p.net(),
          .cost = p.cost,
          .buy = p.buy,
          .sell = p.sell,
          .turn = p.turn()};
}

void Perf::flip() {
  score = -score, ric = -ric, mono = -mono;
  std::swap(lng, sht);
  lng = -lng, sht = -sht;
  gross = -gross, net = gross - cost;
}

double Sweep::mean(double Perf::*f) const {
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

} // namespace agent::app
