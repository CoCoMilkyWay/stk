// Result — 见头文件
#include "gui/task_agent/Result.hpp"
#include "gui/task_agent/Text.hpp"

#include "factor/Stat/Book.hpp"
#include "factor/Stat/Roll.hpp" // kTargetName

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <utility>

namespace GUI::Agent {

namespace {
const char *sign_cn(int sign) { return sign < 0 ? "负" : "正"; } // 权重符号: 负 = 因子已整体取反
} // namespace

const Weight *Result::best() const {
  const auto it = std::find_if(ws.begin(), ws.end(), [](const Weight &w) { return w.has && std::isfinite(w.score); });
  return it != ws.end() ? &*it : ws.empty() || !ws.front().has ? nullptr
                                                               : &ws.front();
}

std::string Text(const Weight &w) {
  if (!w.has)
    return "无该持有期统计";
  char b[192];
  std::snprintf(b, sizeof(b), "中位 %s %.4f · 全期 mono %.3f · 每期毛多空 %+.2fbp · 每期净多空 %+.2fbp · 年换手 %.0f 倍", factor::stat::kTargetName, w.score, w.mono,
                w.gross * 1e4, w.net * 1e4, w.turn);
  return b;
}

std::string Formula(const Weight &w) { return (w.sign < 0 ? "-" : "") + w.expr; }

std::string Fills(const std::string &tmpl, const std::string &expr) {
  const std::string whole = "`" + expr + "`";
  std::string s;
  std::vector<std::string> named; // 键:名 的同一个搜索维只写一次
  size_t i = 0, j = 0;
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

std::string SignLine(const Result &r) {
  const Weight *w = r.best();
  return w ? std::string("符号: ") + sign_cn(w->sign) : std::string();
}

std::string Brief(const Result &r) {
  switch (r.verdict) {
  case Verdict::Unstaged:
  case Verdict::Broken:
    return std::string(def(r.verdict).cn) + ": " + r.error;
  case Verdict::Weights:
    return std::to_string(r.ws.size()) + " 个权重, 最佳 " + Text(*r.best());
  case Verdict::Null:
  case Verdict::Pending:
    return def(r.verdict).cn;
  }
  return {};
}

std::string Detail(const Result &r) {
  if (!r.visible && r.verdict != Verdict::Unstaged && r.verdict != Verdict::Broken)
    return "- 统计不在当前评估期上 (不可比), 不作数\n";
  switch (r.verdict) {
  case Verdict::Unstaged:
  case Verdict::Broken:
    return "- " + std::string(def(r.verdict).cn) + ": " + r.error + "\n";
  case Verdict::Weights: {
    const int sign = r.best()->sign;
    std::string s = "- " + SignLine(r) + "\n";
    for (const Weight &w : r.ws)
      s += "- 权重 " + Fills(r.tmpl, w.expr) + (w.sign == sign ? "" : std::string(" (符号 ") + sign_cn(w.sign) + ")") + ": " + Text(w) + "\n";
    return s;
  }
  case Verdict::Null:
    return "- Search 无权重 (没有一个参数点算得出该持有期的滚动窗)\n";
  case Verdict::Pending:
    return "- " + std::string(def(r.verdict).cn) + "\n";
  }
  return {};
}

const Weight *GateWeight(const Gate &g, const Result &r) {
  const auto it = std::ranges::find_if(r.ws, [&](const Weight &w) { return g.pass(w); });
  return it != r.ws.end() ? &*it : r.best();
}

Perf Perf::of(double score, const factor::stat::HoldStat &h, const factor::stat::Ends &c, AmtId amt, const Fee &fee) {
  namespace fs = factor::stat;
  Perf x{.score = score, .ric = h.ric.mean, .mono = h.mono};
  x.lng = fs::end_period(h, fs::kTop), x.sht = -fs::end_period(h, fs::kBot);
  x.gross = fs::ls_period(h), x.net = fs::net_ls_period(h, c, amt, fee), x.cost = x.gross - x.net;
  x.turn = fs::turn_annual(h, c);
  const auto vol = [&](Side s) { return fs::per_period(h, 0.5 * (c.e[fs::kTop].vol(s) + c.e[fs::kBot].vol(s))); };
  x.buy = vol(kBuy), x.sell = vol(kSell);
  return x;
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

std::string GateCmp(const Gate &g, const Result &r) {
  const Weight *w = GateWeight(g, r);
  if (!w)
    return "本持有期无权重";
  return std::string(kGateName) + " " + text::r3(w->mono) + (w->mono >= g.min ? " ≥ " : " < ") + "门槛 " + text::num(g.min) + " · 年换手 " + text::fmt("%.0f", w->turn) + " 倍" +
         (w->turn < g.turn ? " < " : " ≥ ") + "上限 " + text::num(g.turn);
}

std::string GateMiss(const Gate &g, const Result &r) {
  if (r.verdict == Verdict::Broken)
    return std::string(def(r.verdict).cn) + ": " + r.error;
  const Weight *w = GateWeight(g, r);
  if (w && g.pass(*w))
    return {};
  return w ? "未达入库门槛: " + GateCmp(g, r) : "本持有期无权重";
}

} // namespace GUI::Agent
