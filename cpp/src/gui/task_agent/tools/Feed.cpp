// Feed — 见头文件
#include "gui/task_agent/tools/Feed.hpp"
#include "gui/task_agent/tools/All.hpp"

#include "factor/Expr.hpp"
#include "misc/date.hpp"

#include <algorithm>
#include <cassert>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {

constexpr double kSpotSeen = 0.7; // 工作台有 view_trades 明细时取它的段的概率

// 叶名 档.层.列 的层段是 grid
bool on_grid(const std::string &code, const std::string &grid) {
  const size_t p = code.find('.');
  return p != std::string::npos && code.compare(p + 1, grid.size() + 1, grid + ".") == 0;
}

} // namespace

int Feed::below(int n) {
  assert(n > 0);
  return std::uniform_int_distribution<int>(0, n - 1)(rng);
}
bool Feed::coin(double p) { return std::uniform_real_distribution<double>(0.0, 1.0)(rng) < p; }

std::string Feed::pick(Tool t, std::string_view key) {
  const ArgDef &a = ArgOf(t, key);
  assert(!a.choices.empty() && "须是带可选集的参数");
  const int e = a.empty_ok(), i = below(static_cast<int>(a.choices.size()) + e) - e;
  return i < 0 ? std::string() : std::string(a.choices[static_cast<size_t>(i)]);
}

std::string Feed::leaf() { return ctx.leaves.empty() ? std::string("bar.1d.close") : one(ctx.leaves).code; }

std::vector<std::string> Feed::leaves(int n) {
  std::vector<std::string> v;
  for (const Leaf &l : ctx.leaves)
    v.push_back(l.code);
  std::shuffle(v.begin(), v.end(), rng);
  v.resize(std::min(v.size(), static_cast<size_t>(n)));
  return v;
}

std::vector<std::string> Feed::grid() {
  std::vector<std::string> v;
  for (const Leaf &l : ctx.leaves)
    if (on_grid(l.code, ctx.grid))
      v.push_back(l.code);
  return v;
}

std::string Feed::factor() {
  namespace fx = factor::expr;
  std::vector<const Result *> ok;
  for (const Result &r : tried)
    if (r.visible && r.best())
      ok.push_back(&r);
  if (!ok.empty() && coin(0.8))
    return one(ok)->name;
  std::vector<std::string> roots, xs = grid();
  for (const Op &o : ctx.ops)
    if (const int i = fx::op_index(o.name); fx::cs_root(i) || i == fx::kTsRoot)
      roots.push_back(o.name);
  std::shuffle(xs.begin(), xs.end(), rng);
  std::shuffle(roots.begin(), roots.end(), rng);
  for (const std::string &x : xs)
    for (const std::string &r : roots) {
      const std::string e = r + "(" + x + (fx::op_index(r) == fx::kTsRoot ? ", d=" + std::to_string(ctx.ts_root_d) : "") + ")";
      if (desk.vet_root(e).empty())
        return e;
    }
  return ok.empty() ? "CsRank(" + leaf() + ")" : one(ok)->name; // 本层叶套哪个根都过不了查验: 交出去由工具报原因
}

std::string Feed::day() { return ctx.days.empty() ? std::string() : misc::dash(one(ctx.days)); }

std::pair<std::string, std::string> Feed::span(int lo, int hi) {
  assert(lo >= 1 && lo <= hi);
  const int D = static_cast<int>(ctx.days.size());
  if (D == 0)
    return {};
  const int n = std::min(D, lo + below(hi - lo + 1)), d0 = below(D - n + 1);
  return {misc::dash(ctx.days[static_cast<size_t>(d0)]), misc::dash(ctx.days[static_cast<size_t>(d0 + n - 1)])};
}

json Feed::window(json j) {
  if (coin(0.3) && !ctx.days.empty()) {
    const auto [a, b] = span(20, 60);
    j["from"] = a, j["to"] = b;
  }
  return j;
}

std::string Feed::code() { return ctx.codes.empty() ? std::string("000001.SZ") : one(ctx.codes); }
std::string Feed::clock() {
  if (ctx.clock.size() <= 1)
    return {};
  return ctx.clock[static_cast<size_t>(ctx.open + below(static_cast<int>(ctx.clock.size()) - ctx.open))];
}

std::string Feed::tod(int cap, const std::string &around) {
  assert(cap >= 1);
  const int seg = static_cast<int>(ctx.clock.size()), lo = ctx.open;
  if (seg <= 1)
    return {};
  const int n = 1 + below(std::min(cap, seg - lo));
  int k0 = lo + below(seg - lo - n + 1);
  if (const auto it = std::find(ctx.clock.begin() + lo, ctx.clock.end(), around); it != ctx.clock.end())
    k0 = std::clamp(static_cast<int>(it - ctx.clock.begin()) - n / 2, lo, seg - n);
  return ctx.clock[static_cast<size_t>(k0)] + "-" + ctx.clock[static_cast<size_t>(k0 + n - 1)];
}

Spot Feed::spot(bool lob) {
  const size_t D = ctx.days.size(), N = ctx.codes.size();
  assert(ctx.traded.size() == D * N);
  const auto ok = [&](size_t d, size_t a) { return !lob || ctx.traded[d * N + a]; };
  std::vector<Spot> seen;
  for (const Step &sp : timeline)
    if (const TradesRes *t = sp.act ? As<Tool::ViewTrades>(*sp.act) : nullptr)
      for (const TradesRes::Seg &s : t->list) {
        const auto d = std::ranges::find(ctx.days, std::stoi(s.date.substr(0, 4) + s.date.substr(5, 2) + s.date.substr(8, 2)));
        const auto a = std::ranges::find(ctx.codes, s.code);
        if (d != ctx.days.end() && a != ctx.codes.end() && ok(static_cast<size_t>(d - ctx.days.begin()), static_cast<size_t>(a - ctx.codes.begin())))
          seen.push_back({s.code, s.date, ctx.clock.size() > 1 ? s.time.substr(0, 5) : std::string()});
      }
  if (!seen.empty() && coin(kSpotSeen))
    return one(seen);
  if (!lob)
    return {code(), day(), clock()};
  const size_t n = static_cast<size_t>(std::ranges::count(ctx.traded, 1));
  if (n == 0)
    return {code(), day(), clock()}; // 评估期里没有一天有逐笔: 交出去由 view_book 报原因
  size_t k = static_cast<size_t>(std::uniform_int_distribution<size_t>(0, n - 1)(rng));
  for (size_t i = 0;; ++i)
    if (ctx.traded[i] && k-- == 0)
      return {ctx.codes[i % N], misc::dash(ctx.days[i / N]), clock()};
}

std::vector<std::string> Feed::refs(int n) {
  std::vector<std::string> out;
  for (size_t i = timeline.size(); i-- > 0 && static_cast<int>(out.size()) < n;)
    if (const std::optional<Act> &a = timeline[i].act; a && a->span.ended() && a->out.ok)
      out.push_back(StepTag(static_cast<int>(i) + 1));
  return out;
}

namespace {
using SampleFn = json (*)(Feed &);
#define AGENT_TOOL_SAMPLE(T, id, cn, F, C, keep, R) &Sample##T,
constexpr Per<Tool, SampleFn> kSamples{{{AGENT_TOOLS(AGENT_TOOL_SAMPLE)}}};
#undef AGENT_TOOL_SAMPLE
} // namespace

json SampleArgs(Tool t, Feed &p) { return kSamples[t](p); }

} // namespace GUI::Agent
