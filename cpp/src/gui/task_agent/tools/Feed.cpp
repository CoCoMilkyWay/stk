// Feed — 见头文件
#include "gui/task_agent/tools/Feed.hpp"

#include "factor/Expr.hpp"
#include "misc/date.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>

namespace GUI::Agent {

using json = nlohmann::ordered_json;

namespace {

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

std::string Feed::coarse() {
  std::vector<std::string> v;
  for (const Leaf &l : ctx.leaves)
    if (ctx.grid != "1d" && on_grid(l.code, "1d"))
      v.push_back(l.code);
  return v.empty() ? std::string() : one(v);
}

std::string Feed::sub() {
  std::vector<std::string> xs = grid();
  const std::string x = xs.empty() ? leaf() : one(xs);
  std::vector<std::string> ws;
  for (const char *w : {"TsMeanRoll", "TsSumRoll", "TsStdRoll", "TsZRoll", "TsWmaRoll"})
    if (std::ranges::any_of(ctx.ops, [&](const Op &o) { return o.name == w; }))
      ws.push_back(w);
  if (ws.empty())
    return x;
  const std::string e = one(ws) + "(" + x + ", d=" + std::to_string(3 + below(18)) + ")";
  return desk.vet_root("CsRank(" + e + ")").empty() ? e : x;
}

const Result *Feed::best() {
  for (const Result &r : tried) // 已按 score 降序
    if (r.visible && r.best())
      return &r;
  return nullptr;
}

std::string Feed::factor() {
  namespace fx = factor::expr;
  if (const Result *r = best(); r && coin(0.8))
    return r->name;
  std::vector<std::string> roots, xs = grid();
  for (const Op &o : ctx.ops)
    if (fx::cs_root(fx::op_index(o.name)))
      roots.push_back(o.name);
  std::shuffle(xs.begin(), xs.end(), rng);
  std::shuffle(roots.begin(), roots.end(), rng);
  for (const std::string &x : xs)
    for (const std::string &r : roots) {
      const std::string e = r + "(" + x + ")";
      if (desk.vet_root(e).empty())
        return e;
    }
  return best() ? best()->name : "CsRank(" + leaf() + ")"; // 本层叶套哪个根都过不了查验: 交出去由工具报原因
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
  const size_t N = ctx.codes.size();
  assert(ctx.traded.size() == ctx.days.size() * N);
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

std::string Feed::weekend(const std::string &d) {
  using namespace std::chrono;
  const int v = std::stoi(d.substr(0, 4) + d.substr(5, 2) + d.substr(8, 2));
  sys_days t = year_month_day{year{v / 10000}, month{static_cast<unsigned>(v / 100 % 100)}, std::chrono::day{static_cast<unsigned>(v % 100)}};
  while (weekday{t} != Saturday)
    t += days{1};
  const year_month_day y{t};
  return misc::dash(static_cast<int>(y.year()) * 10000 + static_cast<int>(static_cast<unsigned>(y.month())) * 100 + static_cast<int>(static_cast<unsigned>(y.day())));
}

std::vector<std::string> Feed::refs(int n) {
  std::vector<std::string> out;
  for (size_t i = timeline.size(); i-- > 0 && static_cast<int>(out.size()) < n;)
    if (const std::optional<Act> &a = timeline[i].act; a && a->span.ended() && a->out.ok)
      out.push_back(StepTag(static_cast<int>(i) + 1));
  return out;
}

namespace {
using SampleFn = Draw (*)(Feed &);
// 无输入的调度单元 (本组说明)
template <Tool T>
Draw bare(Feed &) {
  return {.tool = T};
}
#define AGENT_SAMPLE_PTR_Normal(M, T) &Sample##M
#define AGENT_SAMPLE_PTR_Alt(M, T) &Sample##M
#define AGENT_SAMPLE_PTR_Help(M, T) &bare<Tool::T>
#define AGENT_SAMPLE_PTR_Fold(M, T) nullptr
#define AGENT_SAMPLE_PTR(M, B, T, id, cn, K, f, what, req, opt) AGENT_SAMPLE_PTR_##K(M, T),
constexpr Per<Mode, SampleFn> kSamples{{{AGENT_MODES(AGENT_SAMPLE_PTR)}}};
#undef AGENT_SAMPLE_PTR
} // namespace

bool Sampled(Mode m) { return kSamples[m] != nullptr; }

Draw SampleOf(Mode m, Feed &p) {
  assert(Sampled(m));
  Draw d = kSamples[m](p);
  assert(def(d.tool).box == def(m).box);
  return d;
}

Draw Drill::sample(Mode m) {
  Feed f(*this, rng);
  return SampleOf(m, f);
}

void Drill::run(Call c, const Gate &gate, bool gpu, bool hollow) {
  timeline.push_back({.act = Act{.call = std::move(c)}});
  Seat s = seat(gate, {}, gpu);
  s.hollow = hollow;
  open_act(s);
}

} // namespace GUI::Agent
