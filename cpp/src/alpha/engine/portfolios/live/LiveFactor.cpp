// LiveFactor — 因子契约头 (isfinite 入口 / 出口) 与 CPU 后端 / Stat 行核的消费者: CMake MATH_PRECISE 源.
#include "alpha/engine/portfolios/live/LiveFactor.hpp"
#include "features/engine/store/read/Load.hpp"

#include "alpha/engine/factors/evaluate/Forest.hpp"
#include "alpha/engine/factors/load/Input.hpp" // leaf_day / gate_day
#include "features/engine/compute/intraday/Bar.hpp"
#include "features/engine/schema/Feature.hpp"
#include "features/engine/store/file/Lib.hpp" // has_pool
#include "features/engine/store/read/Request.hpp"
#include "lib/factor/eval/Cpu.hpp"
#include "lib/factor/stat/book/Book.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>
#include <utility>

namespace alpha::portfolios {

using namespace factors;

namespace {

namespace st = factor::stat;

constexpr float kNoScore = std::numeric_limits<float>::quiet_NaN();

// 链日 i (临时整日 / 今天) = 日内特征库的内存张量 (与盘上日 DiskDay 同一日源契约): 源 si 读列表第 k 列 = 该层存储列 cs.io[k], 同轴; 承接日 = 前一链日
struct LiveDay {
  const features::intraday::Bar &bar;
  const features::store::ReadPlan &plan;
  size_t i;
  const features::FeatureFloat *row(size_t si, size_t k, size_t r, bool prev) const {
    const features::store::Source &s = plan.srcs[si];
    return bar.col(s.level, r, s.cs.io[k], prev ? i - 1 : i);
  }
  const uint32_t *ids(features::LibId) const { return nullptr; }
};

// 一层的读计划: 平面列 [0, 叶) 叶 / 叶 = ts_valid / 叶 + 1 = cs_valid (同回测 X 叶 + Y 门控), 都在池 Bar 库
features::store::ReadPlan plan_of(const features::Feature &feature, const FeatureTable &ft, const Forest &f, features::PoolId pool) {
  std::vector<features::ColRef> cols;
  for (const LeafId id : f.leaves)
    cols.push_back(ft.x.leaves[id].ref(pool));
  cols.push_back(ft.y.ts.ref(pool));
  cols.push_back(ft.y.cs.ref(pool));
  return features::store::read_plan(feature, factor_level(ft.lv).level, features::store::Rows::AsOf, /*carry=*/true, std::move(cols));
}

} // namespace

// 一层一张森林 (见头文件)
struct LivePool::Layer {
  size_t level, A, seg;
  size_t base; // 本层首根的池根号
  Roots roots;
  Forest f;
  features::store::ReadPlan plan;
  features::store::PlanAt at;
  size_t W;                  // 尾窗日数 (库日期轴 + 临时整日的末 W 日)
  std::vector<Leaf> x;       // [叶] [W · seg + done][A] (容量按 (W + 1) · seg 一次留足: 今日逐拍只接长, 不搬)
  std::vector<uint8_t> gate; // [W · seg + done][A]
  std::vector<uint8_t> has;  // gate_day 的成交位累计 (今日逐拍接续)
  std::vector<const factor::HostPlane *> in;
  factor::eval::cpu::HostPool hp;
  std::vector<factor::Arena> sc;
  size_t done = 0;  // 今日已装的本层行
  uint64_t replays; // 今日段装的是 intraday::Bar 哪一代重放

  Layer(const features::Feature &feature, const FeatureTable &ft, const features::intraday::Bar &bar, size_t base, Roots rs)
      : level(factor_level(ft.lv).level), A(bar.A()), seg(static_cast<size_t>(ft.seg)), base(base), roots(std::move(rs)), f(plant_forest(ft, roots.r, false)),
        plan(plan_of(feature, ft, f, bar.lib().pool())), at(plan),
        W(std::min(std::max<size_t>((static_cast<size_t>(roots.look(ft.seg)) + seg - 1) / seg, 1), bar.lib().dates.size() + bar.days().size() - 2)),
        x(f.leaves.size()), replays(bar.replays()) {
    for ([[maybe_unused]] const features::store::Source &s : plan.srcs)
      assert(s.lib == bar.lib().id && "实盘: 叶 / 门控须都在池 Bar 库");
    const size_t cap = (W + 1) * seg * A;
    gate.reserve(cap);
    for (Leaf &p : x) {
      p.v.reserve(cap), p.m.reserve(cap);
      in.push_back(&p);
    }
    rows(0);
    load_tail(bar);
  }

  // 平面定长到 W · seg + r 行 (今日行 [0, r)): 今日新的行随即由 fill 整行装满
  void rows(size_t r) {
    const size_t n = (W * seg + r) * A;
    for (Leaf &p : x)
      p.v.resize(n, 0.f), p.m.resize(n, 0);
    gate.resize(n, 0);
  }

  // 平面第 d 日的行 [t0, t1) ← 日源的视图函数 view (PlanAt::of: 盘上 DiskDay ⇄ 今日 LiveDay)
  template <class V>
  void fill(size_t d, size_t t0, size_t t1, const V &view) {
    const size_t off = d * seg * A, nf = x.size();
    leaf_day(view, t0, t1, A, std::span<Leaf>(x), off);
    gate_day(view, nf, nf + 1, t0, t1, A, has, gate.data() + off);
  }

  // 尾窗日 → 平面 [0, W): 盘上一日 disk_day (同回测块 read_days) ⇄ 临时整日 = 内存 intraday::Bar (链日)
  void load_tail(const features::intraday::Bar &bar) {
    const features::store::Lib &lib = bar.lib();
    features::store::Reader reader(lib);
    features::store::Readers rd;
    rd.rd[lib.id] = &reader;
    features::PerLib<size_t> sizes;
    sizes[lib.id] = A;
    features::store::IoSlot sl;
    sl.prepare(plan, sizes, plan.n());
    const size_t n = lib.dates.size(), N = n + bar.days().size() - 2;
    for (size_t d = 0; d < W; ++d) {
      const size_t i = N - W + d;
      if (i >= n) {
        const LiveDay tmp{bar, plan, i - n + 1};
        fill(d, 0, seg, at.of(tmp));
        continue;
      }
      const auto day = features::store::listed_day(lib, i);
      assert(day.has && (!day.prev || day.has_prev) && "实盘: 尾窗日未落盘");
      [[maybe_unused]] const bool ok = disk_day(rd, at, day, sl, [&] { return reader.stale(); }, [&](const auto &view) { fill(d, 0, seg, view); });
      assert(ok && "实盘: 库判废 (先重算特征)");
    }
  }
};

size_t LiveScore::find(uint32_t id) const {
  const std::vector<uint32_t> &ids = at->ids;
  const auto it = std::ranges::lower_bound(ids, id);
  return it != ids.end() && *it == id ? static_cast<size_t>(it - ids.begin()) : ids.size();
}

float LiveScore::pct(size_t a) const { return st::rank_of_r16(rank[a]); }

float LiveScore::part(size_t leg, size_t a) const {
  const int r = legs[leg].root;
  return r < 0 ? kNoScore : st::rank_of_r16(at->r16[static_cast<size_t>(r)][a]);
}

std::string live_why(const std::vector<portfolios::PortfolioEntry> &es) {
  if (es.empty())
    return "组合为空";
  for (const portfolios::PortfolioEntry &e : es)
    if (e.pool != es.front().pool)
      return "组合跨池 (" + es.front().pool + " / " + e.pool + "): 实盘一组合只许一池";
  if (!features::store::has_pool(es.front().pool))
    return "池不在池表: " + es.front().pool;
  return {};
}

LivePool::LivePool(const features::Feature &feature, const features::intraday::Bar &bar, std::vector<LiveRoot> roots) : bar_(bar), roots_(std::move(roots)) {
  assert(std::ranges::is_sorted(roots_) && std::ranges::adjacent_find(roots_) == roots_.end());
  for (size_t i = 0; i < roots_.size();) {
    const size_t base = i;
    const FactorLevelId lv = roots_[i].lv;
    const std::shared_ptr<const FeatureTable> ft = table_of(feature, lv);
    Roots rs;
    while (i < roots_.size() && roots_[i].lv == lv) {
      const auto &r = roots_[i++];
      rs.add(*ft, {.expr = r.expr, .frame = r.frame});
    }
    assert(rs.r.size() == i - base);
    layers_.push_back(std::make_unique<Layer>(feature, *ft, bar, base, std::move(rs)));
  }
}

LivePool::~LivePool() = default;

std::shared_ptr<const LiveRanks> LivePool::eval(base::exec::ForkJoin &ex, size_t holes) {
  if (last_ && last_->rows == bar_.rows() && last_->replays == bar_.replays() && last_->holes == holes)
    return last_;
  const size_t A = bar_.A();
  auto out = std::make_shared<LiveRanks>();
  out->ids = bar_.lib().axis.ids;
  out->r16.resize(roots_.size());
  out->order.resize(roots_.size());
  out->rows = bar_.rows(), out->replays = bar_.replays(), out->holes = holes;
  factor::stat::cpu::Scratch rs;
  rs.reserve(static_cast<int>(A));
  for (const std::unique_ptr<Layer> &lp : layers_) {
    Layer &L = *lp;
    const size_t r1 = bar_.closed(L.level);
    if (L.replays != bar_.replays()) { // 重放: 今日段整日重装 (本层今日尚无收行 = 无可重装, 平面不变)
      L.replays = bar_.replays();
      if (r1 > 0)
        L.done = 0;
    }
    if (last_ && L.done == r1) {
      for (size_t i = L.base; i < L.base + L.f.size(); ++i) {
        out->r16[i] = last_->r16[i];
        out->order[i] = last_->order[i];
      }
      continue;
    }
    L.rows(r1);
    const LiveDay today{bar_, L.plan, bar_.days().size() - 1};
    L.fill(L.W, L.done, r1, L.at.of(today));
    L.done = r1;
    // 只走到本层今日末收行 (尚无 = 前一交易日末行) 为止: 算子因果, 其后的行不影响它
    const size_t T = L.W * L.seg + r1, t = T - 1;
    const uint8_t *g = L.gate.data() + t * A;
    factor::eval::cpu::walk(ex, L.f.d, L.in, L.hp, L.sc, static_cast<int>(T), static_cast<int>(A), static_cast<int>(L.seg), L.gate.data(), nullptr,
                            [&](int i, const auto &at, double) {
                              for (const int k : L.f.at[static_cast<size_t>(i)]) {
                                const factor::HostPlane &p = *at(i);
                                const st::Mode &m = L.f.r[static_cast<size_t>(k)].m;
                                const size_t r = L.base + static_cast<size_t>(k);
                                auto &rank = out->r16[r], &ids = out->order[r];
                                rank.resize(A), ids.resize(A);
                                ids.resize(st::cpu::rank_x_row({p.v.data() + t * A, p.m.data() + t * A, g}, m.f, m.d, static_cast<int>(A), rank.data(), rs, ids.data()));
                              }
                              return true;
                            });
  }
  bar_.tradable(out->eo);
  for (uint8_t &e : out->eo)
    e = st::eo_no_limit(e);
  return last_ = std::move(out);
}

std::shared_ptr<const LiveScore> LivePool::score(const LivePortfolio &port, std::shared_ptr<const LiveRanks> at) const {
  auto s = std::make_shared<LiveScore>(LiveScore{.name = port.name, .pool = port.pool, .legs = port.legs, .at = std::move(at)});
  assert(port.why.empty() && s->at && s->at->r16.size() == roots_.size());
  const size_t A = s->A();
  s->score.assign(A, kNoScore);
  std::vector<uint8_t> ok(A, 0);
  for (size_t a = 0; a < A; ++a) {
    double sum = 0;
    int n = 0;
    for (size_t k = 0; k < s->legs.size(); ++k)
      if (const float p = s->part(k, a); !std::isnan(p))
        sum += p, ++n;
    if (n > 0)
      s->score[a] = static_cast<float>(sum / n), ok[a] = 1;
  }
  factor::stat::cpu::Scratch rs;
  rs.reserve(static_cast<int>(A));
  s->rank.resize(A);
  factor::stat::cpu::rank_row(factor::stat::cpu::KeyX{s->score.data(), ok.data(), ok.data()}, static_cast<int>(A), s->rank.data(), rs);
  return s;
}

LiveBook live_book(const LiveScore &s, size_t leg, BufAt b, std::span<const uint32_t> held) {
  assert(s.why.empty() && leg < s.legs.size() && s.legs[leg].root >= 0);
  assert(b.valid());
  const size_t A = s.A();
  const size_t r = static_cast<size_t>(s.legs[leg].root);
  const auto &rank = s.at->r16[r], &cand = s.at->order[r];
  assert(rank.size() == A);
  LiveBook out;
  out.cap = static_cast<int>(std::lround(b.cap(static_cast<float>(cand.size()) / st::kGroups)));
  st::BufMembers prev, next;
  if (!held.empty()) {
    prev.reset(A);
    for (const uint32_t a : held) {
      assert(a < A);
      prev.mark(a, 1);
    }
  }
  st::buf_row({rank, cand}, s.at->eo.data(), held.empty() ? nullptr : &prev, next, out.cap, {b.r, 1, {b.n}}, [](uint32_t) { return true; });
  out.members.reserve(next.count[0]);
  next.each([&](uint32_t a) { out.members.push_back(a); });
  return out;
}

} // namespace alpha::portfolios
