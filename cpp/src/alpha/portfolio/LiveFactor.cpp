// LiveFactor — 因子契约头 (isfinite 入口 / 出口) 与 CPU 后端 / Stat 行核的消费者: CMake MATH_PRECISE 源.
#include "alpha/portfolio/LiveFactor.hpp"

#include "alpha/factors/Engine.hpp" // Roots / Forest / plant_forest
#include "alpha/factors/Load.hpp"   // disk_day / PlanAt / leaf_day / gate_day
#include "features/intraday/Bar.hpp"
#include "features/schema/Feature.hpp"
#include "features/store/Lib.hpp" // has_pool
#include "features/store/Request.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>
#include <utility>

namespace alpha::portfolio {

namespace {

namespace st = factor::stat;

constexpr float kNoScore = std::numeric_limits<float>::quiet_NaN();

// 已定向 r16 → 分位; 无 → NaN
float pct16(uint16_t r) { return r == st::kRankNone ? kNoScore : static_cast<float>(r) / static_cast<float>(st::kRankMax); }

// 实盘不可算的叶 (无逐笔 / 回归目标要标签); 可 → 空
std::string leaf_why(const FeatureTable &ft, const factor::expr::Expr &e) {
  for (const factor::expr::Node &n : e.nodes) {
    if (n.op >= 0)
      continue;
    const FeatureCol &c = *ft.x.find(n.feature);
    if (c.target)
      return "N 元回归要标签 (目标叶 " + n.feature + "), 盘中不可算";
    if (c.tier != features::TierId::Bar)
      return "叶 " + n.feature + " 在 Lob 库 (实盘无逐笔)";
  }
  return {};
}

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

// 一层的读计划: 平面列 = 叶 | 提频源 (Load leaf_cols, 同回测 X 叶) | ts_valid | cs_valid (同回测 Y 门控), 都在池 Bar 库
struct LivePlan {
  features::store::ReadPlan plan;
  size_t nf = 0, ns = 0; // 叶数 / 提频源数
};
LivePlan live_plan(const FeatureTable &ft, const Forest &f, features::PoolId pool) {
  LeafCols lc = leaf_cols(ft, pool, f.leaves);
  lc.cols.add(ft.y.ts), lc.cols.add(ft.y.cs);
  return {plan_of(ft, std::move(lc.cols)), lc.n, lc.src};
}
// 定长平面 (未装的行无效)
void zeros(std::vector<Leaf> &ps, size_t n) {
  for (Leaf &p : ps)
    p.v.assign(n, 0.f), p.m.assign(n, 0);
}

} // namespace

// 一层一张森林 (见头文件)
struct LivePool::Layer {
  std::shared_ptr<const FeatureTable> ft; // 该层的提频表 (网格 L_1min)
  size_t A, seg;                          // seg = 网格每日行数
  size_t base;                            // 本层首根的池根号
  Roots roots;
  Forest f;
  LivePlan lp;
  PlanAt at;
  size_t W;                  // 尾窗日数 (库日期轴 + 临时整日的末 W 日)
  std::vector<Leaf> x, src;  // [叶 | 提频源] [(W + 1) · seg][A] (今日整日一次留足, 未收的行无效: 算子因果, 末收行不碰其后)
  std::vector<uint8_t> gate; // [(W + 1) · seg][A]
  std::vector<uint8_t> has;  // gate_day 的成交位累计 (今日逐拍接续)
  std::vector<const factor::HostPlane *> in;
  factor::eval::cpu::HostPool hp;
  std::vector<factor::Arena> sc;
  size_t done = 0;  // 今日已装的网格行
  uint64_t replays; // 今日段装的是 intraday::Bar 哪一代重放

  Layer(base::exec::ForkJoin &ex, std::shared_ptr<const FeatureTable> t, const features::intraday::Bar &bar, size_t base, Roots rs)
      : ft(std::move(t)), A(bar.A()), seg(static_cast<size_t>(ft->seg)), base(base), roots(std::move(rs)), f(plant_forest(*ft, roots.r)),
        lp(live_plan(*ft, f, bar.lib().pool())), at(lp.plan),
        W(std::min(std::max<size_t>((static_cast<size_t>(ft->look(roots.look(ft->eseg()))) + seg - 1) / seg, 1), bar.lib().dates.size() + bar.days().size() - 2)),
        x(lp.nf), src(lp.ns), replays(bar.replays()) {
    for ([[maybe_unused]] const features::store::Source &s : lp.plan.srcs)
      assert(s.lib == bar.lib().id && "实盘: 叶 / 门控须都在池 Bar 库");
    const size_t n = (W + 1) * seg * A;
    zeros(x, n), zeros(src, n);
    gate.assign(n, 0);
    for (Leaf &p : x)
      in.push_back(&p);
    load_tail(bar);
    if (!src.empty())
      lift_leaves(ex, *ft, A, 0, W * seg, f.leaves, x, src);
  }

  // 平面第 d 日的行 [t0, t1) ← 日源的视图函数 view (PlanAt::of: 盘上 DiskDay ⇄ 今日 LiveDay)
  template <class V>
  void fill(size_t d, size_t t0, size_t t1, const V &view) {
    const size_t off = d * seg * A;
    leaf_day(view, t0, t1, A, std::span<Leaf>(x), off);
    if (!src.empty())
      leaf_day([&](size_t c, size_t t) { return view(lp.nf + c, t); }, t0, t1, A, std::span<Leaf>(src), off);
    gate_day(view, lp.nf + lp.ns, lp.nf + lp.ns + 1, t0, t1, A, has, gate.data() + off);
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
    sl.prepare(lp.plan, sizes, lp.plan.n());
    const features::LibMask bit = features::lib_bit(lib.id);
    const size_t n = lib.dates.size(), N = n + bar.days().size() - 2;
    for (size_t d = 0; d < W; ++d) {
      const size_t i = N - W + d;
      if (i >= n) {
        const LiveDay tmp{bar, lp.plan, i - n + 1};
        fill(d, 0, seg, at.of(tmp));
        continue;
      }
      const features::store::Day day{lib.dates[i], i > 0 ? lib.dates[i - 1] : 0, bit, i > 0 ? bit : features::LibMask{0}};
      assert(features::store::Reader::has_date(lib.id, day.date) && (!day.prev || features::store::Reader::has_date(lib.id, day.prev)) && "实盘: 尾窗日未落盘");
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

float LiveScore::pct(size_t a) const { return pct16(rank[a]); }

float LiveScore::part(size_t leg, size_t a) const {
  const int r = legs[leg].root;
  return r < 0 ? kNoScore : pct16(at->r16[static_cast<size_t>(r)][a]);
}

std::string live_why(const std::vector<portfolio::PortfolioEntry> &es) {
  if (es.empty())
    return "组合为空";
  for (const portfolio::PortfolioEntry &e : es)
    if (e.pool != es.front().pool)
      return "组合跨池 (" + es.front().pool + " / " + e.pool + "): 实盘一组合只许一池";
  if (!features::store::has_pool(es.front().pool))
    return "池不在池表: " + es.front().pool;
  return {};
}

LivePool::LivePool(base::exec::ForkJoin &ex, const features::Feature &feature, const features::intraday::Bar &bar, std::vector<portfolio::PortfolioItem> items)
    : bar_(bar), items_(std::move(items)) {
  assert(std::ranges::is_sorted(items_) && std::ranges::adjacent_find(items_) == items_.end() && "实盘: 条目升序去重");
  [[maybe_unused]] const std::string &pool = features::store::pool_def(bar.lib().pool()).name;
  for (const portfolio::PortfolioItem &it : items_) {
    assert(it.e.pool == pool && "实盘: 条目不是本池的");
    legs_.push_back({it});
  }
  for (FactorLevelId lv = 0; lv < kFactorLevelCount; ++lv) {
    if (factor_level(lv).live)
      continue;
    const std::shared_ptr<const FeatureTable> ft = lift_of(feature, lv);
    Roots rs;
    for (LiveLeg &l : legs_) {
      if (l.it.e.lv != lv)
        continue;
      if (l.it.missing.empty())
        l.it.missing = leaf_why(*ft, ft->reparse(l.it.e.expr));
      if (!l.it.missing.empty())
        continue;
      rs.add(*ft, l.it.ref());
      l.root = static_cast<int>(roots_) + rs.of.back();
    }
    if (rs.r.empty())
      continue;
    layers_.push_back(std::make_unique<Layer>(ex, ft, bar, roots_, std::move(rs)));
    roots_ += layers_.back()->roots.r.size();
  }
}

LivePool::~LivePool() = default;

std::shared_ptr<const LiveRanks> LivePool::eval(base::exec::ForkJoin &ex, size_t holes) {
  if (last_ && last_->rows == bar_.rows() && last_->replays == bar_.replays() && last_->holes == holes)
    return last_;
  const size_t A = bar_.A();
  auto out = last_ ? std::make_shared<LiveRanks>(*last_)
                   : std::make_shared<LiveRanks>(LiveRanks{.ids = bar_.lib().axis.ids, .r16 = std::vector<std::vector<uint16_t>>(roots_, std::vector<uint16_t>(A, st::kRankNone))});
  out->rows = bar_.rows(), out->replays = bar_.replays(), out->holes = holes;
  factor::stat::cpu::Scratch rs;
  rs.reserve(static_cast<int>(A));
  for (const std::unique_ptr<Layer> &lp : layers_) {
    Layer &L = *lp;
    const size_t r1 = bar_.closed(factor_level(L.ft->grid).level), day = L.W * L.seg;
    if (L.replays != bar_.replays()) { // 重放: 今日段整日重装 (今日尚无收行 = 无可重装, 平面不变)
      L.replays = bar_.replays();
      if (r1 > 0)
        L.done = 0;
    }
    if (last_ && L.done == r1)
      continue;
    const LiveDay today{bar_, L.lp.plan, bar_.days().size() - 1};
    L.fill(L.W, L.done, r1, L.at.of(today));
    if (!L.src.empty())
      lift_leaves(ex, *L.ft, A, day + L.done, day + r1, L.f.leaves, L.x, L.src);
    L.done = r1;
    // 秩取今日末收行 (尚无 = 前一交易日末行): 算子因果, 其后未收的行不影响它
    const size_t T = day + L.seg, t = day + r1 - 1;
    const uint8_t *g = L.gate.data() + t * A;
    factor::eval::cpu::walk(ex, L.f.d, L.in, L.hp, L.sc, static_cast<int>(T), static_cast<int>(A), static_cast<int>(L.seg), L.gate.data(), nullptr,
                            [&](int i, const auto &at, double) {
                              for (const int k : L.f.at[static_cast<size_t>(i)]) {
                                const factor::HostPlane &p = *at(i);
                                const st::Mode &m = L.f.r[static_cast<size_t>(k)].m;
                                factor::stat::cpu::rank_x_row({p.v.data() + t * A, p.m.data() + t * A, g}, m.f, m.d, static_cast<int>(A), out->r16[L.base + static_cast<size_t>(k)].data(), rs);
                              }
                              return true;
                            });
  }
  bar_.tradable(out->eo);
  for (uint8_t &e : out->eo)
    e = st::eo_no_limit(e);
  return last_ = std::move(out);
}

std::shared_ptr<const LiveScore> LivePool::score(std::string name, const std::vector<portfolio::PortfolioItem> &items, std::shared_ptr<const LiveRanks> at) const {
  auto s = std::make_shared<LiveScore>(LiveScore{.name = std::move(name), .pool = features::store::pool_def(bar_.lib().pool()).name, .at = std::move(at)});
  for (const portfolio::PortfolioItem &it : items) {
    const auto i = std::ranges::lower_bound(items_, it);
    assert(i != items_.end() && *i == it && "实盘: 组合的条目须已登记");
    s->legs.push_back(legs_[static_cast<size_t>(i - items_.begin())]);
  }
  if (std::ranges::none_of(s->legs, [](const LiveLeg &l) { return l.root >= 0; })) {
    s->why = "无可实时的权重";
    return s;
  }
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

namespace {
// 第 leg 个权重的池内秩 [A] (须实时)
const std::vector<uint16_t> &leg_rank(const LiveScore &s, size_t leg) {
  assert(s.why.empty() && leg < s.legs.size() && s.legs[leg].root >= 0);
  return s.at->r16[static_cast<size_t>(s.legs[leg].root)];
}
} // namespace

int live_cap(const LiveScore &s, size_t leg, int m) {
  assert(m >= 0 && m < st::kBufRowN);
  const auto n = std::ranges::count_if(leg_rank(s, leg), [](uint16_t r) { return r != st::kRankNone; });
  return static_cast<int>(std::lround(st::buf_cap(st::kBufRatios[m], static_cast<float>(n) / st::kGroups)));
}

std::vector<uint8_t> live_book(const LiveScore &s, size_t leg, int m, int n, const std::vector<uint8_t> &held) {
  const size_t A = s.A();
  const std::vector<uint16_t> &rank = leg_rank(s, leg);
  assert(held.size() == A && n >= 0 && n < st::kBufs);
  std::vector<uint32_t> cand;
  st::buf_cand(rank.data(), nullptr, static_cast<int>(A), cand);
  const double M = st::kBufRatios[m];
  std::vector<uint8_t> row(A, 0);
  st::buf_row(cand, rank.data(), s.at->eo.data(), held.data(), row.data(), uint8_t{1}, live_cap(s, leg, m), st::buf_keep(M, n), st::buf_keep(M, 0),
              [](uint32_t) { return true; });
  return row;
}

} // namespace alpha::portfolio
