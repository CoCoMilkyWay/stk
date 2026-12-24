// Ledger — 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/engine/factors/load/Load.hpp"
#include "alpha/engine/portfolios/ledger/Basket.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "features/engine/pool/Basket.hpp"
#include "lib/factor/stat/book/Book.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cmath>
#include <limits>
#include <span>
#include <utility>

namespace alpha::portfolios {

namespace st = factor::stat;

namespace {

// 各口的日频输入叶 (Ledger pool_val_leaves 的下标 = PoolVal, bar.1d.<列>): 归母净利 TTM / 归母普通股权益 MRQ / 营业总收入 TTM / 经营现金流 TTM / 股息率 TTM
// / 融资余额 / 融券余额
constexpr const char *kPoolValCols[kPoolVals] = {"pl_npp_ttm", "bs_eq", "pl_rev_ttm", "cf_ocf_ttm", "dy_ttm", "rz_bal", "rq_bal"};

// 估值七口的日频输入叶 (bar.1d.<kPoolValCols[m]>, 日层叶表里)
std::array<factors::LeafId, kPoolVals> pool_val_leaves(const factors::FeatureTable &ft) {
  const std::string pre = std::string(features::tier_name(features::TierId::Bar)) + "." + features::kLevelToken[features::L_1day] + ".";
  std::array<factors::LeafId, kPoolVals> v{};
  for (int m = 0; m < kPoolVals; ++m) {
    const auto it = ft.x.index.find(pre + kPoolValCols[m]);
    assert(it != ft.x.index.end() && "估值列不在 bar.1d 叶表里");
    v[static_cast<size_t>(m)] = it->second;
  }
  return v;
}

constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();
constexpr int kBasketFields = 1 + rule::flow_fields(false); // 篮子 / 个股账的线字段: 收益 + 两侧量 + 卖不出的量 (不付冲击)

using ValLeaves = std::array<const factors::Leaf *, kPoolVals>;

// 当日市值作分母。股息率先按前日市值还原分红额, 两融余额另留原值。
void stock_profile(Profile &out, size_t dst, const ValLeaves &leaf, size_t src, double cap, double prev) {
  out.cap.v[dst] = static_cast<float>(cap);
  for (size_t m = 0; m < kPoolVals; ++m) {
    const factors::Leaf &f = *leaf[m];
    if (!f.m[src])
      continue;
    const float x = f.v[src];
    out.val[m].v[dst] = static_cast<float>(x * (m == kValDy ? prev : 1.0) / cap);
    if (margin_val(static_cast<int>(m)))
      out.bal[m - kValRz].v[dst] = x;
  }
}

struct Weighted {
  double sum = 0, weight = 0;
  void add(double x, double w) { sum += x * w, weight += w; }
  float mean() const { return weight > 0 ? static_cast<float>(sum / weight) : kNaN; }
};

// 主权随持仓漂移, 替代权按当日市值 / 等权。两融缺失占权但不贡献余额, 全缺则不出。
struct BasketProfile {
  double cap = 0;
  double bal[kMarginVals] = {};
  bool has[kMarginVals] = {};
  Weighted val[kPoolVals], alt[kPoolVals];

  void add(const Profile &stock, size_t a, size_t u, double mc, double w, double other) {
    cap += mc;
    for (size_t j = 0; j < kMarginVals; ++j)
      if (const float x = stock.bal[j].column(a)[u]; std::isfinite(x))
        bal[j] += x, has[j] = true;
    for (size_t m = 0; m < kPoolVals; ++m) {
      const float x = stock.val[m].column(a)[u];
      if (!std::isfinite(x) && !margin_val(static_cast<int>(m)))
        continue;
      const double v = std::isfinite(x) ? x : 0.0;
      val[m].add(v, w);
      alt[m].add(v, other);
    }
  }
  void write(Profile &out, size_t dst) const {
    if (!(cap > 0))
      return;
    out.cap.v[dst] = static_cast<float>(cap);
    for (size_t j = 0; j < kMarginVals; ++j)
      if (has[j])
        out.bal[j].v[dst] = static_cast<float>(bal[j]);
    for (size_t m = 0; m < kPoolVals; ++m)
      if (val[m].weight > 0 && (!margin_val(static_cast<int>(m)) || has[m - kValRz])) {
        out.val[m].v[dst] = val[m].mean();
        out.alt[m].v[dst] = alt[m].mean();
      }
  }
};

// 画像与账同一份稠密本号。只换概念时预筛的成员关系可直接用于两处。
struct Selection {
  const features::pool::BasketTable &bt;
  const features::pool::BasketSlice &slice;
  const features::pool::Strip &s;
  std::span<const uint32_t> global;
  std::span<const uint32_t> assets;
  size_t count() const { return slice.concepts.size() ? assets.size() : s.A(); }
  uint32_t asset(uint32_t i) const { return slice.concepts.size() ? assets[i] : i; }
  template <class Fn>
  void each(const features::pool::Weigh &day, size_t a, features::PoolMask in, Fn &&fn) const {
    if (slice.concepts.size()) {
      const uint32_t id = s.axis.global(a);
      if (!(in & features::pool_bit(features::pool::kBasketBase)) || id >= slice.concepts.size())
        return;
      const float w = s.omega(day.row(), day.row(), a, features::pool::kWeightCap, features::pool::Drift::Price);
      if (w > 0)
        for (const uint32_t k : slice.concepts[id])
          fn(k, global[k], w);
      return;
    }
    day.each(a, in, [&](size_t b, float w) {
      const size_t k = slice.slot.empty() ? b : slice.slot[b];
      if (k != UINT32_MAX)
        fn(k, b, w);
    });
  }
};

struct BasketBooks {
  const Selection &sel;
  const features::PoolMask *in; // 块首 [T][A] 各建仓行对应持仓日的子池位集 (门控外 0)
  const uint8_t *ind;           // 块首 [T][A] 源行行业
  const std::vector<features::pool::Weigh> &weight;
  int t_w = 0, A = 0;
  size_t nl;
  bool stocks;
  size_t size() const { return nl + (stocks ? static_cast<size_t>(A) : 0); }
  void each(const st::Targets &row) const {
    const auto &c = row.c;
    const int t = c.t;
    for (uint32_t j = 0; j < sel.count(); ++j) {
      const uint32_t a = sel.asset(j);
      const size_t i = static_cast<size_t>(t) * A + a;
      if (!stocks && !in[i])
        continue;
      const ptrdiff_t back = c.back(a);
      if (back < 0)
        continue;
      const st::Pos stock = c.position(a, 0, st::cpu::H2F{});
      if (nl && in[i]) {
        // 封板链上各日的交集就是真持有池。行业还须从买入起未变。
        auto pools = in[i];
        bool same = true;
        for (ptrdiff_t d = c.step; d <= back; d += c.step) {
          pools &= in[i - d];
          same &= ind[i] == ind[i - d];
        }
        if (pools)
          sel.each(weight[static_cast<size_t>(t - t_w)], a, pools, [&](size_t k, size_t b, float w) {
            if (!same && sel.bt.group(b) == features::pool::kGroupInd)
              return;
            st::Pos pos = stock;
            if (pos.nominal >= 0 && !sel.bt.stays(b, in[i + c.step], ind[i + c.step]))
              pos.nominal = -1;
            row.add(a, k, w, pos);
          });
      }
      if (stocks)
        row.add(a, nl + a, 1.f, stock);
    }
  }
};

} // namespace

void Profile::reset(int lines, int days, bool alternate) {
  cap.reset(lines, days, kNaN);
  for (LedgerLines &x : bal)
    x.reset(lines, days, kNaN);
  for (LedgerLines &x : val)
    x.reset(lines, days, kNaN);
  for (LedgerLines &x : alt)
    x.reset(alternate ? lines : 0, alternate ? days : 0, kNaN);
}

BasketPass::BasketPass(const factors::FactorScope &sc, size_t first, const Ledger *stock, bool baskets, std::span<const uint32_t> subset)
    : sc_(sc), first_(first), nl_(baskets ? (subset.empty() ? features::pool::basket_table().size() : subset.size()) : 0), stock_(stock), slice_(subset), global_(subset) {
  assert(sc.ft->seg == 1 && features::store::pool_id(sc.pool) == features::kAllPool && "池篮子在 all 池日层评估域");
  assert(sc.ft->y.has(rule::kHoldT1) && "篮子须有 T+1 标签 (日层: 池指数 C(行) → C(D+1); 标签取原料带)");
}

factors::Need BasketPass::need() const {
  const factors::FeatureTable &ft = *sc_.ft;
  factors::Need n;
  if (!stock_) {
    const auto val = pool_val_leaves(ft);
    n.x.assign(val.begin(), val.end());
    n.fixed.cell = (kBasketFields + 1 + kPoolVals + kMarginVals) * sizeof(float);
  }
  n.bands = factors::bands_of(0, rule::Holds::of({rule::kHoldT1}), ft.seg);
  n.work.cell = nl_ ? sizeof(features::PoolMask) : 0;
  n.fixed.day = static_cast<double>(nl_) * (kBasketFields + 1 + 2 * kPoolVals + kMarginVals) * sizeof(float);
  return n;
}

size_t BasketPass::source(std::span<const base::Ymd> dates, size_t first) {
  const size_t front = static_cast<size_t>(factors::bands_of(0, rule::Holds::of({rule::kHoldT1}), 1).front);
  if (first <= front)
    return 0;
  const size_t r = features::pool::src_of(features::pool::kRebalWeek, dates, dates[first - front]);
  return r == SIZE_MAX ? 0 : r;
}

void BasketPass::finish(const factors::Job &j) {
  if (nl_) {
    const auto &dates = j.dm.rs.libs.dates(features::kAllBar);
    const size_t next = dates.size() - std::min(dates.size(), size_t{rule::kPendDays + 1});
    const auto &s = *pk_->strip;
    const size_t off = s.row_of(dates[source(dates, next)]) * s.A();
    const auto save = [&](const auto &chain, auto &out) {
      const auto v = std::span(chain).subspan(off, s.A());
      out.assign(v.begin(), v.end());
    };
    save(s.grow, seed.grow);
    save(s.gain, seed.gain);
  }
  pk_.reset();
}

factors::Rc BasketPass::init(factors::Lease &F, const factors::Job &j) {
  const factors::Domain &dm = j.dm;
  assert(dm.pool == features::kAllPool && j.seg() == 1 && dm.rs.has(features::kAllBar));
  assert(j.n.x.size() == (stock_ ? 0u : size_t{kPoolVals}));
  pk_ = features::pool::book_picks(dm.rs.lib(), dm.dates, nl_ != 0, seed, F.cancel, F.progress);
  if (!pk_)
    return F.S.fail();
  assert(features::n_pools() <= static_cast<size_t>(features::kPoolBits));
  std::copy(j.n.x.begin(), j.n.x.end(), val_);
  warm_ = dm.warm, ds_ = dm.stat_days(), n_ = j.P.chunks.size();
  const features::pool::Strip &s = *pk_->strip;
  assert(s.axis.hash == dm.rs.axis.hash && s.A() == dm.rs.axis.size() && "选股表与评估域 A 轴不符");
  assert(dm.dates == s.dates);
  if (slice_.concepts.size()) {
    assert(stock_);
    for (uint32_t a = 0; a < s.A(); ++a)
      if (const uint32_t id = s.axis.global(a); id < slice_.concepts.size() && !slice_.concepts[id].empty())
        assets_.push_back(a);
  }
  const int nl = static_cast<int>(nl_), A = stock_ ? 0 : j.A(), P = j.days();
  // 本 = 篮子 | 个股; 收益 (平仓行实现) + 流水量字段 (建仓行即付, 不付冲击)
  books.basket.reset(nl, P, false);
  books.stock.reset(A, P, false);
  books.basket.pf.reset(nl, P, true);
  books.stock.pf.reset(A, P, false);
  return factors::Rc::Ok;
}

factors::Rc BasketPass::block(factors::Lease &F, const factors::Block &c) {
  factors::Store &store = F.S;
  base::exec::ForkJoin &ex = store.ex;
  F.progress.begin(base::Phase::Running, n_);
  F.progress.publish(c.k);
  const features::pool::Strip &s = *pk_->strip;
  const features::pool::BasketTable &bt = features::pool::basket_table();
  const factors::YPlanes &y = c.y;
  const st::Span &sp = c.s;
  assert(sp.g.S == 1 && y.hd.n == 0 && y.gate);
  const rule::Hold hd = hold_on(rule::kHoldT1, sp.g);
  const size_t T = static_cast<size_t>(sp.T), A = static_cast<size_t>(sp.A), nl = nl_;
  const size_t rc = c.d0, r_stat = warm_;
  const Selection sel{bt, slice_, s, global_, assets_};
  const size_t o = rc * A; // 块首在原料带上的格
  const st::Label lb = s.t1.at(o);
  const uint8_t *eo = s.eo.data() + o;
  const int t_lo = sp.t_lo, t_hi = sp.t_hi(), n_stat = sp.rows();

  // 每行收盘选出的次日成员: 画像用前一行原位集, 账集再叠建仓门控。
  std::vector<features::PoolMask> in(nl ? T * A : 0, 0);
  ex.tasks(nl ? sp.T : 0, [&](int t, int) {
    const size_t k = static_cast<size_t>(t);
    std::span<features::PoolMask> row(in.data() + k * A, A);
    const auto date = s.holding_after(rc + k);
    if (slice_.concepts.size()) {
      for (const auto a : pk_->of(features::pool::kBasketBase, date))
        row[a] = features::pool_bit(features::pool::kBasketBase);
    } else
      pk_->pools(date, row);
  });
  Ledger &bk = books.basket, &sk = books.stock;

  // 画像: 持仓权随价漂移到当日收盘, 逐股直接散进所属篮子。
  ValLeaves lf{};
  for (int m = 0; !stock_ && m < kPoolVals; ++m) {
    lf[m] = c.x.find(val_[m]);
    assert(lf[m] && "估值叶未钉在块上");
  }
  const auto mcap = [&](size_t r, size_t a) { return static_cast<double>(s.mcap[r * A + a]); };
  ex.rows(n_stat, [&](int u0, int u1, int) {
    std::vector<BasketProfile> sums(nl);
    for (int t = t_lo + u0; t < t_lo + u1; ++t) {
      const size_t u = static_cast<size_t>(c.u0 + t), r = r_stat + u, row = static_cast<size_t>(t) * A;
      const bool held = nl && first_ + u > 0;
      assert(!held || (t > 0 && rc + static_cast<size_t>(t) == r));
      const features::pool::Weigh w(*pk_, s.dates[r], features::pool::Drift::Price);
      std::ranges::fill(sums, BasketProfile{});
      for (uint32_t j = 0; j < sel.count(); ++j) {
        const uint32_t a = sel.asset(j);
        const double mc = mcap(r, a);
        if (!(mc > 0.0))
          continue;
        if (!stock_) {
          const double prev = r > 0 ? mcap(r - 1, a) : 0.0;
          stock_profile(sk.pf, a * ds_ + u, lf, row + a, mc, prev > 0 ? prev : kNaN);
        }
        if (!held || !in[row - A + a])
          continue;
        const float rel = s.rel(r - 1, r, a);
        sel.each(w, a, in[row - A + a], [&](size_t k, size_t b, float x) {
          const double wx = bt.weight(b) == features::pool::kWeightCap ? 1.0 : mc;
          sums[k].add(stock_ ? stock_->pf : sk.pf, a, stock_ ? first_ + u : u, mc, x * rel, wx);
        });
      }
      for (size_t l = 0; l < nl; ++l)
        sums[l].write(bk.pf, l * ds_ + u);
    }
  });

  // 账集按标签续持链漂移, 前后带也须过门控。
  ex.rows(nl ? sp.T : 0, [&](int lo, int hi, int) {
    for (size_t i = static_cast<size_t>(lo) * A; i < static_cast<size_t>(hi) * A; ++i)
      if (!y.gate[i])
        in[i] = 0;
  });
  const int t_w = std::max(0, t_lo - hd.h);
  std::vector<features::pool::Weigh> weight;
  weight.reserve(static_cast<size_t>(t_hi - t_w));
  for (int t = t_w; nl && t < t_hi; ++t)
    weight.emplace_back(*pk_, s.holding_after(rc + static_cast<size_t>(t)), features::pool::Drift::Book);
  const st::Realize z(hd, static_cast<int>(ds_));
  const BasketBooks targets{sel, in.data(), s.ind.data() + o, weight, t_w, static_cast<int>(A), nl, !stock_};
  const st::BookBlock blocks[] = {{sp, hd, lb, eo, {}, c.u0}};
  st::target_rows(ex, blocks, targets, [&](st::BookAt at, std::span<const st::BookRow> rows) {
    if (nl)
      bk.add(z, at.u, rows.first(nl));
    if (!stock_)
      sk.add(z, at.u, rows.subspan(nl));
  });
  F.progress.publish(1);
  return factors::Rc::Ok;
}

} // namespace alpha::portfolios
