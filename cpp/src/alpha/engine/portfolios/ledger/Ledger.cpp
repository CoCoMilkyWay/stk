// Ledger — 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/engine/factors/load/Load.hpp"
#include "alpha/engine/portfolios/ledger/Basket.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "features/engine/pool/Basket.hpp" // basket_table / Weigh / members
#include "lib/factor/stat/book/Book.hpp"
#include "lib/rule/Members.hpp"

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

  void add(const Profile &stock, size_t src, double mc, double w, double other) {
    cap += mc;
    for (size_t j = 0; j < kMarginVals; ++j)
      if (const float x = stock.bal[j].v[src]; std::isfinite(x))
        bal[j] += x, has[j] = true;
    for (size_t m = 0; m < kPoolVals; ++m) {
      const float x = stock.val[m].v[src];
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

// 篮子 + 个股账集 (stat/book/Book.hpp): 本 = 篮子号 b (持仓权 Weigh::each 枚举, 判据 basket_judge) | 个股 nl + a (自身, 权 1); 一律按真持有权和归一
struct BasketBooks {
  const features::pool::BasketTable &bt;
  const features::PoolMask *in; // 块首 [T][A] 各建仓行对应持仓日的子池位集 (门控外 0)
  const uint8_t *ind;           // 块首 [T][A] 源行行业
  const std::vector<features::pool::Weigh> &weight;
  int t_w = 0, A = 0;
  size_t size() const { return bt.size() + static_cast<size_t>(A); }
  void each(const st::Targets &row) const {
    const int t = row.c.t;
    const auto &day = weight[static_cast<size_t>(t - t_w)];
    for (int a = 0; a < A; ++a) {
      if (!row.c.lb.m[a])
        continue;
      const size_t i = static_cast<size_t>(t) * A + a;
      if (in[i]) {
        const auto judge = features::pool::basket_judge(bt, in + i, ind + i, [&](const auto &j) { return row.pos(a, j); });
        day.each(a, in[i], [&](size_t b, float w) { row.add(a, b, w, judge(b)); });
      }
      row.add(a, bt.size() + a, 1.f, row.pos(a, st::InMask{row.c.lb.m + a}));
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

BasketPass::BasketPass(const factors::FactorScope &sc) : sc_(sc) {
  assert(sc.ft->seg == 1 && features::store::pool_id(sc.pool) == features::kAllPool && "池篮子在 all 池日层评估域");
  assert(sc.ft->y.has(rule::kHoldT1) && "篮子须有 T+1 标签 (日层: 池指数 C(行) → C(D+1); 标签取原料带)");
}

factors::Need BasketPass::need() const {
  const factors::FeatureTable &ft = *sc_.ft;
  const std::array<factors::LeafId, kPoolVals> val = pool_val_leaves(ft);
  // Y 只装门控 (标签取原料带 Strip, 与 Beta 选池账同一份); 前后带按 T+1 的交接链
  return {.x = {val.begin(), val.end()}, .bands = factors::bands_of(0, rule::Holds::of({rule::kHoldT1}), ft.seg), .work = {.cell = sizeof(features::PoolMask)}, .fixed = bytes()};
}

factors::Bytes BasketPass::bytes() {
  const double nl = static_cast<double>(features::pool::basket_table().size());
  constexpr double f = sizeof(float);
  return {.cell = (kBasketFields + 2 + kPoolVals + kMarginVals) * f, .day = nl * (kBasketFields + 2 + 2 * kPoolVals + kMarginVals) * f};
}

factors::Rc BasketPass::init(factors::Lease &F, const factors::Job &j) {
  const factors::Domain &dm = j.dm;
  assert(dm.pool == features::kAllPool && j.seg() == 1 && dm.rs.has(features::kAllBar));
  assert(j.n.x.size() == kPoolVals && "篮子作业的 X 叶 = 估值七叶 (need)");
  pk_ = features::pool::picks(dm.rs.lib(), dm.rs.libs.dates(features::kAllBar), F.cancel, F.progress);
  if (!pk_)
    return F.S.fail();
  assert(features::n_pools() <= static_cast<size_t>(features::kPoolBits));
  std::copy(j.n.x.begin(), j.n.x.end(), val_);
  warm_ = dm.warm, ds_ = dm.stat_days(), n_ = j.P.chunks.size();
  const features::pool::Strip &s = *pk_->strip;
  assert(s.axis.hash == dm.rs.axis.hash && s.A() == dm.rs.axis.size() && "选股表与评估域 A 轴不符");
  r0_ = s.row_of(dm.dates.front());
  assert(r0_ + dm.dates.size() <= s.days() && std::equal(dm.dates.begin(), dm.dates.end(), s.dates.begin() + static_cast<std::ptrdiff_t>(r0_)) &&
         "评估日 = 原料带的连续行");
  const int nl = static_cast<int>(features::pool::basket_table().size()), A = j.A(), P = j.days();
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
  const size_t T = static_cast<size_t>(sp.T), A = static_cast<size_t>(sp.A), nl = bt.size();
  const size_t rc = r0_ + c.ck.d0, r_stat = r0_ + warm_;
  const size_t o = rc * A; // 块首在原料带上的格
  const st::Label lb = s.t1.at(o);
  const uint8_t *eo = s.eo.data() + o;
  const int t_lo = sp.t_lo, t_hi = sp.t_hi(), n_stat = sp.rows();

  // 1. 块内各建仓行 t 对应次一交易日持仓的子池位集 in [T][A] + 持仓权 Weigh (统计行与其前一行: 交接的前一批)
  std::vector<features::PoolMask> in(T * A, 0);
  ex.tasks(sp.T, [&](int t, int) {
    const size_t k = static_cast<size_t>(t);
    std::span<features::PoolMask> row(in.data() + k * A, A);
    pk_->pools(s.holding_after(rc + k), row);
    const uint8_t *g = y.gate + k * A;
    for (size_t a = 0; a < A; ++a)
      if (!g[a])
        row[a] = 0;
  });
  const int t_w = std::max(0, t_lo - hd.h);
  std::vector<features::pool::Weigh> weight;
  weight.reserve(static_cast<size_t>(t_hi - t_w));
  for (int t = t_w; t < t_hi; ++t)
    weight.emplace_back(*pk_, s.holding_after(rc + static_cast<size_t>(t)), features::pool::Drift::Book);

  // 2. 篮子账 + 个股账 (同一账集): 收益 (平仓行) / 流水 (建仓行); 不付冲击. 逐行直落期线 (按日切线程)
  Ledger &bk = books.basket, &sk = books.stock;
  const st::BookBlock q{sp, hd, lb, eo, {}, c.u0};
  const st::Realize z(hd, static_cast<int>(ds_));
  const BasketBooks bb{bt, in.data(), s.ind.data() + o, weight, t_w, static_cast<int>(A)};
  st::target_rows(ex, q, bb, [&](int u, std::span<const st::BookRow> batch) {
    bk.add(z, u, batch.first(nl));
    sk.add(z, u, batch.subspan(nl));
  });

  // 3. 画像: 个股七口 / 市值 / 余额 + 篮子按持仓权 (成员表 members ⇄ 随价漂移到当日收盘) 平均的七口
  ValLeaves lf{};
  for (int m = 0; m < kPoolVals; ++m) {
    lf[m] = c.x.find(val_[m]);
    assert(lf[m] && "估值叶未钉在块上");
  }
  const auto mcap = [&](size_t r, size_t a) { return static_cast<double>(s.mcap[r * A + a]); };
  ex.rows(n_stat, [&](int u0, int u1, int) {
    rule::Members hold;
    std::vector<BasketProfile> sums(nl);
    for (int t = t_lo + u0; t < t_lo + u1; ++t) {
      const size_t u = static_cast<size_t>(c.u0 + t), r = r_stat + u, row = static_cast<size_t>(t) * A;
      for (size_t a = 0; a < A; ++a) {
        const double mc = mcap(r, a);
        if (!(mc > 0.0))
          continue;
        const double prev = r > 0 ? mcap(r - 1, a) : 0.0;
        stock_profile(sk.pf, a * ds_ + u, lf, row + a, mc, prev > 0 ? prev : kNaN);
      }
      if (u == 0 || r == 0)
        continue;
      members(*pk_, s.dates[r], hold);
      hold.scale([&](uint32_t a) { return s.rel(r - 1, r, a); });
      std::ranges::fill(sums, BasketProfile{});
      for (size_t k = 0; k < hold.size(); ++k) {
        const uint32_t a = hold.id[k];
        const double mc = mcap(r, a);
        if (!(mc > 0.0))
          continue;
        for (const rule::Members::Weight &e : hold.of(k)) {
          const double wx = bt.weight(e.key) == features::pool::kWeightCap ? 1.0 : mc;
          sums[e.key].add(sk.pf, a * ds_ + u, mc, e.w, wx);
        }
      }
      for (size_t l = 0; l < nl; ++l)
        sums[l].write(bk.pf, l * ds_ + u);
    }
  });
  F.progress.publish(1);
  return factors::Rc::Ok;
}

} // namespace alpha::portfolios
