// Ledger — 见头文件. include 因子 Stat 账集头 (book_rows), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/engine/Ledger.hpp"

#include "factor/stat/Book.hpp"     // book_rows
#include "features/pool/Basket.hpp" // basket_table / Weigh / members
#include "features/store/Lib.hpp"   // pool_id
#include "rule/Members.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <limits>
#include <span>
#include <utility>

namespace alpha::engine {

namespace st = factor::stat;

namespace {

// 估值七口的日频输入叶 (bar.1d.<kPoolValCols[m]>, 日层叶表里)
std::array<LeafId, kPoolVals> pool_val_leaves(const FeatureTable &ft) {
  const std::string pre = std::string(features::tier_name(features::TierId::Bar)) + "." + features::kLevelToken[features::L_1day] + ".";
  std::array<LeafId, kPoolVals> v{};
  for (int m = 0; m < kPoolVals; ++m) {
    const auto it = ft.x.index.find(pre + kPoolValCols[m]);
    assert(it != ft.x.index.end() && "估值列不在 bar.1d 叶表里");
    v[static_cast<size_t>(m)] = it->second;
  }
  return v;
}

constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();
constexpr int kBasketFields = 1 + rule::flow_fields(false); // 篮子 / 个股账的线字段: 收益 + 两侧量 + 卖不出的量 (不付冲击)

// 篮子 + 个股账集 (stat/Book.hpp): 本 = 篮子号 b (BasketTable::each 枚举, 持仓权 Weigh) | 个股 nl + a (自身, 权 1); 一律按真持有权和归一
//   判据: 子池 = 位集含该池; 行业 = 含母集且源行行业同; 概念 = 含母集 (概念成分恒定)
struct BasketBooks {
  const features::pool::BasketTable &bt;
  const data::asset::ConceptTable &ct;
  const features::pool::Strip &s;
  const features::PoolMask *in; // 块首 [T][A] 各建仓行对应持仓日的子池位集 (门控外 0)
  const uint8_t *ind;           // 块首 [T][A] 源行行业
  const uint8_t *m;             // 块首 [T][A] 标签有效位
  const std::vector<features::pool::Weigh> &weight;
  int t_w = 0, A = 0;
  size_t size() const { return bt.size() + static_cast<size_t>(A); }
  double cap(int, size_t) const { return 0.0; }
  template <class Put>
  void each(int t, uint32_t a, Put &&put) const {
    const size_t i = static_cast<size_t>(t) * A + a;
    const features::pool::Weigh::Cell wc = weight[static_cast<size_t>(t - t_w)].of(a);
    const features::PoolMask base = features::pool_bit(features::pool::kBasketBase);
    bt.each(in[i], ind[i], ct.concepts_of(s.axis.global(a)), [&](size_t b) {
      const float w = wc(bt, b);
      if (!(w > 0.f))
        return;
      const uint32_t k = static_cast<uint32_t>(b);
      switch (bt.group(b)) {
      case features::pool::kGroupPool:
        put(k, w, st::InBit<features::PoolMask>{in + i, features::pool_bit(bt.pool_of(b))});
        break;
      case features::pool::kGroupInd:
        put(k, w, st::InInd<features::PoolMask>{in + i, base, ind + i, ind[i]});
        break;
      case features::pool::kGroupConcept:
        put(k, w, st::InBit<features::PoolMask>{in + i, base});
        break;
      }
    });
    if (m[i])
      put(static_cast<uint32_t>(bt.size() + a), 1.f, st::InMask{m + i});
  }
};

} // namespace

BasketPass::BasketPass(const FactorScope &sc) : sc_(sc) {
  assert(sc.ft->seg == 1 && features::store::pool_id(sc.pool) == features::kAllPool && "池篮子在 all 池日层评估域");
  assert(sc.ft->y.has(rule::kHoldT1) && "篮子须有 T+1 标签 (日层: 池指数 C(行) → C(D+1); 标签取原料带)");
}

Need BasketPass::need() const {
  const FeatureTable &ft = *sc_.ft;
  const std::array<LeafId, kPoolVals> val = pool_val_leaves(ft);
  // Y 只装门控 (标签取原料带 Strip, 与 Beta 选池账同一份); 前后带按 T+1 的交接链
  return {.x = {val.begin(), val.end()}, .bands = bands_of(0, rule::Holds::of({rule::kHoldT1}), ft.seg), .work = static_cast<double>(sizeof(features::PoolMask)), .fixed = bytes()};
}

Bytes BasketPass::bytes() {
  const double nl = static_cast<double>(features::pool::basket_table().size());
  constexpr double f = sizeof(float);
  return {.cell = (kBasketFields + 2 + kPoolVals + kMarginVals) * f, .day = nl * (kBasketFields + 2 + 2 * kPoolVals + kMarginVals) * f};
}

Rc BasketPass::init(Lease &F, const Job &j) {
  const Domain &dm = j.dm;
  assert(dm.pool == features::kAllPool && j.seg() == 1 && dm.rs.has(features::kAllBar));
  assert(j.n.x.size() == kPoolVals && "篮子作业的 X 叶 = 估值七叶 (need)");
  pk_ = features::pool::picks(dm.rs.libs[features::kAllBar], &F.cancel);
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
  bs_.reset(nl + A, /*imp=*/false, true, 1, 1, P, [](int) { return rule::kHoldT1; });
  books = Baskets{};
  Ledger &bk = books[market::quote::kBasket], &sk = books[market::quote::kStock];
  bk.pf.cap.reset(nl, P, kNaN);
  sk.pf.cap.reset(A, P, kNaN);
  for (int i = 0; i < kMarginVals; ++i) {
    bk.pf.bal[i].reset(nl, P, kNaN);
    sk.pf.bal[i].reset(A, P, kNaN);
  }
  for (int m = 0; m < kPoolVals; ++m) {
    bk.pf.val[m].reset(nl, P, kNaN);
    bk.pf.alt[m].reset(nl, P, kNaN);
    sk.pf.val[m].reset(A, P, kNaN);
  }
  return Rc::Ok;
}

Rc BasketPass::block(Lease &F, const Block &c) {
  base::exec::ForkJoin &ex = F.S.ex;
  F.progress.begin(base::Phase::Running, n_);
  F.progress.publish(c.k);
  const features::pool::Strip &s = *pk_->strip;
  const features::pool::BasketTable &bt = features::pool::basket_table();
  const data::asset::ConceptTable &ct = data::asset::concepts();
  const YPlanes &y = c.y;
  const st::Span &sp = c.s;
  assert(sp.g.S == 1 && y.hd.n == 0 && y.gate);
  const rule::Hold hd = hold_on(rule::kHoldT1, sp.g);
  const size_t T = static_cast<size_t>(sp.T), A = static_cast<size_t>(sp.A), nl = bt.size();
  const size_t rc = r0_ + c.ck.d0, r_stat = r0_ + warm_;
  const size_t o = rc * A; // 块首在原料带上的格
  const st::Label lb = st::label_of(s.t1, nullptr, rc);
  const uint8_t *eo = s.eo.data() + o;
  const int t_lo = sp.t_lo, t_hi = sp.t_hi(), n_stat = t_hi - t_lo;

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
  const BasketBooks bb{bt, ct, s, in.data(), s.ind.data() + o, lb.m, weight, t_w, static_cast<int>(A)};
  st::book_rows(ex, sp, hd, lb, eo, bb, st::Impact{}, bs_.at(c.u0, 0, static_cast<int>(bb.size())));

  // 3. 画像: 个股七口 / 市值 / 余额 + 篮子按持仓权 (成员表 members ⇄ 随价漂移到当日收盘) 平均的七口
  const Leaf *lf[kPoolVals] = {};
  for (int m = 0; m < kPoolVals; ++m) {
    lf[m] = c.x.find(val_[m]);
    assert(lf[m] && "估值叶未钉在块上");
  }
  Ledger &bk = books[market::quote::kBasket], &sk = books[market::quote::kStock];
  const auto mcap = [&](size_t r, size_t a) { return static_cast<double>(s.mcap[r * A + a]); };
  ex.rows(n_stat, [&](int u0, int u1, int) {
    rule::Members hold;
    std::vector<double> cs_(nl), os(kPoolVals * nl), ow(kPoolVals * nl), xs(kPoolVals * nl), xw(kPoolVals * nl), mb(kMarginVals * nl), mn(kMarginVals * nl);
    for (int t = t_lo + u0; t < t_lo + u1; ++t) {
      const size_t u = static_cast<size_t>(c.u0 + t), r = r_stat + u, row = static_cast<size_t>(t) * A;
      for (size_t a = 0; a < A; ++a) {
        const double mc = mcap(r, a);
        if (!(mc > 0.0))
          continue;
        sk.pf.cap.v[a * ds_ + u] = static_cast<float>(mc);
        for (size_t j = 0; j < kMarginVals; ++j)
          if (const Leaf &f = *lf[kValRz + j]; f.m[row + a])
            sk.pf.bal[j].v[a * ds_ + u] = f.v[row + a];
        const double dy = r > 0 && mcap(r - 1, a) > 0.0 ? mcap(r - 1, a) : static_cast<double>(kNaN);
        for (int m = 0; m < kPoolVals; ++m)
          if (lf[m]->m[row + a])
            sk.pf.val[m].v[a * ds_ + u] = static_cast<float>(lf[m]->v[row + a] * (m == kValDy ? dy : 1.0) / mc);
      }
      if (u == 0 || r == 0)
        continue;
      members(*pk_, s.dates[r], hold);
      hold.scale([&](uint32_t a) { return s.rel(r - 1, r, a); });
      // 七口 = 个股七口的加权平均: val = 持仓权 (篮子自己的 Weight, 随价漂移), alt = 另一种权重 (篮子加权 → 等权 = 个股均值; 等权 → 加权 = 按市值);
      // 估值口个股不可算不计入; 两融口有市值的成员都计入, 非两融标的占比计 0, 成员全无余额 → NaN. 总市值 / 两融余额 = 成员不加权求和
      std::fill(cs_.begin(), cs_.end(), 0.0), std::fill(mb.begin(), mb.end(), 0.0), std::fill(mn.begin(), mn.end(), 0.0);
      std::fill(os.begin(), os.end(), 0.0), std::fill(ow.begin(), ow.end(), 0.0), std::fill(xs.begin(), xs.end(), 0.0), std::fill(xw.begin(), xw.end(), 0.0);
      for (size_t k = 0; k < hold.size(); ++k) {
        const uint32_t a = hold.id[k];
        const double mc = mcap(r, a);
        if (!(mc > 0.0))
          continue;
        double x[kPoolVals], bal[kMarginVals];
        bool ok[kPoolVals], has[kMarginVals];
        for (size_t m = 0; m < kPoolVals; ++m) {
          const float v = sk.pf.val[m].v[a * ds_ + u];
          ok[m] = std::isfinite(v) || margin_val(static_cast<int>(m));
          x[m] = std::isfinite(v) ? static_cast<double>(v) : 0.0;
        }
        for (size_t j = 0; j < kMarginVals; ++j) {
          const float v = sk.pf.bal[j].v[a * ds_ + u];
          has[j] = std::isfinite(v);
          bal[j] = has[j] ? static_cast<double>(v) : 0.0;
        }
        for (const rule::Members::Weight &e : hold.of(k)) {
          const double wx = bt.weight(e.key) == features::pool::kWeightCap ? 1.0 : mc;
          cs_[e.key] += mc;
          for (size_t m = 0; m < kPoolVals; ++m)
            if (ok[m]) {
              const size_t i = m * nl + e.key;
              os[i] += e.w * x[m], ow[i] += e.w, xs[i] += wx * x[m], xw[i] += wx;
            }
          for (size_t j = 0; j < kMarginVals; ++j) {
            const size_t i = j * nl + e.key;
            mb[i] += bal[j], mn[i] += has[j] ? 1.0 : 0.0;
          }
        }
      }
      for (size_t l = 0; l < nl; ++l) {
        if (!(cs_[l] > 0.0))
          continue;
        bk.pf.cap.v[l * ds_ + u] = static_cast<float>(cs_[l]);
        for (size_t j = 0; j < kMarginVals; ++j)
          if (const size_t i = j * nl + l; mn[i] > 0.0)
            bk.pf.bal[j].v[l * ds_ + u] = static_cast<float>(mb[i]);
        for (size_t m = 0; m < kPoolVals; ++m)
          if (const size_t i = m * nl + l; ow[i] > 0.0 && (!margin_val(static_cast<int>(m)) || mn[(m - kValRz) * nl + l] > 0.0)) {
            bk.pf.val[m].v[l * ds_ + u] = static_cast<float>(os[i] / ow[i]);
            bk.pf.alt[m].v[l * ds_ + u] = static_cast<float>(xs[i] / xw[i]);
          }
      }
    }
  });
  F.progress.publish(1);
  return Rc::Ok;
}

void BasketPass::finish(const Job &j) {
  const int nl = static_cast<int>(features::pool::basket_table().size());
  static_cast<BookLines &>(books[market::quote::kBasket]) = bs_.books(0, nl);
  static_cast<BookLines &>(books[market::quote::kStock]) = bs_.books(nl, j.A());
  bs_ = BookSink{};
}

} // namespace alpha::engine
