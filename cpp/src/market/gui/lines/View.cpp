#include "market/gui/lines/View.hpp"

#include "alpha/factors/Table.hpp"       // hold_desc
#include "data/fund/Axis.hpp"            // asset_axis (成分行代码)
#include "features/pool/Basket.hpp"      // basket_table
#include "lib/base/thread/Epoch.hpp"     // Epochal (行 id 反查表)
#include "lib/base/thread/Exec.hpp"      // ForkJoin (缺的线并行现算)
#include "lib/base/time/Date.hpp"        // index (日轴查询)
#include "lib/math/stat/Stat.hpp"        // quantile (等值线界)
#include "market/quote/base/Foreign.hpp" // 外盘品种表

#include <algorithm>
#include <array>
#include <bitset>
#include <cassert>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <iterator>
#include <map>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace market::gui {

namespace {

// 有行情键的行 id 的各类前缀 (见 row_id) + 篮子的权重后缀 [Weight]
constexpr const char *kWeightId[features::pool::kWeights] = {"", "_cap"};
constexpr std::string_view kBasketId = "pf_", kStockId = "stk_", kForeignId = "fx_", kAccountId = "account";

// 行名主体的显示宽上限 (格: ASCII 1, 其余 2): 超出 → 截到 kNameCells − 2 格补 "…" (表 / 图例 / 线尾同用; 全名进悬停)
constexpr int kNameCells = 14;
std::string clip_name(const std::string &s) {
  int w = 0;
  size_t cut = 0;
  for (size_t i = 0; i < s.size();) {
    const unsigned char c = static_cast<unsigned char>(s[i]);
    i += c < 0x80 ? 1 : c < 0xE0 ? 2
                    : c < 0xF0   ? 3
                                 : 4;
    w += c < 0x80 ? 1 : 2;
    if (w <= kNameCells - 2)
      cut = i;
  }
  return w <= kNameCells ? s : s.substr(0, cut) + "…";
}

// ---- 行配色 (配色组一起, 见 LinesDerived::group): 相似度 s = max(成员重合, 残差相关), 平方距离 2 (1 − s) 上 Ward 树定叶序;
//      叶序相邻两行的色相差 ∝ 它们在树上分开处两侧的平均距离 (1 − s), 累加后铺满色环的前 kArc (首尾不相接) ----
constexpr size_t kSimDays = 60; // 残差相关取日并集轴末几日的日收益
constexpr size_t kSimMin = 20;  // 两行共同有收益的日数下限 (不足 → 相关记 0)
constexpr float kArc = 0.85f;   // 色相铺开的弧长 (整环 = 1)

// 线 c 在日并集轴 [lo, lo + n) 各日的日收益 (日末视图逐日比 − 1; 不可算 = NaN)
std::vector<double> rets_of(const Line &c, size_t lo, size_t n) {
  std::vector<double> r(n);
  for (size_t k = 0; k < n; ++k) {
    const int d = static_cast<int>(lo + k);
    const double a = c.end(d), b = c.end(d + 1);
    r[k] = a > 0 && b > 0 ? b / a - 1.0 : kNaN;
  }
  return r;
}
// r 对 m 在共同日上回归 (带截距) 的残差 (共同日外 NaN); 共同日不足 kSimMin → 全 NaN
void residual(std::vector<double> &r, const std::vector<double> &m) {
  double n = 0, sr = 0, sm = 0, srm = 0, smm = 0;
  for (size_t k = 0; k < r.size(); ++k)
    if (std::isfinite(r[k]) && std::isfinite(m[k]))
      ++n, sr += r[k], sm += m[k], srm += r[k] * m[k], smm += m[k] * m[k];
  const double vm = n >= kSimMin ? smm - sm * sm / n : 0.0;
  if (!(vm > 0)) {
    std::fill(r.begin(), r.end(), kNaN);
    return;
  }
  const double b = (srm - sr * sm / n) / vm, a = (sr - b * sm) / n;
  for (size_t k = 0; k < r.size(); ++k)
    r[k] = std::isfinite(r[k]) && std::isfinite(m[k]) ? r[k] - a - b * m[k] : kNaN;
}
// 两条残差在共同日上的相关 (残差已零均值); 共同日不足 kSimMin / 无波动 → 0
double corr(const std::vector<double> &a, const std::vector<double> &b) {
  size_t n = 0;
  double ab = 0, aa = 0, bb = 0;
  for (size_t k = 0; k < a.size(); ++k)
    if (std::isfinite(a[k]) && std::isfinite(b[k]))
      ++n, ab += a[k] * b[k], aa += a[k] * a[k], bb += b[k] * b[k];
  return n >= kSimMin && aa > 0 && bb > 0 ? ab / std::sqrt(aa * bb) : 0.0;
}

// Ward 连接 (最近邻链, O(n²)): 平方距离 dist [n × n] 就地改写 → n − 1 次合并 (两簇各取一成员 a / b, 合并高 h), 按 h 升序.
// 合并代价 = 簇内平方和的增量, 偏好大小相近的簇 (不会一簇吞掉大半)
struct Merge {
  size_t a, b;
  double h;
};
std::vector<Merge> ward_linkage(std::vector<double> &dist, size_t n) {
  std::vector<size_t> size(n, 1), chain;
  std::vector<uint8_t> live(n, 1);
  std::vector<Merge> ms;
  while (ms.size() + 1 < n) {
    if (chain.empty())
      chain.push_back(static_cast<size_t>(std::find(live.begin(), live.end(), 1) - live.begin()));
    const size_t a = chain.back(), p = chain.size() > 1 ? chain[chain.size() - 2] : n;
    size_t b = p; // 同距优先链上前一个 (否则可能来回不收)
    for (size_t c = 0; c < n; ++c)
      if (live[c] && c != a && (b == n || dist[a * n + c] < dist[a * n + b]))
        b = c;
    if (b != p) {
      chain.push_back(b);
      continue;
    }
    chain.resize(chain.size() - 2);
    ms.push_back({a, b, dist[a * n + b]});
    const double wa = static_cast<double>(size[a]), wb = static_cast<double>(size[b]), dab = dist[a * n + b];
    for (size_t c = 0; c < n; ++c)
      if (live[c] && c != a && c != b) {
        const double wc = static_cast<double>(size[c]);
        dist[b * n + c] = dist[c * n + b] = ((wa + wc) * dist[a * n + c] + (wb + wc) * dist[b * n + c] - wc * dab) / (wa + wb + wc);
      }
    size[b] += size[a], live[a] = 0;
  }
  std::stable_sort(ms.begin(), ms.end(), [](const Merge &x, const Merge &y) { return x.h < y.h; });
  return ms;
}

// 配色组 (kGroupDefs::paint) 各行定色相 (见上); 因子没到齐 / 价格指数未就绪 / 日轴不足两日 → 全不定色 (灰, 免得边算边跳).
// 配色来源 (LinesPaintKey) 同上一份 o → 按 id 照搬
void paint(LinesDerived &d, const LinesDerived &o) {
  std::vector<LinesRow *> rs;
  size_t market = SIZE_MAX; // 全A.加 (残差的基准)
  LinesPaintKey &key = d.paint;
  for (int g = 0; g < kRowGroups; ++g)
    if (kGroupDefs[g].paint)
      for (const int i : d.group[g]) {
        LinesRow &r = d.rows[static_cast<size_t>(i)];
        if (r.ref.is(quote::kBasket) && r.ref.key == features::pool::basket_table().at_pool(features::store::kAllAPool[features::pool::kWeightCap]))
          market = rs.size();
        rs.push_back(&r);
        key.rows.emplace_back(r.id, r.line[kIdeal].get());
        r.hue = kNaN;
      }
  const size_t n = rs.size(), D = d.dates().size();
  assert(market < n);
  const quote::Census *bt = d.census();
  key.census = bt;
  key.ready = d.n_wait == 0 && bt && D >= 2;
  if (key == o.paint) {
    for (LinesRow *r : rs)
      r->hue = o.row(o.at(r->id)).hue;
    return;
  }
  if (!key.ready)
    return;

  const size_t T = std::min(kSimDays, D - 1), lo = D - T;
  const std::vector<double> m = rets_of(*rs[market]->line[kIdeal], lo, T);
  std::vector<std::vector<double>> res(n); // [行] 残差日收益
  for (size_t i = 0; i < n; ++i) {
    res[i] = rets_of(*rs[i]->line[kIdeal], lo, T);
    residual(res[i], m);
  }
  std::fill(res[market].begin(), res[market].end(), kNaN); // 自身对自身回归无残差
  const size_t K = bt->members.size();
  assert(bt->overlap.size() == K * K);
  std::vector<double> far(n * n, 0.0); // [行 × 行] 1 − s
  for (size_t i = 0; i < n; ++i)
    for (size_t j = i + 1; j < n; ++j) {
      double s = corr(res[i], res[j]);
      if (const quote::Ref &a = rs[i]->ref, &b = rs[j]->ref; a.is(quote::kBasket) && b.is(quote::kBasket))
        s = std::max(s, static_cast<double>(bt->overlap[a.key * K + b.key]));
      far[i * n + j] = far[j * n + i] = 1.0 - s;
    }

  // Ward 树: 结点 < n = 叶, n + k = 第 k 次合并; 子先于父 ⇒ 按号自底向上数叶数, 自顶向下定各结点叶段起点 (叶序 = 先左子后右子)
  std::vector<double> sq(n * n);
  std::transform(far.begin(), far.end(), sq.begin(), [](double x) { return 2.0 * x; });
  const std::vector<Merge> ms = ward_linkage(sq, n);
  std::vector<size_t> up(n), node(n);
  std::iota(up.begin(), up.end(), 0), std::iota(node.begin(), node.end(), 0);
  const auto find = [&](size_t x) {
    while (up[x] != x)
      x = up[x] = up[up[x]];
    return x;
  };
  std::vector<std::array<size_t, 2>> kids; // [结点 − n] 两子
  for (const Merge &mg : ms) {
    const size_t a = find(mg.a), b = find(mg.b);
    kids.push_back({node[a], node[b]});
    up[a] = b, node[b] = n + kids.size() - 1;
  }
  const size_t N = 2 * n - 1;
  std::vector<size_t> n_leaves(N, 1), at(N, 0); // [结点] 叶数 / 叶段起点
  for (size_t x = n; x < N; ++x)
    n_leaves[x] = n_leaves[kids[x - n][0]] + n_leaves[kids[x - n][1]];
  for (size_t x = N; x-- > n;)
    at[kids[x - n][0]] = at[x], at[kids[x - n][1]] = at[x] + n_leaves[kids[x - n][0]];
  std::vector<size_t> leaf(n); // [叶序] 行
  for (size_t i = 0; i < n; ++i)
    leaf[at[i]] = i;
  // 叶序第 k / k + 1 行之间的间隔 = 在 k + 1 处分开左右两子的那个结点的两侧平均 1 − s (各对行只在其最近公共祖先处算一次, 共 O(n²))
  std::vector<double> t(n, 0.0); // [叶序] 累加位置
  for (size_t x = n; x < N; ++x) {
    const size_t l0 = at[x], l1 = l0 + n_leaves[kids[x - n][0]], l2 = l0 + n_leaves[x];
    double sum = 0;
    for (size_t p = l0; p < l1; ++p)
      for (size_t q = l1; q < l2; ++q)
        sum += far[leaf[p] * n + leaf[q]];
    t[l1] = sum / static_cast<double>((l1 - l0) * (l2 - l1));
  }
  for (size_t k = 1; k < n; ++k)
    t[k] += t[k - 1];
  const double span = t[n - 1];
  for (size_t i = 0; i < n; ++i)
    rs[i]->hue = span > 0 ? kArc * static_cast<float>(t[at[i]] / span) : 0.0f;
}

// src (升序) 各日在 axis (升序) 上的 lower_bound 下标 (双指针)
std::vector<size_t> days_on(const std::vector<base::Ymd> &axis, const std::vector<base::Ymd> &src) {
  std::vector<size_t> di(src.size());
  size_t j = 0;
  for (size_t i = 0; i < src.size(); ++i) {
    while (j < axis.size() && axis[j] < src[i])
      ++j;
    di[i] = j;
  }
  return di;
}

// ---- 线的来路 (两种线源: 腿集合成 mix / 价格指数 levels): 源 → 点位 Levels → project (日并集轴) → Line ----
// 源点位: 点 i 在日 date[i] 的槽 slot[i], 点位 lv[i]; 首点 = 首日日界 (槽 kEdge) 上的起点 (前收)
struct Levels {
  std::vector<base::Ymd> date;
  std::vector<double> slot, lv;
  void push(base::Ymd d, double s, double v) { date.push_back(d), slot.push_back(s), lv.push_back(v); }
};

// 腿 (Realize 已实现口径, 与池指数对齐): 行 t 的净增量 (BookLines::net: 毛 − Fee::cost(该期流水, 账的口径段)) / 增仓量
struct LedgerLine {
  const alpha::app::PortfolioLedger &b;
  int line;
  LedgerLine(const LinesLeg &lg) : b(*lg.b), line(static_cast<int>(lg.line)) {}
  double inc(size_t t, const rule::Fee &f) const { return b.net(line, static_cast<int>(t), f, b.amount); }
  double buy(size_t t) const { return b.flow_of(rule::kFlowBuy, static_cast<size_t>(line))[t]; }
};

// 腿集合成 (线源 s 的 legs, 费率 fee): 稠密格 [日并集轴][M] (M = 各腿层的行末槽之并; 行末分钟经 row_slot, 竞价段并入首根), 腿的行 t 落进 (所在日, 行末槽) 的格;
//   腿的日在轴范围外 → 弃, 范围内而轴上没有 → 整日并进下一个轴上的日的该腿首格 (同 project: 收益并进下一个轴上的日);
//   净值约定同 lib/rule/Label.hpp 协议表 2 (日内求和, 跨日复利): 一腿一日的路径 = 并入的轴外日逐日复利 × (1 + 当日行增量的累计和) − 1,
//   跨腿按份额 1 / 当日有数据的腿数加和 ⇒ 一腿 = 该账线自身 (与 Inspect Realize 的日净值同一口径)
// 点位 = 首个有增量的格所在日首根前的起点 1, 各日 = 前日末点位 × (1 + 当日至该格的累计组合收益); 年换手 = 增仓量同份额累加到日, 自首个有增仓的日起在有腿的日上的日均 × 每年交易日
struct Mix {
  Levels lv;
  double turn = kNaN; // 倍/年; 无增仓 = NaN
};
Mix mix(const std::vector<base::Ymd> &axis, const LineSrc &s, const rule::Fee &fee) {
  const std::vector<LinesLeg> &legs = s.legs;
  const size_t D = axis.size();
  assert(D > 0);
  // 腿层 g 的行 ts → 槽
  const auto slot_of = [](const factor::Geo &g, int ts) { return static_cast<size_t>(row_slot(static_cast<size_t>(g.minute(ts)))); };
  std::array<int, kSlots> col; // [槽] 格列 (−1 = 无腿在此收行)
  col.fill(-1);
  for (const LinesLeg &lg : legs) {
    const factor::Geo g = factor_level(lg.b->lv).geo();
    for (int ts = 0; ts < g.S; ++ts)
      col[slot_of(g, ts)] = 0;
  }
  std::vector<int> slots; // [格列] 槽
  for (size_t m = 0; m < col.size(); ++m)
    if (col[m] == 0)
      col[m] = static_cast<int>(slots.size()), slots.push_back(static_cast<int>(m));
  const size_t M = slots.size(), X = D * M;
  std::vector<std::vector<size_t>> dix(legs.size()); // [腿][腿的日] → 并入的轴日 (SIZE_MAX = 范围外)
  std::vector<int> n_act(D, 0);                      // [轴日] 当日有数据的腿数
  for (size_t q = 0; q < legs.size(); ++q) {
    const std::vector<base::Ymd> &ds = legs[q].b->dates;
    dix[q] = days_on(axis, ds);
    for (size_t i = 0, last = SIZE_MAX; i < ds.size(); ++i) {
      size_t &d = dix[q][i];
      if (ds[i] < axis.front() || ds[i] > axis.back()) {
        d = SIZE_MAX;
      } else if (d != last) {
        ++n_act[d];
        last = d;
      }
    }
  }
  std::vector<double> acc(X, 0.0); // [格] 份额加权的当日累计组合收益增量 (同日各格之和 = 当日组合收益)
  std::vector<uint8_t> hit(X, 0);
  std::vector<double> buy(D, 0.0);
  for (size_t q = 0; q < legs.size(); ++q) {
    const alpha::app::PortfolioLedger &b = *legs[q].b;
    const factor::Geo g = factor_level(b.lv).geo();
    const size_t S = static_cast<size_t>(g.S);
    assert(static_cast<size_t>(b.ret.P) == b.dates.size() * S);
    const LedgerLine bl(legs[q]);
    size_t cur = SIZE_MAX; // 在攒的轴日
    double pend = 1.0;     // 本腿并入该轴日的轴外日的复利乘数
    for (size_t i = 0; i < b.dates.size(); ++i) {
      const size_t d = dix[q][i];
      if (d == SIZE_MAX)
        continue;
      if (d != cur)
        cur = d, pend = 1.0;
      const double k = 1.0 / n_act[d];
      if (axis[d] != b.dates[i]) { // 轴外日: 整日一笔并进该轴日的本腿首格
        double day = 0.0;
        for (size_t ts = 0; ts < S; ++ts)
          day += bl.inc(i * S + ts, fee), buy[d] += bl.buy(i * S + ts) * k;
        const size_t c = d * M + static_cast<size_t>(col[slot_of(g, 0)]);
        acc[c] += k * pend * day, hit[c] = 1;
        pend *= 1.0 + day;
        continue;
      }
      for (size_t ts = 0; ts < S; ++ts) {
        const size_t t = i * S + ts, c = d * M + static_cast<size_t>(col[slot_of(g, static_cast<int>(ts))]);
        acc[c] += k * pend * bl.inc(t, fee), hit[c] = 1;
        buy[d] += bl.buy(t) * k;
      }
    }
  }
  Mix o;
  size_t c0 = 0;
  while (c0 < X && !hit[c0])
    ++c0;
  if (c0 < X) {
    o.lv.push(axis[c0 / M], kEdge, 1.0);
    double base = 1.0;
    for (size_t d = c0 / M; d < D; ++d) {
      double cum = 0.0;
      for (size_t m = 0; m < M; ++m)
        if (const size_t c = d * M + m; hit[c]) {
          cum += acc[c];
          o.lv.push(axis[d], static_cast<double>(slots[m]), base * (1.0 + cum));
        }
      base *= 1.0 + cum;
    }
  }
  size_t d0 = 0;
  while (d0 < D && !(buy[d0] > 0))
    ++d0;
  if (d0 < D) {
    double sum = 0.0;
    size_t days = 0;
    for (size_t d = d0; d < D; ++d)
      sum += buy[d], days += n_act[d] > 0;
    o.turn = rule::per_year(sum, static_cast<double>(days));
  }
  return o;
}
// 点位 s 之后接全史 k 在日 after 之后的各根: 点位 × 收 / 前收 (前收链; 个股 = 后复权, 篮子点位本已接续 ⇒ 即收盘)
void chain(Levels &s, const quote::Series &k, base::Ymd after) {
  assert(!s.lv.empty());
  const auto it = std::ranges::upper_bound(k.daily, after, {}, &quote::Candle::date);
  for (auto c = it; c != k.daily.end(); ++c) {
    assert(c->ref > 0 && "前收链: 接续的日根须有前收");
    s.push(c->date, kLastSlot, s.lv.back() * c->close / c->ref);
  }
}
// 全史: 起点 = 首根前收 (无 → 首根收盘) + 首根收盘, 其后接前收链
Levels levels(const quote::Series &k) {
  Levels s;
  if (k.daily.empty())
    return s;
  const quote::Candle &c0 = k.daily.front();
  s.push(c0.date, kEdge, c0.ref > 0 ? c0.ref : c0.close);
  s.push(c0.date, kLastSlot, c0.close);
  chain(s, k, c0.date);
  return s;
}

// 点位 s → 日并集轴 axis 上的线 (见 Line): 只取 axis 范围内的点; 首个取到的点不是起点 → 补其前一点为起点 (所在日首根前);
// 不在轴上的日只差点位, 收益自然并进下一个轴上的日. 同时建日末视图
Line project(const std::vector<base::Ymd> &axis, const Levels &s) {
  Line c;
  if (axis.empty())
    return c;
  const std::vector<size_t> di = days_on(axis, s.date);
  std::vector<int> day; // [点] 所在日
  const auto push = [&](size_t d, double m, size_t i) {
    c.x.push_back(slot_x(d, m)), c.y.push_back(s.lv[i]), day.push_back(static_cast<int>(d));
  };
  for (size_t i = 0; i < s.date.size(); ++i) {
    if (s.date[i] < axis.front() || s.date[i] > axis.back())
      continue;
    if (c.x.empty() && s.slot[i] >= 0) {
      assert(i > 0);
      push(di[i], kEdge, i - 1);
    }
    if (axis[di[i]] == s.date[i])
      push(di[i], s.slot[i], i);
  }
  if (c.x.empty())
    return c;
  c.f = day.front();
  c.l = c.x.size() > 1 ? day.back() : c.f - 1;
  const size_t n = static_cast<size_t>(c.l - c.f + 2);
  c.e.assign(n, kNaN);
  for (size_t j = 0; j < c.x.size(); ++j)
    c.e[j == 0 ? 0 : static_cast<size_t>(day[j] - c.f + 1)] = c.y[j];
  c.d.assign(n, rule::Daily{});
  for (size_t k = 1; k < n; ++k) {
    if (std::isnan(c.e[k]))
      c.e[k] = c.e[k - 1];
    const double r = c.e[k - 1] > 0 ? c.e[k] / c.e[k - 1] - 1.0 : 0.0;
    c.d[k] = c.d[k - 1];
    c.d[k].add(r);
  }
  return c;
}

// 线 c (日末视图已建) 的点换成日内形 m: 各日以当日末点为锚, 锚 = 末点所在槽及以前的末个有根槽, 该日各有根槽 (至锚) 的点位 = 末点 × 收 / 锚处收;
// m 无该日 / 锚前无根 → 该日照留原点. 起点 (前收) 与各日末点不动 ⇒ 日末视图不变, 切片的 base 仍落在点上
void intraday(const std::vector<base::Ymd> &axis, const quote::Series &m, Line &c) {
  if (c.x.size() < 2)
    return;
  std::vector<double> x{c.x[0]}, y{c.y[0]};
  for (size_t j = 1, e = 1; j < c.x.size(); j = e) {
    const int k = c.day(j);
    while (e < c.x.size() && c.day(e) == k)
      ++e;
    const size_t i = m.find(axis[static_cast<size_t>(k)]);
    const auto close = [&](int s) { return m.close(i, s); };
    int a = i < m.daily.size() && m.has(i) ? slot_at(c.x[e - 1]) : -1;
    while (a >= 0 && !(close(a) > 0))
      --a;
    if (a < 0) {
      x.insert(x.end(), c.x.begin() + static_cast<std::ptrdiff_t>(j), c.x.begin() + static_cast<std::ptrdiff_t>(e));
      y.insert(y.end(), c.y.begin() + static_cast<std::ptrdiff_t>(j), c.y.begin() + static_cast<std::ptrdiff_t>(e));
      continue;
    }
    const double ly = c.y[e - 1], la = close(a);
    for (int s = 0; s <= a; ++s)
      if (const double v = close(s); v > 0)
        x.push_back(slot_x(static_cast<size_t>(k), static_cast<double>(s))), y.push_back(ly * (v / la));
  }
  c.x = std::move(x), c.y = std::move(y);
}
// 线 c 各日的 首 / 低 / 高 / 末 点下标 (见 Line::lod)
std::vector<uint32_t> day_lod(const Line &c) {
  std::vector<uint32_t> o;
  for (size_t j = 0, e = 0; j < c.x.size(); j = e) {
    const int k = c.day(j);
    size_t lo = j, hi = j;
    for (e = j + 1; e < c.x.size() && c.day(e) == k; ++e) {
      if (c.y[e] < c.y[lo])
        lo = e;
      if (c.y[e] > c.y[hi])
        hi = e;
    }
    std::array<size_t, 4> q{j, lo, hi, e - 1};
    std::ranges::sort(q);
    for (size_t i = 0; i < q.size(); ++i)
      if (i == 0 || q[i] != q[i - 1])
        o.push_back(static_cast<uint32_t>(q[i]));
  }
  return o;
}

// 线源 s 的历史段 → 日并集轴 axis 上的线: 价格 = 点位直投; 腿集 = mix 合成 (费率 fee, 带年换手), 有价格则接在其后再投;
// 带日内形 → 各日换成分钟 (intraday) + 日抽样 (day_lod); 无源 / 日轴空 → 空线
Line build_line(const std::vector<base::Ymd> &axis, const LineSrc &s, const rule::Fee &fee) {
  if (axis.empty() || (!s.price && s.legs.empty()))
    return {};
  Line c;
  if (s.legs.empty()) {
    c = project(axis, levels(*s.price));
  } else {
    Mix m = mix(axis, s, fee);
    if (s.price && !m.lv.lv.empty())
      chain(m.lv, *s.price, m.lv.date.back());
    c = project(axis, m.lv);
    c.turn = m.turn;
  }
  if (s.minutes) {
    intraday(axis, *s.minutes, c);
    c.lod = day_lod(c);
  }
  return c;
}
// 线 c 接当日 y 于日轴第 k 日 (y 接得上日脊 ⇒ c 止于 k 之前; 外盘挂本轴, 末日并进 k 则无尾) 的尾: 锚 = 末点, 点位 = 锚 × 收 / 前收; minutes = 各有根 / 估值槽一点 (同日内形),
// 否则此刻 (末个有根 / 估值槽; 都无 = 末根) 一点. 空线 / 无前收 → 无尾
LineTail tail_of(const Line &c, size_t k, const quote::Day &y, bool minutes) {
  LineTail o;
  if (c.e.empty() || !(y.candle.ref > 0))
    return o;
  if (c.l >= static_cast<int>(k)) { // 外盘本轴的末日可并进日轴的当日 (不在轴上的日并进其后首个轴日): 无尾
    assert(y.bars.axis != quote::AxisId::A);
    return o;
  }
  assert(!minutes || y.bars.axis == quote::AxisId::A);
  o.k = static_cast<int>(k);
  const double a = c.y.back() / y.candle.ref;
  const quote::Bars &b = y.bars;
  const quote::SlotBits at = b.has | b.guess;
  int last = kLastSlot;
  while (y.bars.axis == quote::AxisId::A && last >= 0 && !at[static_cast<size_t>(last)]) // 别的轴的槽不在日轴格上: 此刻一点落在末格
    --last;
  if (minutes && last >= 0) {
    for (int s = 0; s <= last; ++s)
      if (at[static_cast<size_t>(s)])
        o.x.push_back(slot_x(k, s)), o.y.push_back(a * b.cell[static_cast<size_t>(s)].close), o.est.push_back(b.guess[static_cast<size_t>(s)]);
  } else {
    o.x.push_back(slot_x(k, last >= 0 ? last : kLastSlot)), o.y.push_back(a * y.candle.close), o.est.push_back(last >= 0 && b.guess[static_cast<size_t>(last)]);
  }
  o.r = c.e.back() > 0 ? o.y.back() / c.e.back() - 1.0 : 0.0;
  return o;
}
// 账 b 线键 key 的腿; 账空 / 不在 → 空腿
LinesLeg leg_of(const std::shared_ptr<const alpha::app::PortfolioLedger> &b, uint32_t key) {
  if (!b)
    return {};
  const size_t line = b->line_of(key);
  return line < b->lines() ? LinesLeg{b.get(), line} : LinesLeg{};
}
// 一腿的腿集 (空腿 → 空集)
std::vector<LinesLeg> legs_of(const LinesLeg &lg) { return lg.b ? std::vector<LinesLeg>{lg} : std::vector<LinesLeg>{}; }

// ---- 行 (两种构造互为对仗: 有行情键 push_quote ↔ 无行情键 push_book): 行名等每次现拼 (各组一个取名), 线源每次现定;
//      线按线源取 (build_lines) ----
// 行 r (线源已定) 进组 g: 落进扁平表, 登记组与 index
void push(LinesDerived &d, int g, LinesRow r) {
  const int i = static_cast<int>(d.rows.size());
  r.g = g;
  [[maybe_unused]] const bool fresh = d.index.emplace(r.id, i).second;
  assert(fresh && "行 id 唯一");
  d.group[g].push_back(i);
  d.rows.push_back(std::move(r));
}

// 建线的池 (只在派生里用; 派生只在界面线程 ⇒ 不重入)
base::exec::ForkJoin &line_pool() {
  static base::exec::ForkJoin p(base::exec::hw());
  return p;
}
// 各行的线按线源取 (同源即同一条): 上一份 o 的缓存里有且日轴 / 费率不变 → 沿用, 否则并行现算 (各线互不相干)
void build_lines(LinesDerived &d, const LinesDerived &o) {
  const bool keep = o.axis && d.dates() == o.dates() && d.fee == o.fee;
  std::vector<std::pair<const LineSrc *, std::shared_ptr<const Line> *>> todo;
  for (const LinesRow &r : d.rows)
    for (const LineSrc &s : r.src)
      if (const auto [it, fresh] = d.lines.try_emplace(s); fresh) {
        if (const auto was = o.lines.find(s); keep && was != o.lines.end())
          it->second = was->second;
        else
          todo.emplace_back(&it->first, &it->second);
      }
  line_pool().tasks(static_cast<int>(todo.size()), [&](int i, int) {
    const auto [s, c] = todo[static_cast<size_t>(i)];
    *c = std::make_shared<const Line>(build_line(d.dates(), *s, d.fee));
  });
  for (LinesRow &r : d.rows)
    for (int l = 0; l < kPairLines; ++l)
      r.line[l] = d.lines.at(r.src[l]);
}

// 算成的因子 [items 序] 的条目; 其账进 d.books (同序), 计数写进 d, 日并集轴 (各账日的并) 写进 ax
std::vector<const alpha::portfolios::PortfolioItem *> ready_of(const std::vector<alpha::portfolios::PortfolioItem> &items, const alpha::app::PortfolioResult &res, LinesAxis &ax, LinesDerived &d) {
  std::vector<const alpha::portfolios::PortfolioItem *> its;
  for (const alpha::portfolios::PortfolioItem &it : items) {
    if (!it.missing.empty())
      continue;
    const auto b = res.factors.find(it.e.key());
    if (b == res.factors.end()) {
      ++d.n_wait;
      continue;
    }
    if (!b->second->error.empty()) {
      ++d.n_err;
      continue;
    }
    ++d.n_ready;
    its.push_back(&it);
    d.books.push_back(b->second);
    ax.dates.insert(ax.dates.end(), b->second->dates.begin(), b->second->dates.end());
  }
  std::sort(ax.dates.begin(), ax.dates.end());
  ax.dates.erase(std::unique(ax.dates.begin(), ax.dates.end()), ax.dates.end());
  return its;
}

// 行情两类的账 (同有同无, 同日轴; 没算成 → 空) → ax, 价格库的发布 + 当日 → d;
// 日轴并入账日与日脊 (两类同一条), 当日 (接得上日脊才给) 再并其日; 日轴 → 两类账的行 (val_at)
void bind_quotes(const alpha::app::PortfolioResult &res, const std::shared_ptr<const quote::PriceView> &view, base::Ymd live, LinesAxis &ax, LinesDerived &d) {
  const alpha::app::PortfolioLedger *s = res.quotes[quote::kStock].get(), *b = res.quotes[quote::kBasket].get();
  assert(!s == !b && (!b || (s->error == b->error && s->dates == b->dates)));
  if (b && b->error.empty())
    ax.quotes = res.quotes;
  d.view = view;
  d.live = live;
  const auto join = [&](const std::vector<base::Ymd> &ds) {
    std::vector<base::Ymd> u;
    std::ranges::set_union(ax.dates, ds, std::back_inserter(u));
    ax.dates = std::move(u);
  };
  if (ax.quotes[quote::kBasket])
    join(b->dates);
  if (d.view)
    join(*d.view->dates);
  if (live)
    join({live});
  ax.val_at.assign(ax.dates.size(), -1);
  if (ax.quotes[quote::kBasket]) {
    const std::vector<base::Ymd> &hd = b->dates;
    const std::vector<size_t> di = days_on(hd, ax.dates);
    for (size_t k = 0; k < ax.dates.size(); ++k)
      if (di[k] < hd.size() && hd[di[k]] == ax.dates[k])
        ax.val_at[k] = static_cast<int32_t>(di[k]);
  }
}

// ---- 各组的取名 (名 + 行情键; 见头文件): 篮子线 ↔ 个股, 因子条目 ↔ 组合 ----
LinesRow basket_row(size_t b) {
  const features::pool::BasketTable &bt = features::pool::basket_table();
  const std::string suf = features::pool::weight_suffix(bt.weight(b));
  LinesRow r;
  r.ref = {quote::kBasket, static_cast<uint32_t>(b)};
  r.id = row_id(r.ref);
  r.en = bt.code(b);
  r.hover = r.en + "  " + bt.name(b);
  if (bt.group(b) == features::pool::kGroupPool)
    r.pool = bt.pool_of(b);
  r.cn = r.tag = clip_name(bt.stem(b)) + suf;
  return r;
}

// 成分股的名: 简称 (无档案 / 无简称 → 代码)
std::string stock_name(const data::asset::StockInfos &infos, uint32_t id) {
  if (id < infos.size() && infos[id].known && !infos[id].name.empty())
    return infos[id].name;
  return data::fund::asset_axis().code(id);
}
// 成分行的悬停: 名 + 代码 / 权占比 (share, 名 label: 篮子 = 权占比, 账户 = 仓位; NaN = 不在展开行里) / 行业 / 估值
std::string stock_hover(const data::asset::StockInfos &infos, uint32_t id, double share, const char *label) {
  const auto num = [](const char *label, double v, const char *fmt) {
    char s[48];
    if (std::isfinite(v))
      std::snprintf(s, sizeof(s), fmt, label, v);
    else
      std::snprintf(s, sizeof(s), "%s -", label);
    return std::string(s);
  };
  std::string h = stock_name(infos, id) + " " + data::fund::asset_axis().code(id) + "\n• " + num(label, 100.0 * share, "%s %.2f%%");
  if (id < infos.size() && infos[id].known) {
    const data::asset::StockInfo &s = infos[id];
    h += "\n• 行业 " + (s.ind_name.empty() ? std::string("-") : s.ind_name) + (s.st ? " · ST" : "");
    h += "\n• " + num("总市值", s.mcap, "%s %.0f亿") + "  " + num("PE", s.pe_ttm, "%s %.1f") + "  " + num("PB", s.pb_mrq, "%s %.2f") + "  " +
         num("PS", s.ps_ttm, "%s %.2f") + "  " + num("PCF", s.pcf_ttm, "%s %.1f") + "  " + num("DY1", s.dy1y, "%s %.2f%%");
  }
  return h;
}
// 自带色相的行 (成分 = 全局 id / 外盘 = 品种号) 按号 k 黄金角散开, 起点 from (两组错开)
float golden(size_t k, double from) {
  const double h = from + static_cast<double>(k) * 0.6180339887498949;
  return static_cast<float>(h - std::floor(h));
}
// 个股 id 的行; share = 在展开行里的权占比 (名 label; NaN = 不在)
LinesRow stock_row(const data::asset::StockInfos &infos, uint32_t id, double share, const char *label) {
  LinesRow r;
  r.ref = {quote::kStock, id};
  r.id = row_id(r.ref);
  r.en = data::fund::asset_axis().code(id);
  r.tag = stock_name(infos, id);
  r.cn = clip_name(r.tag);
  r.hover = stock_hover(infos, id, share, label);
  r.hue = golden(id, 0.0);
  return r;
}
// 因子条目 it (账 b) 的行
LinesRow factor_row(const alpha::portfolios::PortfolioItem &it, const alpha::app::PortfolioLedger &b) {
  LinesRow r;
  r.id = it.e.key();
  r.en = std::filesystem::path(it.e.file).stem().string();
  r.cn = clip_name(it.name_cn);
  r.tag = it.name_en + " " + hold_name(it.e.hold);
  r.hover = r.en + "  " + it.name_cn + "\n• " + it.e.pool + " " + factor_level(it.e.lv).name + "\n• " + alpha::factors::hold_desc(it.e.hold, it.e.lv) +
            "\n• 冲击 " + amount_name(b.amount) + "\n• 规范串 " + it.e.expr;
  return r;
}
// 组合 name 的行
LinesRow strat_row(const std::string &name) {
  LinesRow r;
  r.id = "pf_strat";
  r.en = name, r.cn = "缓冲多头";
  r.tag = r.hover = name;
  return r;
}
// 外盘行 (品种表第 k 个)
LinesRow foreign_row(size_t k) {
  const quote::ForeignDef &f = quote::kForeignDefs[k];
  LinesRow r;
  r.ref = {quote::kForeign, static_cast<uint32_t>(k)};
  r.id = row_id(r.ref);
  r.en = f.code;
  r.cn = r.tag = f.cn;
  r.hover = std::string(f.cn) + " " + f.code + "\n• " + f.full + "\n• " + f.top + "." + f.sub + " · " + f.house + " (" + f.exch + ") · " + f.form + " · " + f.adj;
  r.hue = golden(k, 0.5);
  return r;
}

// 账户行 (账户 0)
constexpr float kAccountHue = 0.15f;
LinesRow account_row(const std::string &hover) {
  LinesRow r;
  r.ref = {quote::kAccount, 0};
  r.id = row_id(r.ref);
  r.en = "account", r.cn = r.tag = "账户";
  r.hover = hover;
  r.hue = kAccountHue;
  return r;
}

// 有行情键的行 r (已取名) 进组 g: 腿 / 估值腿 = 该类账的键线; 可成交 = 腿集合成 (恒净); 理想 = 该类的价格全史 (篮子 = 价格指数 / 个股 = 后复权;
//   未就绪 → 空线); 账户 / 外盘 = 只有价格 (该类全史), 可成交位放主线 (同理想); 两条都带该键的日内形 (全史连分钟才有)
void push_quote(LinesDerived &d, int g, LinesRow r) {
  if (r.ref.kind < quote::kMarkets) {
    r.val = leg_of(d.axis->quotes[r.ref.kind], r.ref.key);
    r.src[kTrade].legs = legs_of(r.val);
  }
  if (d.view) {
    const quote::Series *se = d.view->series(r.ref);
    r.src[kIdeal].price = se;
    if (se && se->minute && !r.ref.is(quote::kForeign)) // 外盘的分钟挂本所的轴 (墙钟上画原始根), 线只取日根
      for (LineSrc &s : r.src)
        s.minutes = se;
  }
  if (r.ref.kind >= quote::kMarkets)
    r.src[kTrade] = r.src[kIdeal];
  push(d, g, std::move(r));
}
// 无行情键的行 r (已取名) 进组 g: 可成交 = 腿集 legs 合成 (恒净); 无价格, 理想位放主线 (同可成交)
void push_book(LinesDerived &d, int g, LinesRow r, std::vector<LinesLeg> legs) {
  r.src[kTrade].legs = std::move(legs);
  r.src[kIdeal] = r.src[kTrade];
  push(d, g, std::move(r));
}

// 有行情键的行: 篮子三组 = 篮子表三段 (段内序); 成分 = 展开行的成分 (篮子 = Census::cons, 权降序; 账户 = 持仓 d.hold 里资产轴上的, 市值降序)
// + 其余个股 kids (升序)
void derive_quotes(const std::string &open, const std::vector<uint32_t> &kids, const data::asset::StockInfos &infos, LinesDerived &d) {
  for (int g = 0; g < features::pool::kBasketGroups; ++g)
    for (const size_t b : features::pool::basket_table().of(static_cast<features::pool::BasketGroup>(g)))
      push_quote(d, g, basket_row(b));
  std::vector<std::pair<uint32_t, double>> ks; // (全局 id, 权占比)
  const bool account = row_ref(open).is(quote::kAccount);
  if (const int o = d.at(open); o >= 0 && d.census()) {
    assert(d.row(o).g < features::pool::kBasketGroups);
    const quote::Census &bt = *d.census();
    const uint32_t line = d.row(o).ref.key;
    for (const quote::Constituent &c : bt.cons[line])
      ks.emplace_back(c.id, c.w / bt.weight[line]);
  } else if (account && d.hold) {
    for (const quote::Holding &h : d.hold->list)
      if (h.id != quote::Ref::kNone)
        ks.emplace_back(h.id, d.hold->weight(h));
  }
  d.n_cons = ks.size();
  std::vector<uint32_t> cons(ks.size());
  std::ranges::transform(ks, cons.begin(), [](const auto &k) { return k.first; });
  std::ranges::sort(cons);
  for (const uint32_t id : kids)
    if (!std::ranges::binary_search(cons, id))
      ks.emplace_back(id, kNaN);
  for (const auto &[id, share] : ks)
    push_quote(d, kGroupKid, stock_row(infos, id, share, account ? "仓位" : "权占比"));
}
// 无行情键的行: 因子 = [算成的条目序] 各自账的线 (键 0); 策略 = 全部因子的线
void derive_books(const std::vector<const alpha::portfolios::PortfolioItem *> &its, const std::string &name, LinesDerived &d) {
  std::vector<LinesLeg> all;
  for (size_t q = 0; q < its.size(); ++q) {
    const LinesLeg lg = leg_of(d.books[q], 0);
    all.push_back(lg);
    push_book(d, kGroupFactor, factor_row(*its[q], *d.books[q]), legs_of(lg));
  }
  push_book(d, kGroupStrat, strat_row(name), std::move(all));
}

// 自选里的个股 (全局 id)
std::vector<uint32_t> watch_stocks(const std::vector<std::string> &watch) {
  std::vector<uint32_t> o;
  for (const std::string &w : watch)
    if (const quote::Ref r = row_ref(w); r.is(quote::kStock))
      o.push_back(r.key);
  return o;
}
// 自选组 (见头文件): 账户行 + 可自选组 (kGroupDefs::watch) 里同 id 的行, 都只引行号
void derive_watch(const std::vector<std::string> &watch, LinesDerived &d) {
  std::vector<int> &w = d.group[kGroupWatch];
  w = d.group[kGroupAccount];
  for (const std::string &k : watch)
    if (const int i = d.at(k); i >= 0 && watchable(d.row(i)))
      w.push_back(i);
    else
      d.watch_lost.push_back(k);
}

// 估值行 (见 LinesVals)
LinesVals val_rows(const LinesDerived &d) {
  LinesVals o;
  for (size_t i = 0; i < d.rows.size(); ++i)
    if (d.rows[i].val.b)
      o.emplace_back(static_cast<int>(i), d.rows[i].val);
  return o;
}

// 线 c (+ 尾) 的点里首个 x ≥ v 的下标
size_t lower(const LineRef &c, double v) {
  const size_t n = c.c->x.size(), i = static_cast<size_t>(std::ranges::lower_bound(c.c->x, v) - c.c->x.begin());
  return i < n || !c.tail() ? i : n + static_cast<size_t>(std::ranges::lower_bound(c.t->x, v) - c.t->x.begin());
}
// 线 c (+ 尾) 在日段 [d0, d1) 的切片 (见 LinesSlice); 整条在区间外 → 空. 年化 / 夏普只读日末视图: 有效日段 [a, b) = [d0, d1) ∩ [f, l + 1),
// 年化 / 夏普 = 同段日收益前缀之差 Daily 的复利年化 (%) / Sharpe (lib/rule/Annual.hpp, 全仓同一口径)
LinesSlice slice_of(const LineRef &c, int d0, int d1) {
  LinesSlice s;
  const double x0 = slot_x(static_cast<size_t>(d0), 0), x1 = slot_x(static_cast<size_t>(d1), 0);
  s.c = c, s.x0 = x0;
  const size_t i0 = lower(c, x0), i1 = lower(c, x1);
  if (i0 == c.size() || i1 == 0)
    return s;
  s.j0 = i0 > 0 ? i0 - 1 : 0, s.j1 = i1;
  const int a = std::max(d0, c.c->f), b = std::min(d1, c.l() + 1);
  s.base = c.end(a);
  assert(s.base == c.y(s.j0));
  if (b <= a)
    return s;
  const double n = b - a;
  const rule::Daily w = c.daily(b) - c.daily(a);
  assert(w.n == n);
  s.ann = static_cast<float>(100.0 * w.ann());
  s.sharpe = static_cast<float>(w.sharpe());
  return s;
}

// ---- 估值口径 (滚动窗 = lib/rule/ValRoll.hpp, 键 = 贵度; roll_of 逐日 / last_pct 末日, 同按日并集轴日) ----
// 收益率 ↔ 贵度 (取负; 自逆, 贵度升 = 贵): 窗内排序 / band 档一律在贵度上
float dear_of(float x) { return -x; }
// 估值分位 = 窗内键 ≤ 当日的权重和 le / 窗内可算点权重和 w (%)
float pct_of(double le, double w) { return static_cast<float>(100.0 * le / w); }

// 一腿一口的估值 v [D] 在估值账日轴上的滚动窗 (可算 = 有限, ≤ 0 照排, 在最贵端);
// 当日分位: 估值口 = 贵度 ≤ 当日的权重 (高 = 贵), 两融口 (up) = 贵度 ≥ 当日 = 占比 ≤ 当日的权重 (高 = 占比高)
struct ValSeries {
  const float *v;
  bool up;
  std::vector<float> dear;
  rule::valroll::Roll r;
  ValSeries(const rule::valroll::Axis &ax, const LinesLeg &lg, int m) : v(leg_val(lg, m)), up(margin_val(m)), dear(static_cast<size_t>(ax.size())), r(ax) {
    assert(lg.b->dates.size() == dear.size());
    for (size_t t = 0; t < dear.size(); ++t)
      dear[t] = dear_of(v[t]);
    r.reset(dear.data());
  }
  size_t size() const { return dear.size(); }
  // 日 t 的分位 (to(t) 之后, 当日可算)
  float pct(int t) const {
    const float m = dear[static_cast<size_t>(t)];
    return pct_of(up ? r.w() - r.lt(m) : r.le(m), r.w());
  }
};

// 收益率序列 v[0, n) 中 v > 0 的点的倍数 1 / v, 取 [kContourTrim, 1 − kContourTrim] 分位为区间, 首尾含在内 kContours 等分 (升序); 不足两个不同倍数 → 空
std::vector<double> levels_of(const float *v, size_t n) {
  std::vector<double> m;
  for (size_t i = 0; i < n; ++i)
    if (v[i] > 0.f)
      m.push_back(1.0 / v[i]);
  const double lo = math::quantile(m, kContourTrim), hi = math::quantile(m, 1.0 - kContourTrim);
  if (!(hi > lo))
    return {};
  std::vector<double> lv(kContours);
  for (int k = 0; k < kContours; ++k)
    lv[static_cast<size_t>(k)] = lo + (hi - lo) * k / (kContours - 1);
  return lv;
}

// 估值 s 在日并集轴各日 (at = 轴日 → 账行, −1 = 无; 有效的升序) 上的滚动分位 → o [轴日]: 各档 = 贵度加权 kBandQs 分位处的收益率,
// 当日估值分位 = ValSeries::pct; 等值线档按全史
void roll_of(ValSeries &s, const std::vector<int32_t> &at, LinesRoll &o) {
  const size_t D = at.size();
  o.levels = levels_of(s.v, s.size());
  for (std::vector<float> &q : o.q)
    q.assign(D, kNaN);
  o.pct.assign(D, kNaN);
  o.band.assign(D, 0);
  for (size_t k = 0; k < D; ++k) {
    const int t = at[k];
    if (t < 0 || !s.r.to(t))
      continue;
    for (int j = 0; j < rule::valroll::kBandQ; ++j)
      o.q[j][k] = s.v[s.r.at(rule::valroll::kBandQs[j])];
    o.band[k] = s.r.n_lt(0.f) == s.r.n(); // 窗内收益率全 > 0
    if (s.r.ok(t))
      o.pct[k] = s.pct(t);
  }
}

// 估值 s 在轴日 [0, k1) 内末个可算日及其估值分位 (史满 1 年随日单调: 末个可算日不满即全无)
LinesLastPct last_pct(ValSeries &s, const std::vector<int32_t> &at, int k1) {
  for (int k = k1; k-- > 0;)
    if (const int t = at[static_cast<size_t>(k)]; t >= 0 && s.r.ok(t))
      return s.r.to(t) ? LinesLastPct{k, s.pct(t)} : LinesLastPct{};
  return {};
}

// 一行 N 个值, 全不可算
template <size_t N>
constexpr std::array<double, N> nans() {
  std::array<double, N> o{};
  o.fill(kNaN);
  return o;
}

// 估值腿 lg 在日段 [d0, d1) 内 (含起点前收日) 末个有总市值的日的 MARGIN 右表数 (MarginNum); 无 → 全不可算
std::array<double, kMarginNums> margin_at(const LinesDerived &d, const LinesLeg &lg, int d0, int d1) {
  std::array<double, kMarginNums> o = nans<kMarginNums>();
  const float *cap = lg.b->cap_of(lg.line);
  for (int k = d1; k-- > std::max(d0 - 1, 0);)
    if (const int32_t t = d.axis->val_at[static_cast<size_t>(k)]; t >= 0 && cap[t] > 0.f) {
      o[kMarCap] = cap[t];
      for (int j = 0; j < kMarginVals; ++j) {
        o[static_cast<size_t>(kMarBal + j)] = lg.b->bal_of(lg.line, j)[t];
        o[static_cast<size_t>(kMarPct + j)] = leg_val(lg, kValRz + j)[t];
      }
      break;
    }
  return o;
}

// 篮子 / 外盘行的 id → 行情键 (row_id 逐个反查一次; 随篮子表换代, 见 basket_table)
struct RowRefs {
  std::map<std::string, quote::Ref> of;
  RowRefs() {
    const auto put = [&](quote::Kind s, size_t n) {
      for (uint32_t k = 0; k < n; ++k)
        of.emplace(row_id({s, k}), quote::Ref{s, k});
    };
    put(quote::kBasket, features::pool::basket_table().size());
    put(quote::kForeign, quote::kForeigns);
  }
};

} // namespace

std::string row_id(quote::Ref r) {
  assert(r.ok());
  switch (r.kind) {
  case quote::kBasket:
    return std::string(kBasketId) + features::pool::basket_table().code(r.key) + kWeightId[features::pool::basket_table().weight(r.key)];
  case quote::kStock:
    return std::string(kStockId) + std::to_string(r.key);
  case quote::kForeign:
    return std::string(kForeignId) + quote::kForeignDefs[r.key].code;
  case quote::kAccount:
    return std::string(kAccountId);
  }
  assert(false && "未知行情类");
  return {};
}
quote::Ref row_ref(const std::string &id) {
  if (id == kAccountId)
    return {quote::kAccount, 0};
  if (id.starts_with(kStockId)) {
    const std::string_view s = std::string_view(id).substr(kStockId.size());
    uint32_t k = 0;
    const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), k);
    return ec == std::errc{} && end == s.data() + s.size() && k < data::fund::asset_axis().size() ? quote::Ref{quote::kStock, k} : quote::Ref{};
  }
  static base::Epochal<RowRefs> refs;
  const std::map<std::string, quote::Ref> &m = refs.get().of;
  const auto it = m.find(id);
  return it == m.end() ? quote::Ref{} : it->second;
}

void make_lines_derived(const LinesDerKey &key, const std::vector<alpha::portfolios::PortfolioItem> &items, const alpha::app::PortfolioResult &res, const data::asset::StockInfos &infos, LinesDerived &d) {
  const LinesDerived o = std::move(d);
  d = LinesDerived{};
  d.fee = key.fee;
  LinesAxis ax;
  const std::vector<const alpha::portfolios::PortfolioItem *> its = ready_of(items, res, ax, d);
  bind_quotes(res, key.view, key.live, ax, d);
  d.axis = o.axis && o.axis->dates == ax.dates && o.axis->quotes == ax.quotes ? o.axis : std::make_shared<const LinesAxis>(std::move(ax));
  d.hold = key.hold;
  std::vector<uint32_t> kids = watch_stocks(key.watch);
  kids.insert(kids.end(), key.stocks.begin(), key.stocks.end());
  std::ranges::sort(kids);
  kids.erase(std::unique(kids.begin(), kids.end()), kids.end());
  derive_quotes(key.open, kids, infos, d);
  derive_books(its, key.name, d);
  for (size_t k = 0; k < quote::kForeigns; ++k) // 外盘组 = 品种表序
    push_quote(d, kGroupForeign, foreign_row(k));
  if (d.view && d.view->series({quote::kAccount, 0}))
    push_quote(d, kGroupAccount, account_row(key.account));
  build_lines(d, o);
  paint(d, o);
  derive_watch(key.watch, d);
  LinesVals vals = val_rows(d);
  d.vals = o.vals && *o.vals == vals ? o.vals : std::make_shared<const LinesVals>(std::move(vals));
}

void make_lines_live(const LinesLiveKey &key, const quote::Frame &f, const LinesDerived &d, LinesLive &t) {
  assert(key.view == f.view && key.live == f.live && f.today() == d.live && f.view == d.view);
  t.src.clear();
  for (const LinesRow &w : d.rows)
    t.src.push_back(w.ref.ok() ? f.of(w.ref) : quote::Source{});
  t.tail.assign(d.rows.size(), {});
  const quote::Equity *eq = d.view ? d.view->extra.account.get() : nullptr;
  t.account_now = eq ? eq->nav : 0.0;
  if (!d.live)
    return;
  const std::vector<base::Ymd> &dates = d.dates();
  const size_t di = base::index(dates, d.live);
  assert(di < dates.size() && "当日已并进日轴");
  for (size_t i = 0; i < d.rows.size(); ++i) {
    const LinesRow &w = d.rows[i];
    if (!w.src[kIdeal].price)
      continue;
    if (const quote::Source &s = t.src[i]; s.joined) {
      assert(s.se.get() == w.src[kIdeal].price && (w.ref.is(quote::kForeign) || s.today->candle.date == d.live));
      t.tail[i] = tail_of(*w.line[kIdeal], di, *s.today, w.src[kIdeal].minutes != nullptr);
    }
  }
  const int a = d.account();
  const bool joined = a >= 0 && t.tail[static_cast<size_t>(a)].k >= 0; // 账户线接上当日
  if (eq)
    t.account_now = eq->now(d.hold.get(), joined ? f.live.get() : nullptr);
}

void make_lines_roll(const LinesRollKey &key, LinesRolls &r) {
  r = {};
  if (!key.leg.b)
    return;
  const rule::valroll::Axis ax(key.axis->quotes[quote::kBasket]->dates, key.years);
  for (int b = 0; b < kPoolVals; ++b) {
    ValSeries s(ax, key.leg, b);
    roll_of(s, key.axis->val_at, r[b]);
  }
}

void make_lines_pct(const LinesPctKey &key, const LinesDerived &d, LinesPcts &p) {
  p.assign(d.rows.size(), {});
  if (key.vals->empty())
    return;
  const rule::valroll::Axis ax(key.axis->quotes[quote::kBasket]->dates, key.years);
  for (const std::pair<int, LinesLeg> &v : *key.vals) {
    const LinesLeg lg = val_leg(d.row(v.first), key.flip);
    for (int b = 0; b < kPoolVals; ++b) {
      ValSeries s(ax, lg, b);
      p[static_cast<size_t>(v.first)][b] = last_pct(s, key.axis->val_at, key.d1);
    }
  }
}

void make_lines_view(const LinesViewKey &key, const LinesDerived &d, const LinesLive &t, const LinesRolls &roll, const LinesPcts &p, LinesView &v) {
  // ---- 逐行同一套: 各线切片 (NAV 数值列随之, 见 nav_num) + VAL / MARGIN 各口区间内末个可算日的估值分位 (= 区间末之前的末个可算日落在区间内, 含区间起点的前收日)
  //      + MARGIN 区间末数 ----
  const size_t n = d.rows.size();
  assert(p.size() == n && t.tail.size() == n);
  v.slice.clear();
  v.pct.assign(n, nans<kPoolVals>());
  v.margin.assign(n, nans<kMarginNums>());
  for (size_t i = 0; i < n; ++i) {
    const LinesRow &r = d.rows[i];
    v.slice.push_back({slice_of({r.line[kTrade].get(), nullptr}, key.d0, key.d1), slice_of({r.line[kIdeal].get(), &t.tail[i]}, key.d0, key.d1)});
    for (int b = 0; b < kPoolVals; ++b)
      if (const LinesLastPct &lp = p[i][b]; lp.k >= 0 && lp.k >= key.d0 - 1)
        v.pct[i][b] = lp.pct;
    if (r.val.b)
      v.margin[i] = margin_at(d, val_leg(r, key.flip), key.d0, key.d1);
  }

  // ---- 账户线的读数 (与账户理想线切片逐点对仗, 从此刻净资产往前推; 起点 = 首日前收, 前收即该点) ----
  v.account.clear();
  if (const int a = d.account(); a >= 0 && d.view) {
    const LinesSlice &sl = v.slice[static_cast<size_t>(a)][kIdeal];
    std::optional<quote::EquityWalk> w = quote::equity_walk(d.view->extra.account.get(), d.hold.get(), t.account_now, sl.c.size() > 0 ? sl.c.y(sl.c.size() - 1) : 0.0);
    for (size_t j = sl.j0; w && j < sl.j1; ++j) {
      const double idx = sl.c.y(j);
      const int k = j == 0 ? sl.c.c->f : sl.c.day(j);
      v.account.push_back(w->step(d.dates()[static_cast<size_t>(k)], idx, j == 0 ? idx : sl.c.c->end(k)));
    }
  }

  // ---- VAL / MARGIN 标的各口 band (BandSrc::band): 标的理想线切片的日末点 (起点 + 各日末点);
  //      估值口: y = P · m (价格空间); 等值线单位点位 unit = P · v (只看当日, 不看滚动分位; v ≤ 0 → 断开), 档 = 二级的全史倍数档;
  //      两融口: 不换算成价格, y = 100 · m (占比 %), ratio = 当日占比 (%) ----
  v.band_x.clear(), v.band_p.clear();
  for (LinesBand &bd : v.band)
    bd = {};
  if (key.pin < 0 || !d.row(key.pin).val.b)
    return;
  const LinesLeg lg = val_leg(d.row(key.pin), key.flip);
  const LinesSlice &sl = v.slice[static_cast<size_t>(key.pin)][kIdeal];
  std::vector<int> day; // [日末点] 所属日 (日并集轴; −1 = 轴外)
  for (size_t i = 0; i < sl.size(); ++i)
    if (const int k = sl.day(i); i + 1 == sl.size() || sl.day(i + 1) != k)
      v.band_x.push_back(sl.x(i)), v.band_p.push_back(sl.y(i)), day.push_back(k);
  const size_t nb = day.size(); // 日末点数
  for (int b = 0; b < kPoolVals; ++b) {
    const BandSrc src = band_src(*d.axis, lg, b, roll);
    assert(src.roll.pct.size() == d.dates().size());
    LinesBand &bd = v.band[b];
    bd.lines = src.lines(nb, [&](size_t i) { return day[i]; }, [&](size_t i) { return src.margin ? 100.0 : v.band_p[i]; });
    (src.margin ? bd.ratio : bd.unit).assign(nb, kNaN);
    if (!src.margin)
      bd.levels = src.roll.levels;
    int last = -1; // 末个有分位的日
    for (size_t i = 0; i < nb; ++i) {
      const int k = day[i];
      const double x = src.v_at(k);
      if (src.margin)
        bd.ratio[i] = 100.0 * x;
      else if (x > 0.0)
        bd.unit[i] = v.band_p[i] * x;
      if (std::isfinite(src.pct(k)))
        last = k;
    }
    if (last < 0)
      continue;
    bd.ok = true;
    bd.now = src.v_at(last), bd.pct = src.pct(last);
    if (src.margin)
      bd.bal = lg.b->bal_of(lg.line, b - kValRz)[d.axis->val_at[static_cast<size_t>(last)]];
  }
}

} // namespace market::gui