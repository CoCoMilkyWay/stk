#include "market/gui/tab/lines/View.hpp"
#include "alpha/engine/portfolios/model/Portfolio.hpp"

#include "alpha/engine/factors/model/Level.hpp" // hold_desc
#include "data/engine/fund/Axis.hpp"            // asset_axis (成分行代码)
#include "features/engine/pool/BasketTable.hpp" // basket_table
#include "lib/base/thread/Epoch.hpp"            // Epochal (行 id 反查表)
#include "lib/base/thread/Exec.hpp"             // ForkJoin (缺的线并行现算)
#include "lib/base/time/Date.hpp"               // index (日轴查询)
#include "market/engine/quote/base/Foreign.hpp" // 外盘品种表

#include <algorithm>
#include <array>
#include <cassert>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <iterator>
#include <map>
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
    *c = std::make_shared<const Line>(detail::build_line(d.dates(), *s, d.fee));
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
    const std::vector<size_t> di = detail::days_on(hd, ax.dates);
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
  r.hover = std::string(f.cn) + " " + f.code + "\n• " + f.full + "\n• " + f.top + "." + f.sub + " · " + f.venue.house + " (" + f.venue.exch + ") · " + f.form + " · " + f.adj;
  r.hue = golden(k, 0.5);
  return r;
}

// 账户行 (账户 0)
constexpr float kAccountHue = 0.15f;
LinesRow account_row() {
  LinesRow r;
  r.ref = {quote::kAccount, 0};
  r.id = row_id(r.ref);
  r.en = "account", r.cn = r.tag = "账户";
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
  if (d.view)
    if (const auto &h = d.view->at(r.ref, quote::Depth::Minute); h && h->depth >= quote::Depth::Daily)
      r.src[kIdeal].price = h.get();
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

// 有行情键的行: 篮子三组 = 篮子表三段 (段内序); 成分 = 展开行的成分 (篮子 = Census::cons, 权降序; 账户 = 持仓里资产轴上的, 市值降序)
// + 其余个股 kids (升序)
void derive_quotes(const LinesDerKey &key, const std::vector<uint32_t> &kids, const data::asset::StockInfos &infos, LinesDerived &d) {
  for (int g = 0; g < features::pool::kBasketGroups; ++g)
    for (const size_t b : features::pool::basket_table().of(static_cast<features::pool::BasketGroup>(g)))
      push_quote(d, g, basket_row(b));
  std::vector<std::pair<uint32_t, double>> ks; // (全局 id, 权占比)
  if (const int o = d.at(key.open); o >= 0 && d.census()) {
    assert(d.row(o).g < features::pool::kBasketGroups);
    const quote::Census &bt = *d.census();
    const uint32_t line = d.row(o).ref.key;
    for (const quote::Constituent &c : bt.cons[line])
      ks.emplace_back(c.id, c.w / bt.weight[line]);
  } else if (key.hold) {
    for (const quote::Holding &h : key.hold->list)
      if (h.id != quote::Ref::kNone)
        ks.emplace_back(h.id, key.hold->weight(h));
  }
  d.n_cons = ks.size();
  std::vector<uint32_t> cons(ks.size());
  std::ranges::transform(ks, cons.begin(), [](const auto &k) { return k.first; });
  std::ranges::sort(cons);
  for (const uint32_t id : kids)
    if (!std::ranges::binary_search(cons, id))
      ks.emplace_back(id, kNaN);
  for (const auto &[id, share] : ks)
    push_quote(d, kGroupKid, stock_row(infos, id, share, key.open == kAccountId ? "仓位" : "权占比"));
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

// 线 c (+ 尾) 首个落在第 k 日首槽及之后的点
size_t lower(const LineRef &c, int k) {
  const double v = slot_x(static_cast<size_t>(k), 0);
  const size_t n = c.c->size();
  const size_t i = c.c->x.empty() ? std::min(n, static_cast<size_t>(std::max(0, k - c.c->f + 1)))
                                  : static_cast<size_t>(std::ranges::lower_bound(c.c->x, v) - c.c->x.begin());
  return i < n || !c.tail() ? i : n + static_cast<size_t>(std::ranges::lower_bound(c.t->x, v) - c.t->x.begin());
}
// 线 c (+ 尾) 在日段 [d0, d1) 的切片 (见 LinesSlice); 整条在区间外 → 空. 年化 / 夏普只读日末视图: 有效日段 [a, b) = [d0, d1) ∩ [f, l + 1),
// 年化 / 夏普 = 同段日收益前缀之差 Daily 的复利年化 (%) / Sharpe (lib/rule/Annual.hpp, 全仓同一口径)
LinesSlice slice_of(const LineRef &c, int d0, int d1) {
  LinesSlice s;
  s.c = c, s.x0 = slot_x(static_cast<size_t>(d0), 0);
  const size_t i0 = lower(c, d0), i1 = lower(c, d1);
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
  std::vector<uint32_t> kids = watch_stocks(key.watch);
  kids.insert(kids.end(), key.stocks.begin(), key.stocks.end());
  std::ranges::sort(kids);
  kids.erase(std::unique(kids.begin(), kids.end()), kids.end());
  derive_quotes(key, kids, infos, d);
  derive_books(its, key.name, d);
  for (size_t k = 0; k < quote::kForeigns; ++k) // 外盘组 = 品种表序
    push_quote(d, kGroupForeign, foreign_row(k));
  if (d.view && d.view->at({quote::kAccount, 0}, quote::Depth::Minute))
    push_quote(d, kGroupAccount, account_row());
  build_lines(d, o);
  detail::paint(d, o);
  derive_watch(key.watch, d);
  LinesVals vals = val_rows(d);
  d.vals = o.vals && *o.vals == vals ? o.vals : std::make_shared<const LinesVals>(std::move(vals));
}

bool LinesLive::update(uint64_t generation, const quote::Frame &f, const LinesDerived &d) {
  assert(f.today() == d.live && f.view == d.view);
  const bool full = der != generation;
  if (!full && live == f.live)
    return false;
  ++gen;
  dirty.clear();
  const size_t di = d.live ? base::index(d.dates(), d.live) : 0;
  assert(!d.live || di < d.dates().size());
  const auto append = [&](size_t i) {
    const LinesRow &w = d.rows[i];
    const quote::Source &s = src[i];
    LineTail &end = tail[i];
    end.k = -1, end.r = 0;
    end.x.clear(), end.y.clear(), end.est.clear();
    if (d.live && w.src[kIdeal].price && s.joined()) {
      assert(s.history.get() == w.src[kIdeal].price && (!w.ref.a_clock() || s.today->candle.date == d.live));
      detail::append_tail(end, *w.line[kIdeal], di, *s.today, s.history->depth == quote::Depth::Minute && w.ref.a_clock());
    }
  };
  if (full) {
    der = generation;
    src.resize(d.rows.size()), tail.resize(d.rows.size());
    changed.assign(d.rows.size(), gen);
    group.fill(gen);
    for (size_t i = 0; i < d.rows.size(); ++i) {
      const auto r = d.rows[i].ref;
      src[i] = r.ok() ? f.of(r, quote::Depth::Minute) : quote::Source{};
      append(i);
    }
  } else {
    const bool wall = live.clocks != f.live.clocks || live.raw != f.live.raw;
    const bool account = live.account != f.live.account || live.net != f.live.net;
    // 自选只引用原行。其余各组只含一类源, 按整表身份跳过未变的组。
    for (int g = 0; g < kRowGroups; ++g) {
      if (g == kGroupWatch || d.group[g].empty())
        continue;
      const auto r = src[static_cast<size_t>(d.group[g].front())].ref;
      if (!r.ok())
        continue;
      const bool fx = wall && r.is(quote::kForeign), ac = account && r.is(quote::kAccount);
      if (live.days[r.kind] == f.live.days[r.kind] && !fx && !ac)
        continue;
      for (int row : d.group[g]) {
        const size_t i = static_cast<size_t>(row);
        auto &s = src[i];
        assert(s.ref.ok() && s.ref.kind == r.kind);
        const auto &day = f.live.at(s.ref);
        if (s.today == day && !ac) {
          if (fx && live.wall(s.ref) != f.live.wall(s.ref))
            changed[i] = group[g] = gen;
          continue;
        }
        s.today = day;
        changed[i] = group[g] = gen;
        dirty.push_back(i);
        append(i);
      }
    }
    for (int i : d.group[kGroupWatch])
      group[kGroupWatch] = std::max(group[kGroupWatch], changed[static_cast<size_t>(i)]);
  }
  live = f.live;
  return true;
}

void make_lines_view(const LinesViewKey &key, const LinesDerived &d, const LinesLive &t, const LinesRolls &roll, const LinesPcts &p, LinesView &v, bool full) {
  const size_t n = d.rows.size();
  const bool vals = key.lo < key.hi, margin = vals && margin_val(key.lo);
  assert((!vals || p.size() == n) && t.tail.size() == n);
  if (full) {
    v.slice.clear();
    if (key.nums || key.pin >= 0)
      v.slice.resize(n);
    v.pct.assign(vals ? n : 0, nans<kPoolVals>());
    v.margin.assign(margin ? n : 0, nans<kMarginNums>());
  }
  const auto dirty = [&](int i) { return full || (i >= 0 && t.changed[static_cast<size_t>(i)] == t.gen); };
  for (size_t j = 0; j < (full ? n : t.dirty.size()); ++j) {
    const size_t i = full ? j : t.dirty[j];
    const LinesRow &r = d.rows[i];
    if (key.nums || static_cast<int>(i) == key.pin) {
      auto &pair = v.slice[i];
      if (full && key.nums)
        pair[kTrade] = slice_of({r.line[kTrade].get(), nullptr}, key.d0, key.d1);
      LinesSlice sl = slice_of({r.line[kIdeal].get(), &t.tail[i]}, key.d0, key.d1);
      if (sl.j1 > sl.history())
        sl.live = t.changed[i];
      if (!full)
        sl.path = std::move(pair[kIdeal].path);
      pair[kIdeal] = std::move(sl);
    }
    if (!full)
      continue;
    for (int b = key.lo; b < key.hi; ++b)
      if (const LinesLastPct &lp = p[i][b]; lp.k >= 0 && lp.k >= key.d0 - 1)
        v.pct[i][b] = lp.pct;
    if (margin && r.val.b)
      v.margin[i] = margin_at(d, val_leg(r, key.flip), key.d0, key.d1);
  }
  if (full)
    for (const int i : key.plot) {
      const auto &src = t.src[static_cast<size_t>(i)];
      if (!src.history || src.history->depth != quote::Depth::Minute || !src.ref.a_clock())
        continue;
      auto &pair = v.slice[static_cast<size_t>(i)];
      detail::intraday(d.dates(), *src.history, pair[kIdeal], nullptr);
      if (!vals)
        detail::intraday(d.dates(), *src.history, pair[kTrade], &pair[kIdeal]);
    }

  // ---- 账户线的读数 (与账户理想线切片逐点对仗, 从此刻净资产往前推; 起点 = 首日前收, 前收即该点) ----
  const int a = d.account();
  if (dirty(a))
    v.account.clear();
  if (!vals && a >= 0 && dirty(a) && std::ranges::find(key.plot, a) != key.plot.end()) {
    const LinesSlice &sl = v.slice[static_cast<size_t>(a)][kIdeal];
    auto w = quote::equity_of(d.view.get(), t.live).walk(t.tail[static_cast<size_t>(a)].k >= 0, sl.c.size() ? sl.c.y(sl.c.size() - 1) : 0.0);
    for (size_t j = 0; w && j < sl.size(); ++j) {
      const double idx = sl.level(j);
      const bool first = !j && !sl.j0;
      const int k = first ? sl.c.c->f : sl.day(j);
      v.account.push_back(w->step(d.dates()[static_cast<size_t>(k)], idx, first ? idx : sl.c.c->end(k)));
    }
  } else if (full) {
    v.account = std::vector<quote::EquityPt>{};
  }

  // ---- VAL / MARGIN 标的各口 band (BandSrc::band): 标的理想线切片的日末点 (起点 + 各日末点);
  //      估值口: y = P · m (价格空间); 等值线单位点位 unit = P · v (只看当日, 不看滚动分位; v ≤ 0 → 断开), 档 = 二级的全史倍数档;
  //      两融口: 不换算成价格, y = 100 · m (占比 %), ratio = 当日占比 (%) ----
  if (!dirty(key.pin))
    return;
  v.band_x.clear(), v.band_p.clear();
  for (LinesBand &bd : v.band)
    bd = {};
  if (key.pin < 0 || !d.row(key.pin).val.b)
    return;
  const LinesLeg lg = val_leg(d.row(key.pin), key.flip);
  const LinesSlice &sl = v.slice[static_cast<size_t>(key.pin)][kIdeal];
  std::vector<int> day; // [日末点] 所属日 (日并集轴; −1 = 轴外)
  const auto put = [&](size_t i) {
    v.band_x.push_back(sl.x(i)), v.band_p.push_back(sl.y(i)), day.push_back(sl.day(i));
  };
  if (sl.path) {
    put(0);
    for (const uint32_t i : sl.path->ends)
      put(i);
    if (sl.j1 > sl.history())
      put(sl.size() - 1);
  } else {
    for (size_t i = 0; i < sl.size(); ++i)
      if (i + 1 == sl.size() || sl.day(i + 1) != sl.day(i))
        put(i);
  }
  const size_t nb = day.size(); // 日末点数
  for (int b = key.lo; b < key.hi; ++b) {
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