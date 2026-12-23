// PortfolioService — include 因子 CPU 后端头 (eval/Cpu.hpp → TS/CS Cpu.hpp, stat/reduce/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "alpha/app/service/PortfolioService.hpp"
#include "features/engine/pool/BasketTable.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "alpha/engine/cost/Model.hpp" // current_gen (因子账的内存留存键)
#include "alpha/engine/factors/evaluate/Engine.hpp"
#include "alpha/engine/portfolios/ledger/Basket.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/disk/Snap.hpp"
#include "shared/app/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <map>
#include <numeric>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

namespace alpha::app {

namespace {

// 同组 = 同评估域且同持有期 (一张森林只评这一个持有期; 跨持有期的因子不陪评别人的持有期)
std::tuple<factors::FactorLevelId, std::string, features::LibMask, rule::HoldId> group_of(const FactorTask &t) { return {t.scope->lv, t.scope->pool, t.libs, t.hold}; }

} // namespace

// ============================================================================
// 请求解析
// ============================================================================

void make_portfolio_req(const state::SharedData &data, std::vector<portfolios::PortfolioItem> &items, bool reload, bool gpu, PortfolioRequest &req) {
  assert(!data.asset.items.empty() && "资产轴未就绪");
  req = PortfolioRequest{};
  req.reload = reload;
  features::store::Catalog catalog;
  std::map<std::pair<std::string, factors::FactorLevelId>, std::shared_ptr<const factors::FactorScope>> scopes;
  for (alpha::portfolios::PortfolioItem &it : items) {
    if (!it.missing.empty())
      continue;
    auto [at, fresh] = scopes.try_emplace(std::pair{it.e.pool, it.e.lv});
    if (fresh) {
      auto sc = std::make_shared<factors::FactorScope>();
      if (factors::make_factor_scope(true, data.cfg.cost, factors::table_of(it.e.lv), it.e.pool, 0, gpu, *sc, &catalog))
        at->second = std::move(sc);
    }
    if (!at->second) {
      it.missing = "标签库未建";
      continue;
    }
    if (!it.stat && factors::timed(it.frame, at->second->ft->seg)) {
      it.missing = "择时口径未 Run: 调仓时刻未定";
      continue;
    }
    req.factors.push_back({it.e.key(), at->second, it.libs, it.ref(), it.e.hold, it.e.book});
  }
  BasketTask b;
  if (factors::make_factor_scope(true, data.cfg.cost, factors::table_of(kBasketLevel), features::store::pool_def(features::kAllPool).name, 0, false, b.scope, &catalog))
    req.baskets = std::move(b);
}

std::string BasketTask::sig() const {
  const features::store::Lib &L = scope.libs[features::kAllBar];
  return L.dir + "#" + std::to_string(L.axis.hash) + "#" + std::to_string(L.dates.size()) + "#" + std::to_string(features::pool::basket_table().hash());
}

std::string PortfolioRequest::sig() const {
  std::string s;
  for (const FactorTask &t : factors)
    s += t.sig() + "\n";
  if (baskets)
    s += baskets->sig() + "\n";
  return s;
}

// ============================================================================
// 纯计算核与薄 Service 壳
// ============================================================================

namespace {

// 一组一个持有期。同根同本共用一份账线, 发布后只读。
struct BufBookP : factors::BufferP {
  factor::stat::BufBooks books;
  std::shared_ptr<PortfolioLedger> out[factor::stat::kBufRowN][factor::stat::kBufs];
  int count = 0, rows = 0;

  void add(factors::BufAt b) {
    assert(b.valid());
    if (auto &p = out[b.r][b.n]; !p) {
      books.add(b);
      p = std::make_shared<PortfolioLedger>();
      ++count;
    }
  }
  factors::Bytes bytes(int) const { return {.row = static_cast<double>(count) * sizeof(float) * (1 + rule::kFlowFields)}; }
  void init(const factors::Job &j) {
    assert(j.hd().n == 1 && count);
    rows = j.rows();
    books.held.clear();
    for (auto &band : out)
      for (auto &p : band)
        if (p) {
          p->reset(1, rows, j.imp());
          p->lv = j.sc->lv;
          p->amount = j.sc->cost.amount;
          p->keys = {0};
          p->dates = j.dm.stat_dates();
        }
  }
  void close(const factors::Ctx &c, const factors::RootView &v) {
    namespace st = factor::stat;
    const st::BufBatch batch[] = {{c.book(0), books}};
    const st::Realize z(c.hd(0), rows);
    st::buffer_rows(c.ex, *v.order, batch, [&](int, int, int u, factors::BufAt b, const st::BookRow &x) { out[b.r][b.n]->add(z, u, {&x, 1}); });
  }
};
using PortfolioProbes = factors::Probes<BufBookP>;

constexpr double kKeepBytes = static_cast<double>(size_t{1} << 30);

// ---- 账线的盘上缓存 (run/features/<池>/<档>/cache/ledger/, 随库全量重算一起清): 因子组合账一条目一件 (落因子池 Bar 库下, 名 = 规格 sig 的指纹) ⇄ 篮子 + 个股账一件 basket (落 all.bar 下)
//   件 = 头 (magic + 戳的指纹) + 账 (lib/base/file/Snap.hpp 文件档: 尾标 + fsync + rename, 截断 / 半份的件当缺);
//   戳 = 规格 sig + kLedgerSemver + 后端 + 所依各库的清单 lib.json · 续算点 snapshot.bin 的落盘时刻 (因子账 = 标签库 + 叶所在库 ⇄ 篮子账 = all.bar)
//   + 成本模型的落盘时刻 (只因子账: 冲击平面; 篮子账不付冲击)
//   (续算跑完才落两者; 全量重算先落清单、跑完才落续算点 ⇒ 库没跑完时算的账, 跑完即对不上):
//   所依的库续算 / 重算、成本模型重训 (因子账)、换后端 → 对不上即重算覆盖; 不依的库 (如只用 Bar 叶的因子之于 Lob 库) 动了照读;
//   只存算成的 (error 空)。行情两侧账按列映射, 原子换件不影响已发布的视图。
constexpr uint64_t kLedgerMagic = 0x52454744454C4B53ULL; // "SKLEDGER" 小端
constexpr uint64_t kLedgerSemver = 1;                    // 账线口径变 (同规格出的账不同) 时 +1
struct LedgerHead {
  uint64_t magic = kLedgerMagic, stamp = 0;
  bool operator==(const LedgerHead &) const = default;
};

int64_t mtime(const std::filesystem::path &p) {
  std::error_code ec;
  const auto t = std::filesystem::last_write_time(p, ec);
  return ec ? 0 : static_cast<int64_t>(t.time_since_epoch().count());
}

// 规格 sig 的戳 (见上): 后端 gpu / 所依的库 libs / 依不依成本模型 cost
uint64_t stamp_of(const std::string &sig, bool gpu, features::LibMask libs, bool cost) {
  std::string s = sig + "#" + std::to_string(kLedgerSemver) + "#" + (gpu ? "gpu" : "cpu");
  if (cost)
    s += "#" + std::to_string(mtime(disk::path(disk::CostModel)));
  for (const features::LibId l : features::lib_ids())
    if (libs & features::lib_bit(l))
      s += "#" + std::to_string(l) + ":" + std::to_string(mtime(disk::path(disk::LibManifest, features::store::lib_key(l)))) + ":" +
           std::to_string(mtime(disk::path(disk::LibSnapshot, features::store::lib_key(l))));
  return base::hash::fnv(base::hash::kFnv, s);
}

disk::Key ledger_key(features::LibId lib, std::string name) {
  disk::Key k = features::store::lib_key(lib);
  k.name = std::move(name);
  return k;
}

template <class Ar>
void ledger_io(Ar &ar, factors::LedgerLines &x, bool mapped) {
  ar(x.n);
  ar(x.P);
  [[maybe_unused]] const size_t size = static_cast<size_t>(x.n) * static_cast<size_t>(x.P);
  if constexpr (Ar::kLoad) {
    if (mapped) {
      uint64_t n = 0;
      ar(n);
      disk::need(n == size, "账线缓存: 线形与长度不符");
      x.mapped = ar.template view<float>(n);
      return;
    }
  }
  base::snap::items(ar, x.v);
  if constexpr (Ar::kLoad)
    disk::need(x.v.size() == size, "账线缓存: 线形与长度不符");
  else
    assert(!x.mapped && x.v.size() == size);
}
template <class Ar>
void ledger_io(Ar &ar, PortfolioLedger &b, bool mapped = false) {
  ledger_io(ar, b.ret, mapped);
  for (factors::LedgerLines &x : b.flow)
    ledger_io(ar, x, mapped);
  for (factors::LedgerLines &x : b.pf.val)
    ledger_io(ar, x, mapped);
  for (factors::LedgerLines &x : b.pf.alt)
    ledger_io(ar, x, mapped);
  ledger_io(ar, b.pf.cap, mapped);
  for (factors::LedgerLines &x : b.pf.bal)
    ledger_io(ar, x, mapped);
  base::snap::items(ar, b.dates);
  ar(b.lv);
  ar(b.amount);
  if (mapped) {
    static_assert(sizeof(b.lv) + sizeof(b.amount) == 2);
    uint16_t pad = 0; // 同件内下一本账的 float 列对齐
    ar(pad);
  }
  base::snap::items(ar, b.keys);
}

// 件 (lib, name): 完整且头对得上戳 stamp 才读体 body(ar) (无件 / 对不上 → false; 坏 → 已删, false; 读到一半的由调用方弃) ⇄ 原子写
template <class Body>
bool ledger_read(features::LibId lib, const std::string &name, uint64_t stamp, Body &&body) {
  return disk::load_snap(disk::RunLibLedgerFile, ledger_key(lib, name), LedgerHead{.stamp = stamp}, body);
}
template <class Body>
void ledger_write(features::LibId lib, const std::string &name, uint64_t stamp, Body &&body) {
  disk::save_snap(disk::RunLibLedgerFile, ledger_key(lib, name), LedgerHead{.stamp = stamp}, body);
}

// 因子组合账: 落在因子池的 Bar 库下, 名 = 规格 sig 的指纹
features::LibId factor_lib(const FactorTask &t) { return factors::label_lib(features::store::pool_id(t.scope->pool)); }
std::string factor_name(const FactorTask &t) {
  char b[17];
  std::snprintf(b, sizeof(b), "%016llx", static_cast<unsigned long long>(base::hash::fnv(base::hash::kFnv, t.sig())));
  return b;
}
uint64_t factor_stamp(const FactorTask &t) { return stamp_of(t.sig(), t.scope->gpu, t.libs, true); }
std::shared_ptr<const PortfolioLedger> load_factor(const FactorTask &t, uint64_t stamp) {
  auto b = std::make_shared<PortfolioLedger>();
  return ledger_read(factor_lib(t), factor_name(t), stamp, [&](auto &ar) { ledger_io(ar, *b); }) ? b : nullptr;
}
void save_factor(const FactorTask &t, uint64_t stamp, const PortfolioLedger &b) {
  ledger_write(factor_lib(t), factor_name(t), stamp, [&](auto &ar) { ledger_io(ar, const_cast<PortfolioLedger &>(b)); }); // 写向只读不改
}

// 篮子 + 个股账 (行情两侧): 一件 basket, 落在 all.bar 下
constexpr const char *kBasketLedger = "basket";
uint64_t basket_stamp(const BasketTask &t) {
  assert(t.scope.pool == features::store::pool_def(features::kAllPool).name && "篮子账在 all 池日层: 只依 all.bar (估值叶 / 门控 / 选股表)");
  return stamp_of(t.sig() + "|aligned", t.scope.gpu, features::lib_bit(features::kAllBar), false);
}
bool load_baskets(uint64_t stamp, market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &out) {
  market::quote::PerMarket<std::shared_ptr<PortfolioLedger>> q;
  for (std::shared_ptr<PortfolioLedger> &x : q)
    x = std::make_shared<PortfolioLedger>();
  if (!ledger_read(features::kAllBar, kBasketLedger, stamp, [&](auto &ar) {
        for (const std::shared_ptr<PortfolioLedger> &x : q)
          ledger_io(ar, *x, true);
      }))
    return false;
  for (int k = 0; k < market::quote::kMarkets; ++k)
    out[k] = std::move(q[k]);
  return true;
}
void save_baskets(uint64_t stamp, const market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &q) {
  ledger_write(features::kAllBar, kBasketLedger, stamp, [&](auto &ar) {
    for (const std::shared_ptr<const PortfolioLedger> &x : q)
      ledger_io(ar, const_cast<PortfolioLedger &>(*x), true); // 写向只读不改
  });
}

} // namespace

factors::Rc eval_portfolio_group(std::span<const FactorTask *const> ts, factors::Lease &F,
                                 const std::function<void(size_t, std::shared_ptr<const PortfolioLedger>)> &on_book) {
  TRACE_N("PortfolioForest");
  assert(!ts.empty());
  const factors::FactorScope &sc = *ts.front()->scope;
  std::vector<factors::FactorRef> refs;
  for (const FactorTask *t : ts) {
    assert(t->hold == ts.front()->hold && "一组同持有期 (group_of)");
    refs.push_back(t->f);
  }
  factors::ForestPass<PortfolioProbes> p(sc, rule::Holds::of({ts.front()->hold}), factors::Roots(*sc.ft, refs));
  for (int e = 0; e < static_cast<int>(ts.size()); ++e)
    p.probes(e).at<BufBookP>().add(ts[e]->book);
  factors::Job j;
  const factors::Rc result = factors::eval_job(F, sc, p, j);
  if (factors::aborted(result))
    return result;
  for (int e = 0; e < static_cast<int>(ts.size()); ++e) {
    if (!on_book)
      continue;
    if (auto why = p.why(e, result, j); !why.empty()) {
      auto b = std::make_shared<PortfolioLedger>();
      b->lv = sc.lv;
      b->error = std::move(why);
      on_book(e, std::move(b));
    } else {
      const auto at = ts[e]->book;
      on_book(e, p.probes(e).at<BufBookP>().out[at.r][at.n]);
    }
  }
  return result;
}

factors::Rc eval_basket_ledgers(const BasketTask &t, factors::Lease &F, market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &out) {
  TRACE_N("PortfolioBaskets");
  assert(t.scope.ft->lv == kBasketLevel && "篮子账按日");
  portfolios::BasketPass p(t.scope);
  factors::Job j;
  const factors::Rc rc = factors::eval_job(F, t.scope, p, j);
  if (factors::aborted(rc))
    return rc;

  market::quote::PerMarket<std::shared_ptr<PortfolioLedger>> q;
  for (std::shared_ptr<PortfolioLedger> &x : q) {
    x = std::make_shared<PortfolioLedger>();
    x->lv = kBasketLevel;
    if (rc != factors::Rc::Ok)
      x->error = j.why;
    else
      x->dates = j.dm.stat_dates();
  }
  if (rc == factors::Rc::Ok) {
    q[market::quote::kBasket]->keys.resize(features::pool::basket_table().size());
    std::iota(q[market::quote::kBasket]->keys.begin(), q[market::quote::kBasket]->keys.end(), 0u);
    q[market::quote::kStock]->keys = j.dm.rs.axis.ids;
    assert(std::ranges::is_sorted(q[market::quote::kStock]->keys) && "池轴 sub → 全局 id 升序 (line_of 二分)");
    static_cast<portfolios::Ledger &>(*q[market::quote::kBasket]) = std::move(p.books.basket);
    static_cast<portfolios::Ledger &>(*q[market::quote::kStock]) = std::move(p.books.stock);
  }
  for (int k = 0; k < market::quote::kMarkets; ++k)
    out[k] = std::move(q[k]);
  return rc;
}

template <class Set>
void PortfolioService::put(Set &&set) {
  jobs_done.fetch_add(1, std::memory_order_relaxed);
  edit([&] {
    set(res);
    ++res_gen;
  });
}

bool PortfolioService::run(PortfolioRequest &req) {
  if (req.reload)
    cache_.clear(), quotes_sig_.clear();
  // 内存留存 → 盘上缓存 (Recompute 不读盘) → 余下的才算;
  //   戳在算之前定, 落盘用同一个 (算到一半所依的库又落了新日 → 存下的戳对不上新库, 下次重算; 不会把旧库算的账记成新戳)
  //   因子账依成本模型: 留存键 = 规格 + 本轮所见的成本模型代号 (重训 / 首次训成即不中; 盘上件的戳另含模型件的写时刻)
  const std::string cost_tag = "#c" + std::to_string(cost::cur_gen());
  const auto mem_key = [&](const FactorTask &t) { return t.sig() + cost_tag; };
  std::map<std::string, std::shared_ptr<const PortfolioLedger>> hit;
  std::vector<const FactorTask *> todo_f;
  std::map<const FactorTask *, uint64_t> stamp;
  for (const FactorTask &t : req.factors) {
    if (const auto *p = cache_.find(mem_key(t))) {
      hit.emplace(t.key, *p);
      continue;
    }
    const uint64_t s = stamp[&t] = factor_stamp(t);
    if (std::shared_ptr<const PortfolioLedger> b = req.reload ? nullptr : load_factor(t, s)) {
      cache_.put(mem_key(t), b, static_cast<double>(b->bytes()));
      hit.emplace(t.key, std::move(b));
    } else
      todo_f.push_back(&t);
  }
  const uint64_t bstamp = req.baskets ? basket_stamp(*req.baskets) : 0;
  const std::string bsig = req.baskets ? req.baskets->sig() : std::string{};
  const bool keep_b = req.baskets && bsig == quotes_sig_;
  {
    std::lock_guard<std::mutex> lock(mutex);
    msg.clear();
    res.factors = std::move(hit);
    if (!keep_b)
      res.quotes = {}, quotes_sig_.clear();
    ++res_gen;
  }
  cache_.trim([](double c) { return c > kKeepBytes; });
  publish();
  // 篮子 + 个股账是大件: 因子账先发布, 再读它
  market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> got;
  const bool disk_b = req.baskets && !keep_b && !req.reload && load_baskets(bstamp, got);
  if (disk_b) {
    quotes_sig_ = bsig;
    edit([&] {
      res.quotes = std::move(got);
      ++res_gen;
    });
  }

  std::map<std::tuple<factors::FactorLevelId, std::string, features::LibMask, rule::HoldId>, std::vector<const FactorTask *>> groups;
  for (const FactorTask *t : todo_f)
    groups[group_of(*t)].push_back(t);
  for (auto &[g, ts] : groups)
    std::sort(ts.begin(), ts.end(), [](const FactorTask *a, const FactorTask *b) {
      return std::tie(a->f.expr, a->f.frame, a->f.ret) < std::tie(b->f.expr, b->f.frame, b->f.ret);
    });
  const bool todo_b = req.baskets && !keep_b && !disk_b;
  jobs_done.store(0, std::memory_order_relaxed);
  jobs_total.store(static_cast<int>(todo_f.size()) + todo_b, std::memory_order_relaxed);
  if (groups.empty() && !todo_b)
    return true;

  factors::Lease F = lease();
  if (!F)
    return false;
  if (req.reload)
    F.S.clear();
  for (const auto &[g, ts] : groups) {
    const factors::Rc rc = eval_portfolio_group(ts, F, [&](size_t e, std::shared_ptr<const PortfolioLedger> b) {
      const double bytes = static_cast<double>(b->bytes());
      cache_.put(mem_key(*ts[e]), b, bytes);
      put([&](PortfolioResult &r) { r.factors[ts[e]->key] = b; });
      cache_.trim([](double c) { return c > kKeepBytes; });
      if (b->error.empty())
        save_factor(*ts[e], stamp.at(ts[e]), *b);
    });
    if (!settle(rc))
      return false;
  }
  if (!todo_b)
    return true;
  market::quote::PerMarket<std::shared_ptr<const PortfolioLedger>> q;
  const factors::Rc rc = eval_basket_ledgers(*req.baskets, F, q);
  if (!settle(rc))
    return false;
  if (rc == factors::Rc::Ok) {
    save_baskets(bstamp, q);
    [[maybe_unused]] const bool loaded = load_baskets(bstamp, q);
    assert(loaded);
  }
  quotes_sig_ = bsig;
  put([&](PortfolioResult &r) { r.quotes = std::move(q); });
  return true;
}

} // namespace alpha::app
