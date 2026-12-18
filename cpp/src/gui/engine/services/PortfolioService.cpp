// PortfolioService — 见头文件. include 因子 CPU 后端头 (EvalCpu → TS/CS Cpu.hpp, Stat/Cpu.hpp), 依赖受控浮点: CMake MATH_PRECISE 源.
#include "gui/engine/services/PortfolioService.hpp"

#include "cost/Model.hpp" // current_gen (因子账的内存留存键)
#include "disk/Disk.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "gui/engine/Engine.hpp"
#include "gui/engine/File.hpp"
#include "misc/profiler.hpp"
#include "misc/snap.hpp"
#include "shared/Basket.hpp"
#include "shared/SharedData.hpp"

#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <map>
#include <numeric>
#include <sstream>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

namespace GUI::Engine {

namespace {

using json = nlohmann::json;
using ojson = nlohmann::ordered_json;

disk::Key portfolio_key(const std::string &name) {
  assert(ValidFactorName(name) && "组合名: 仅 [A-Za-z0-9_]");
  return {.name = name};
}

// 因子所依的库 = 标签库 + 叶所在库 (同评估域)
LibMask task_libs(const FactorTask &t) { return libs_of(*t.scope.ft, pool_id(t.scope.pool), t.f.expr); }

// 同组 = 同评估域且同持有期 (一张森林只评这一个持有期; 跨持有期的因子不陪评别人的持有期)
std::tuple<FactorLevelId, std::string, LibMask, HoldId> group_of(const FactorTask &t) { return {t.scope.lv, t.scope.pool, task_libs(t), t.hold}; }

} // namespace

// ============================================================================
// 组合文件与请求解析
// ============================================================================

std::vector<std::string> ListPortfolios() {
  std::vector<std::string> names;
  for (const disk::Key &k : disk::list(disk::PortfolioFile))
    names.push_back(k.name);
  return names;
}

std::vector<PortfolioEntry> LoadPortfolio(const std::string &name) {
  const json j = json::parse(disk::read(disk::PortfolioFile, portfolio_key(name)), nullptr, /*allow_exceptions=*/false);
  assert(!j.is_discarded() && j.is_object() && j.contains("factors") && j["factors"].is_array() && "组合文件: 顶层须是 {factors: [...]}");
  std::vector<PortfolioEntry> es;
  for (const json &o : j["factors"]) {
    assert(o.is_object() && o.contains("pool") && o.contains("level") && o.contains("file") && o.contains("expr") && o.contains("hold") && o.contains("m") &&
           o.contains("n") && "组合文件: 条目缺键");
    PortfolioEntry e;
    e.pool = o["pool"].get<std::string>();
    e.lv = factor_level_of(o["level"].get<std::string>());
    e.file = o["file"].get<std::string>();
    e.expr = o["expr"].get<std::string>();
    [[maybe_unused]] const bool hold_ok = hold_parse(o["hold"].get<std::string>(), e.hold);
    assert(hold_ok && "组合文件: hold 须是持有期 token (5m / close / t1o / t1 …)");
    e.m = o["m"].get<int>();
    e.n = o["n"].get<int>();
    assert(e.m >= 0 && e.m < factor::stat::kBufRowN && e.n >= 0 && e.n < factor::stat::kBufs && "组合文件: 缓冲本 m / n 越界");
    es.push_back(std::move(e));
  }
  return es;
}

void SavePortfolio(const std::string &name, const std::vector<PortfolioEntry> &es) {
  std::ostringstream f;
  f << "{\n  \"factors\": [";
  for (size_t i = 0; i < es.size(); ++i) {
    const PortfolioEntry &e = es[i];
    ojson o;
    o["pool"] = e.pool;
    o["level"] = factor_level(e.lv).name;
    o["file"] = e.file;
    o["hold"] = std::string(hold_token(e.hold));
    o["m"] = e.m;
    o["n"] = e.n;
    o["expr"] = e.expr;
    f << (i ? ",\n    " : "\n    ") << o.dump();
  }
  f << (es.empty() ? "]\n}\n" : "\n  ]\n}\n");
  disk::write(disk::PortfolioFile, portfolio_key(name), f.str());
}

bool RenamePortfolio(const std::string &from, const std::string &to) {
  if (disk::exists(disk::PortfolioFile, portfolio_key(to)))
    return false;
  disk::rename(disk::PortfolioFile, portfolio_key(from), portfolio_key(to));
  return true;
}

void DeletePortfolio(const std::string &name) { disk::remove(disk::PortfolioFile, portfolio_key(name)); }

void ResolvePortfolio(const Feature &feature, const std::vector<PortfolioEntry> &es, std::vector<PortfolioItem> &out) {
  out.clear();
  std::map<std::string, Factor> loaded;
  for (const PortfolioEntry &e : es) {
    PortfolioItem it;
    it.e = e;
    it.name_en = std::filesystem::path(e.file).stem().string();
    const std::shared_ptr<const FeatureTable> ft = table_of(feature, e.lv);
    const FactorDir dir = factor_dir_of(e.pool, e.lv);
    const std::filesystem::path p = dir.path(e.file);
    const bool exists = std::filesystem::is_regular_file(p);
    auto [fit, fresh] = loaded.try_emplace(disk::path(dir.weight, dir.of(e.file)).string()); // 基各池共享: 按 (池, 基) = 权重文件分
    if (fresh && exists)
      fit->second = LoadFactor(dir, e.file, *ft);
    const Factor &f = fit->second;
    if (!exists) {
      it.missing = "因子基不存在: " + p.string();
    } else if (std::ranges::none_of(f.holds, [&](const FactorHold &h) { return h.weighted() && h.expr == e.expr; })) {
      it.missing = "该池权重里没有这个权重 (规范串 (含方向) 已变 / 未搜)";
    } else {
      it.name_cn = f.name_cn;
      it.frame = f.frame;
      it.ret = f.ret;
      if (!ft->y.has(e.hold))
        it.missing = "持有期 " + hold_name(e.hold) + " 不在该层标签里";
      for (const FactorHold &h : f.holds)
        if (h.weighted() && h.expr == e.expr && h.stat && h.stat->find_hold(e.hold))
          it.stat = std::make_shared<const EvalStat>(*h.stat);
    }
    out.push_back(std::move(it));
  }
}

std::optional<float> PortfolioItem::cap() const {
  const factor::stat::HoldStat *hs = stat ? stat->find_hold(e.hold) : nullptr;
  return hs ? std::optional<float>(stat->buf_of(*hs).hold[e.m][e.n]) : std::nullopt;
}

std::optional<factor::stat::Pnl> PortfolioItem::pnl(const Fee &fee, AmtId amt) const {
  const factor::stat::HoldStat *hs = stat ? stat->find_hold(e.hold) : nullptr;
  if (!hs)
    return std::nullopt;
  const BufStat &b = stat->buf_of(*hs);
  return factor::stat::pnl(*hs, factor::stat::per_period(*hs, b.ret[e.m][e.n]), b.flow[e.m][e.n], amt, fee);
}

void MakePortfolioRequest(const SharedData &data, std::vector<PortfolioItem> &items, bool reload, bool gpu, PortfolioRequest &req) {
  assert(!data.asset.items.empty() && "资产轴未就绪");
  req = PortfolioRequest{};
  req.reload = reload;
  for (PortfolioItem &it : items) {
    if (!it.missing.empty())
      continue;
    FactorTask t;
    if (!MakeFactorScope(data, table_of(data.feature, it.e.lv), it.e.pool, /*years=*/0, gpu, t.scope)) {
      it.missing = "标签库未建";
      continue;
    }
    t.key = it.e.key();
    t.f = it.ref();
    t.hold = it.e.hold;
    req.factors.push_back(std::move(t));
  }
  BasketTask b;
  if (MakeFactorScope(data, table_of(data.feature, kBasketLevel), pool_def(kAllPool).name, /*years=*/0, /*gpu=*/false, b.scope))
    req.baskets = std::move(b);
}

std::string BasketTask::sig() const {
  const FeatureLib &L = scope.libs[kAllBar];
  return L.dir + "#" + std::to_string(L.axis.hash) + "#" + std::to_string(L.dates.size()) + "#" + std::to_string(basket_table().hash());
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

// 因子组合账 = 顶端整组那一本 (Probe.hpp FlowP: 与 Run 换手同一核 BookP 的逐行形): 收益 (平仓行) + 流水 (建仓行; 各金额段冲击齐备)
using PortfolioProbes = Probes<FlowP>;

constexpr double kKeepBytes = static_cast<double>(size_t{1} << 30);

// ---- 账线的盘上缓存 (<库>/cache/ledger/, 随库重算一起清): 因子组合账一条目一件 (落因子池 Bar 库下, 名 = 规格 sig 的指纹) ⇄ 篮子 + 个股账一件 basket (落 all.bar 下)
//   件 = 头 (magic + 戳的指纹) + 账 (misc/snap.hpp 文件档: 尾标 + fsync + rename, 截断 / 半份的件当缺);
//   戳 = 规格 sig + kLedgerSemver + 后端 + 所依各库的清单 lib.json · 续算点 snapshot.bin 的落盘时刻 (因子账 = 标签库 + 叶所在库 ⇄ 篮子账 = all.bar)
//   + 成本模型的落盘时刻 (只因子账: 冲击平面; 篮子账不付冲击)
//   (续算跑完才落两者; 全量重算先落清单、跑完才落续算点 ⇒ 库没跑完时算的账, 跑完即对不上):
//   所依的库续算 / 重算、成本模型重训 (因子账)、换后端 → 对不上即重算覆盖; 不依的库 (如只用 Bar 叶的因子之于 Lob 库) 动了照读;
//   只存算成的 (error 空), 先发布后落盘. 重开程序 / 进程内重启 = 读盘即得, 不重算
constexpr uint64_t kLedgerMagic = 0x52454744454C4B53ULL; // "SKLEDGER" 小端
constexpr uint64_t kLedgerSemver = 1;                    // 账线口径变 (同规格出的账不同) 时 +1
struct LedgerHead {
  uint64_t magic = kLedgerMagic, stamp = 0;
  bool operator==(const LedgerHead &) const = default;
};

uint64_t fnv(std::string_view s) {
  uint64_t h = 0xcbf29ce484222325ULL;
  for (const char c : s)
    h = (h ^ static_cast<uint8_t>(c)) * 0x100000001b3ULL;
  return h;
}

int64_t mtime(const std::filesystem::path &p) {
  std::error_code ec;
  const auto t = std::filesystem::last_write_time(p, ec);
  return ec ? 0 : static_cast<int64_t>(t.time_since_epoch().count());
}

// 规格 sig 的戳 (见上): 后端 gpu / 所依的库 libs / 依不依成本模型 cost
uint64_t stamp_of(const std::string &sig, bool gpu, LibMask libs, bool cost) {
  std::string s = sig + "#" + std::to_string(kLedgerSemver) + "#" + (gpu ? "gpu" : "cpu");
  if (cost)
    s += "#" + std::to_string(mtime(disk::path(disk::CostModel)));
  for (const LibId l : lib_ids())
    if (libs & lib_bit(l))
      s += "#" + std::to_string(l) + ":" + std::to_string(mtime(disk::path(disk::LibManifest, lib_key(l)))) + ":" +
           std::to_string(mtime(disk::path(disk::LibSnapshot, lib_key(l))));
  return fnv(s);
}

std::filesystem::path ledger_file(LibId lib, std::string name) {
  disk::Key k = lib_key(lib);
  k.name = std::move(name);
  return disk::path(disk::LibLedgerFile, k);
}

template <class Ar>
void ledger_io(Ar &ar, LedgerLines &x) {
  ar(x.n);
  ar(x.P);
  misc::snap::items(ar, x.v);
  assert(x.v.size() == static_cast<size_t>(x.n) * static_cast<size_t>(x.P) && "账线缓存: 线形与长度不符");
}
template <class Ar>
void ledger_io(Ar &ar, PortfolioLedger &b) {
  ledger_io(ar, b.ret);
  for (LedgerLines &x : b.flow)
    ledger_io(ar, x);
  for (LedgerLines &x : b.pf.val)
    ledger_io(ar, x);
  for (LedgerLines &x : b.pf.alt)
    ledger_io(ar, x);
  ledger_io(ar, b.pf.cap);
  for (LedgerLines &x : b.pf.bal)
    ledger_io(ar, x);
  misc::snap::items(ar, b.dates);
  ar(b.lv);
  ar(b.amt);
  misc::snap::items(ar, b.keys);
}

// 件 (lib, name): 完整且头对得上戳 stamp 才读体 body(ar) (没有 / 不完整 / 对不上 → false) ⇄ 原子写
template <class Body>
bool ledger_read(LibId lib, const std::string &name, uint64_t stamp, Body &&body) {
  return misc::snap::read_file(ledger_file(lib, name), LedgerHead{.stamp = stamp}, body);
}
template <class Body>
void ledger_write(LibId lib, const std::string &name, uint64_t stamp, Body &&body) {
  misc::snap::write_file(ledger_file(lib, name), LedgerHead{.stamp = stamp}, body);
}

// 因子组合账: 落在因子池的 Bar 库下, 名 = 规格 sig 的指纹
LibId factor_lib(const FactorTask &t) { return lib_id(pool_id(t.scope.pool), TierId::Bar); }
std::string factor_name(const FactorTask &t) {
  char b[17];
  std::snprintf(b, sizeof(b), "%016llx", static_cast<unsigned long long>(fnv(t.sig())));
  return b;
}
uint64_t factor_stamp(const FactorTask &t) { return stamp_of(t.sig(), t.scope.gpu, task_libs(t), true); }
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
  assert(t.scope.pool == pool_def(kAllPool).name && "篮子账在 all 池日层: 只依 all.bar (估值叶 / 门控 / 选股表)");
  return stamp_of(t.sig(), t.scope.gpu, lib_bit(kAllBar), false);
}
bool load_baskets(uint64_t stamp, Quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &out) {
  Quote::PerMarket<std::shared_ptr<PortfolioLedger>> q;
  for (std::shared_ptr<PortfolioLedger> &x : q)
    x = std::make_shared<PortfolioLedger>();
  if (!ledger_read(kAllBar, kBasketLedger, stamp, [&](auto &ar) {
        for (const std::shared_ptr<PortfolioLedger> &x : q)
          ledger_io(ar, *x);
      }))
    return false;
  for (int k = 0; k < Quote::kMarkets; ++k)
    out[k] = std::move(q[k]);
  return true;
}
void save_baskets(uint64_t stamp, const Quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &q) {
  ledger_write(kAllBar, kBasketLedger, stamp, [&](auto &ar) {
    for (const std::shared_ptr<const PortfolioLedger> &x : q)
      ledger_io(ar, const_cast<PortfolioLedger &>(*x)); // 写向只读不改
  });
}

} // namespace

Rc EvalPortfolioGroup(std::span<const FactorTask *const> ts, Lease &F,
                      const std::function<void(size_t, std::shared_ptr<const PortfolioLedger>)> &on_book) {
  TraceN("PortfolioForest");
  assert(!ts.empty());
  const FactorScope &sc = ts.front()->scope;
  std::vector<FactorRef> refs;
  for (const FactorTask *t : ts) {
    assert(t->hold == ts.front()->hold && "一组同持有期 (group_of)");
    refs.push_back(t->f);
  }
  ForestPass<PortfolioProbes> p(sc, Holds::of({ts.front()->hold}), Roots(*sc.ft, refs));
  Job j;
  const Rc rc = eval_job(F, sc, p, j);
  if (aborted(rc))
    return rc;
  const std::vector<misc::Ymd> dates = rc == Rc::Ok ? j.dm.stat_dates() : std::vector<misc::Ymd>{};
  for (int e = 0; e < static_cast<int>(ts.size()); ++e) {
    const FactorTask &t = *ts[static_cast<size_t>(e)];
    auto b = std::make_shared<PortfolioLedger>();
    b->lv = t.scope.lv;
    if (b->error = p.why(e, rc, j); b->error.empty()) {
      const int hi = j.hd().at(t.hold);
      assert(hi >= 0);
      b->dates = dates;
      b->amt = t.scope.cost.amt;
      b->keys = {0};
      static_cast<BookLines &>(*b) = p.probes(e).at<FlowP>().books(hi);
    }
    if (on_book)
      on_book(static_cast<size_t>(e), std::move(b));
  }
  return rc;
}

Rc EvalBasketLedgers(const BasketTask &t, Lease &F, Quote::PerMarket<std::shared_ptr<const PortfolioLedger>> &out) {
  TraceN("PortfolioBaskets");
  assert(t.scope.ft->lv == kBasketLevel && "篮子账按日");
  BasketPass p(t.scope);
  Job j;
  const Rc rc = eval_job(F, t.scope, p, j);
  if (aborted(rc))
    return rc;

  Quote::PerMarket<std::shared_ptr<PortfolioLedger>> q;
  for (std::shared_ptr<PortfolioLedger> &x : q) {
    x = std::make_shared<PortfolioLedger>();
    x->lv = kBasketLevel;
    if (rc != Rc::Ok)
      x->error = j.why;
    else
      x->dates = j.dm.stat_dates();
  }
  if (rc == Rc::Ok) {
    q[Quote::kBasket]->keys.resize(basket_table().size());
    std::iota(q[Quote::kBasket]->keys.begin(), q[Quote::kBasket]->keys.end(), 0u);
    q[Quote::kStock]->keys = j.dm.rs.axis.ids;
    assert(std::ranges::is_sorted(q[Quote::kStock]->keys) && "池轴 sub → 全局 id 升序 (line_of 二分)");
    for (int k = 0; k < Quote::kMarkets; ++k)
      static_cast<Ledger &>(*q[k]) = std::move(p.books[k]);
  }
  for (int k = 0; k < Quote::kMarkets; ++k)
    out[k] = std::move(q[k]);
  return rc;
}

template <class Set>
void PortfolioService::put(Set &&set) {
  {
    std::lock_guard<std::mutex> lock(mutex);
    set(result);
    ++result_gen;
  }
  jobs_done.fetch_add(1, std::memory_order_relaxed);
  publish();
}

bool PortfolioService::run(PortfolioRequest &req) {
  if (req.reload)
    cache_.clear(), quotes_sig_.clear();
  // 内存留存 → 盘上缓存 (Recompute 不读盘) → 余下的才算;
  //   戳在算之前定, 落盘用同一个 (算到一半所依的库又落了新日 → 存下的戳对不上新库, 下次重算; 不会把旧库算的账记成新戳)
  //   因子账依成本模型: 留存键 = 规格 + 本轮所见的成本模型代号 (重训 / 首次训成即不中; 盘上件的戳另含模型件的写时刻)
  const std::string cost_tag = "#c" + std::to_string(cost::current_gen());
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
    message.clear();
    result.factors = std::move(hit);
    if (!keep_b)
      result.quotes = {}, quotes_sig_.clear();
    ++result_gen;
  }
  cache_.trim([](double c) { return c > kKeepBytes; });
  publish();
  // 篮子 + 个股账是大件: 因子账先发布, 再读它
  Quote::PerMarket<std::shared_ptr<const PortfolioLedger>> got;
  const bool disk_b = req.baskets && !keep_b && !req.reload && load_baskets(bstamp, got);
  if (disk_b) {
    {
      std::lock_guard<std::mutex> lock(mutex);
      result.quotes = std::move(got);
      ++result_gen;
    }
    quotes_sig_ = bsig;
    publish();
  }

  std::map<std::tuple<FactorLevelId, std::string, LibMask, HoldId>, std::vector<const FactorTask *>> groups;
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

  Lease F = lease();
  if (!F)
    return false;
  if (req.reload)
    F.S.clear();
  for (const auto &[g, ts] : groups) {
    const Rc rc = EvalPortfolioGroup(ts, F, [&](size_t e, std::shared_ptr<const PortfolioLedger> b) {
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
  Quote::PerMarket<std::shared_ptr<const PortfolioLedger>> q;
  const Rc rc = EvalBasketLedgers(*req.baskets, F, q);
  if (!settle(rc))
    return false;
  quotes_sig_ = bsig;
  put([&](PortfolioResult &r) { r.quotes = q; });
  if (rc == Rc::Ok)
    save_baskets(bstamp, q);
  return true;
}

} // namespace GUI::Engine
