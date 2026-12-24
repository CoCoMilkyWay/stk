#include "alpha/app/service/PortfolioService.hpp"

#include "alpha/engine/factors/load/Load.hpp"
#include "alpha/engine/portfolios/ledger/Basket.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/disk/Stripes.hpp"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <filesystem>
#include <map>
#include <numeric>
#include <set>
#include <utility>

namespace alpha::app {
namespace {

using factors::Rc;
using market::quote::kBasket;
using market::quote::kStock;
using portfolios::BasketPass;
using portfolios::Ledger;
using portfolios::LedgerLines;

struct Files {
  disk::Node head, block, day, tail;
};
constexpr Files kStocks{disk::StockBookHead, disk::StockBookBlock, disk::StockBookDay, disk::StockBookTail};
constexpr Files kBaskets{disk::BasketBookHead, disk::BasketBookBlock, disk::BasketBookDay, disk::BasketBookTail};

// 原料带可能回填末 kPendDays 行。首个要重落的收益来自前一批, 该批再由作业带足交接前带。
size_t stable(size_t days) { return days - std::min(days, size_t{rule::kPendDays}); }
size_t opening(size_t keep) { return keep ? keep - 1 : 0; }

struct Head {
  uint64_t magic = 0x534B424F4F4B5344ULL, axis = 0;
  size_t fields = 0;
  bool operator==(const Head &) const = default;
};

struct Index {
  std::vector<base::Ymd> dates;
  std::vector<uint8_t> slot; // 单日改写落另一槽, 换头后再撤旧件
  std::vector<uint64_t> keys;
  features::pool::BookSeed seed;
  disk::Layers layers;
  int64_t revision = 0;
  size_t sealed() const { return stable(dates.size()) / disk::kStripe; }
  template <class Ar>
  void snap(Ar &ar) {
    base::snap::items(ar, dates);
    base::snap::items(ar, slot);
    base::snap::items(ar, keys);
    base::snap::items(ar, seed.grow);
    base::snap::items(ar, seed.gain);
    layers.snap(ar);
    ar(revision);
  }
};

// 读写同一张字段表, 段内 [本][字段][日]。个股无替代权, 两类均不装冲击。
std::vector<LedgerLines *> columns(Ledger &b, bool basket) {
  std::vector<LedgerLines *> v{&b.ret};
  for (int i = 0; i < rule::flow_fields(false); ++i)
    v.push_back(&b.flow[i]);
  for (auto &x : b.pf.val)
    v.push_back(&x);
  if (basket)
    for (auto &x : b.pf.alt)
      v.push_back(&x);
  v.push_back(&b.pf.cap);
  for (auto &x : b.pf.bal)
    v.push_back(&x);
  return v;
}

struct Cache {
  const features::store::Lib &lib;
  const std::vector<base::Ymd> &dates;
  const disk::Key key;
  const bool basket;
  const Files files;
  Head head;
  Index index;
  size_t keep = 0;
  int64_t revision;
  std::shared_ptr<PortfolioLedger> view;

  Cache(const factors::FactorScope &sc, bool baskets, int64_t rev)
      : lib(sc.libs[features::kAllBar]), dates(sc.libs.dates(features::kAllBar)), key(features::store::lib_key(lib.id)),
        basket(baskets), files(basket ? kBaskets : kStocks), revision(rev) {
    Ledger b;
    head.axis = lib.axis.hash;
    head.fields = columns(b, basket).size();
  }
  disk::Node node(size_t day, size_t n) const { return n > 1 ? files.block : index.slot[day] ? files.tail
                                                                                             : files.day; }
  disk::Key at(size_t day) const {
    auto k = key;
    k.date = dates[day];
    return k;
  }
  bool changed() const { return basket && index.keys != features::pool::basket_table().keys(); }
  bool ready() const { return view && keep == dates.size() && !changed(); }

  bool map() {
    auto b = std::make_shared<PortfolioLedger>();
    b->lv = kBasketLevel;
    b->dates = index.dates;
    if (basket) {
      b->keys.resize(index.keys.size());
      std::iota(b->keys.begin(), b->keys.end(), 0u);
    } else
      b->keys = lib.axis.ids;
    const size_t rows = b->lines(), fields = head.fields;
    auto pages = std::make_shared<factor::stat::LedgerPages>();
    pages->days.reserve(b->dates.size());
    pages->rows.reserve(index.sealed() + b->dates.size() - index.sealed() * disk::kStripe);
    struct Data {
      const float *p;
      size_t count;
    };
    std::map<size_t, std::map<uint32_t, Data>> src;
    if (basket && !index.layers.open(disk::BookPatch, key, rows, [&](size_t day, uint32_t file, auto data, size_t bytes) {
          src[day].emplace(file, Data{reinterpret_cast<const float *>(data.get()), bytes / sizeof(float)});
          pages->hold.push_back(std::move(data));
        }))
      return false;
    bool ok = true;
    disk::stripes(b->dates.size(), index.sealed(), [&](size_t day, size_t n) {
      if (!ok)
        return;
      base::snap::FileLoad ar(disk::path(node(day, n), at(day)));
      if (!ar.ok() || !ar.left() || ar.left() % (fields * n * sizeof(float))) {
        if (ar.there())
          disk::bad(node(day, n), at(day), "账段不完整");
        ok = false;
        return;
      }
      const size_t count = ar.left() / sizeof(float);
      auto data = ar.view<float>(count);
      const auto it = index.layers.pages.find(day);
      auto &lines = pages->rows.emplace_back();
      lines.reserve(rows);
      if (it == index.layers.pages.end()) {
        assert(count == fields * n * rows);
        for (size_t i = 0; i < rows; ++i)
          lines.push_back(data.get() + i * fields * n);
      } else {
        auto &sources = src[day];
        sources.emplace(0, Data{data.get(), count});
        for (const auto &x : it->second.rows) {
          const Data &m = sources.at(x.file);
          assert(x.row < m.count / (fields * n));
          lines.push_back(m.p + x.row * fields * n);
        }
      }
      pages->hold.push_back(std::move(data));
      for (size_t j = 0; j < n; ++j)
        pages->days.push_back({lines.data(), n, j});
    });
    if (!ok)
      return false;
    size_t field = 0;
    for (auto *c : columns(*b, basket)) {
      c->n = static_cast<int>(rows);
      c->P = static_cast<int>(b->dates.size());
      c->mapped = pages;
      c->field = field++;
    }
    view = std::move(b);
    return true;
  }

  void prune() const {
    std::set<std::pair<disk::Node, base::Ymd>> used;
    disk::stripes(index.dates.size(), index.sealed(), [&](size_t day, size_t n) { used.emplace(node(day, n), dates[day]); });
    for (const auto file : {files.block, files.day, files.tail})
      for (const auto &k : disk::list(file, key))
        if (!used.contains({file, k.date}))
          disk::remove(file, k);
    if (basket)
      index.layers.prune(disk::BookPatch, key);
  }

  void read_head() {
    if (!disk::load_snap(files.head, key, head, [&](auto &ar) { index.snap(ar); }) ||
        !features::pool::extends(index.dates, dates) || index.slot.size() != index.dates.size()) {
      index = {};
      return;
    }
    keep = index.dates == dates && index.revision == revision ? dates.size() : stable(index.dates.size());
  }

  void open() {
    if (index.dates.empty())
      return;
    if (map())
      prune();
    else {
      index = {};
      keep = 0;
    }
  }

  const float *old(size_t row, size_t day) const {
    const auto &d = view->ret.mapped->days[day];
    assert(!d.offset);
    return d.rows[row];
  }

  // 日尾与历史覆盖可在同一次更新出现。跨封块界的旧日从映射转置, 新日从本趟输出取。
  void commit(Ledger *tail, Ledger *delta, features::pool::BookSeed seed) {
    if (ready())
      return;
    const size_t fields = head.fields, first = opening(keep);
    const bool changed_rows = changed(), rekey = keep && changed_rows;
    Index next;
    next.dates = dates;
    next.revision = revision;
    next.slot = index.slot;
    next.slot.resize(dates.size());
    if (basket) {
      next.keys = features::pool::basket_table().keys();
      next.seed = tail ? std::move(seed) : std::move(index.seed);
    }
    const size_t rows = basket ? next.keys.size() : lib.axis.size();
    const auto keys = rekey ? disk::Rekey(index.keys, next.keys) : disk::Rekey({}, {});
    disk::Patch patch(index.layers, keys, disk::BookPatch, key);
    std::vector<uint32_t> slot(rekey ? rows : 0);
    for (uint32_t i = 0; i < keys.fresh.size(); ++i)
      slot[keys.fresh[i]] = i;
    const auto added = delta ? columns(*delta, true) : std::vector<LedgerLines *>{};
    const auto recent = tail ? columns(*tail, basket) : std::vector<LedgerLines *>{};
    std::vector<float> data;
    if (!view)
      disk::remove(files.head, key);
    const auto reuse = [&](size_t day, size_t n) {
      if (!rekey) {
        if (const auto it = index.layers.pages.find(day); it != index.layers.pages.end())
          next.layers.pages.emplace(day, it->second);
        return;
      }
      patch.add(day, [&](base::TmpFile &out, std::span<const uint32_t> put) {
        data.resize(put.size() * fields * n);
        for (size_t i = 0; i < put.size(); ++i) {
          const uint32_t b = put[i], prev = keys.from[b];
          float *dst = data.data() + i * fields * n;
          if (prev != UINT32_MAX)
            std::copy_n(old(prev, day), fields * n, dst);
          else
            for (size_t f = 0; f < fields; ++f)
              std::copy_n(added[f]->at(static_cast<int>(slot[b])) + day, n, dst + f * n);
        }
        out.put(data.data(), data.size() * sizeof(float));
      });
    };
    const auto same_day = [&](size_t day) {
      if (!changed_rows && !index.layers.pages.contains(day))
        return !std::memcmp(old(0, day), data.data(), data.size() * sizeof(float));
      if (changed_rows && !rekey)
        return false;
      for (size_t b = 0; b < rows; ++b) {
        const size_t prev = rekey ? keys.from[b] : b;
        if (prev != UINT32_MAX && std::memcmp(old(prev, day), data.data() + b * fields, fields * sizeof(float)))
          return false;
      }
      return true;
    };
    disk::stripes(dates.size(), next.sealed(), [&](size_t day, size_t n) {
      if (day + n <= keep && (n == 1 || day < index.sealed() * disk::kStripe))
        return reuse(day, n);
      data.resize(rows * fields * n);
      const size_t prefix = day < keep ? keep - day : 0;
      assert(prefix < n && tail);
      for (size_t b = 0; b < rows; ++b) {
        const size_t prev = rekey ? keys.from[b] : b;
        for (size_t f = 0; f < fields; ++f) {
          float *dst = data.data() + (b * fields + f) * n;
          for (size_t j = 0; j < prefix; ++j)
            dst[j] = prev == UINT32_MAX ? added[f]->at(static_cast<int>(slot[b]))[day + j] : old(prev, day + j)[f];
          std::copy_n(recent[f]->at(static_cast<int>(b)) + (day + prefix - first), n - prefix, dst + prefix);
        }
      }
      disk::Node file = n == 1 ? files.day : files.block;
      if (n == 1 && day < index.dates.size()) {
        if (same_day(day))
          return reuse(day, n);
        next.slot[day] ^= 1;
        file = next.slot[day] ? files.tail : files.day;
      }
      base::snap::FileSave ar(disk::path(file, at(day)));
      ar.raw(data.data(), data.size() * sizeof(float));
      ar.done();
    });
    if (rekey)
      next.layers = patch.finish();
    disk::save_snap(files.head, key, head, [&](auto &ar) { next.snap(ar); });
    index = std::move(next);
    keep = dates.size();
    [[maybe_unused]] const bool mapped = map();
    assert(mapped);
    prune();
  }
};

// 定域后只把交接带和要算的日交给装载器, 不让全期预算或块界扩大续算窗。
Rc compute(factors::Lease &F, const factors::FactorScope &sc, BasketPass &pass, size_t first, std::string &why) {
  factors::Job j;
  Rc rc = factors::bind_job(F, sc, pass.need(), j);
  if (rc == Rc::Ok) {
    auto &dm = j.dm;
    assert(!dm.warm && first < dm.dates.size());
    const size_t start = BasketPass::source(dm.dates, first);
    dm.days.erase(dm.days.begin(), dm.days.begin() + static_cast<ptrdiff_t>(start));
    dm.dates.erase(dm.dates.begin(), dm.dates.begin() + static_cast<ptrdiff_t>(start));
    dm.warm = first - start;
    rc = factors::plan_job(F, j);
    if (rc == Rc::Ok)
      rc = factors::run_job(F, j, pass);
  }
  why = std::move(j.why);
  return rc;
}

Rc update(factors::Lease &F, const factors::FactorScope &sc, Cache &stock, Cache &basket, std::string &why) {
  if (!stock.ready() && stock.keep != basket.keep) {
    const size_t first = opening(stock.keep);
    BasketPass pass(sc, first, nullptr, false, {});
    if (const Rc rc = compute(F, sc, pass, first, why); rc != Rc::Ok)
      return rc;
    stock.commit(&pass.books.stock, nullptr, {});
  }
  if (basket.ready())
    return Rc::Ok;
  const size_t first = opening(basket.keep);
  const bool extend = !basket.view || basket.keep < basket.dates.size();
  BasketPass tail(sc, first, stock.ready() ? stock.view.get() : nullptr, true, {});
  if (extend) {
    if (first)
      tail.seed = basket.index.seed;
    if (const Rc rc = compute(F, sc, tail, first, why); rc != Rc::Ok)
      return rc;
    if (!stock.ready()) {
      stock.commit(&tail.books.stock, nullptr, {});
      tail.books.stock = {};
    }
  }
  Ledger delta;
  if (basket.keep && basket.changed()) {
    const disk::Rekey keys(basket.index.keys, features::pool::basket_table().keys());
    if (!keys.fresh.empty()) {
      BasketPass patch(sc, 0, stock.view.get(), true, keys.fresh);
      if (const Rc rc = compute(F, sc, patch, 0, why); rc != Rc::Ok)
        return rc;
      delta = std::move(patch.books.basket);
    }
  }
  basket.commit(extend ? &tail.books.basket : nullptr, &delta, std::move(tail.seed));
  return Rc::Ok;
}

} // namespace

Rc quote_books(const BasketTask &t, factors::Lease *lease, bool reload, QuoteBooks &out) {
  TRACE_N("PortfolioBaskets");
  assert(t.scope.lv == kBasketLevel && !t.scope.years && !t.scope.clipped());
  const auto key = features::store::lib_key(features::kAllBar);
  const auto snapshot = disk::path(disk::LibSnapshot, key);
  const int64_t revision = std::filesystem::exists(snapshot) ? std::filesystem::last_write_time(snapshot).time_since_epoch().count() : 0;
  Cache stock(t.scope, false, revision), basket(t.scope, true, revision);
  if (!reload) {
    stock.read_head();
    basket.read_head();
    if (!lease && (stock.keep != stock.dates.size() || basket.keep != basket.dates.size() || basket.changed()))
      return Rc::Empty;
    stock.open();
    basket.open();
  }
  if (!stock.ready() || !basket.ready()) {
    if (!lease)
      return Rc::Empty;
    std::string why;
    const Rc rc = update(*lease, t.scope, stock, basket, why);
    if (rc != Rc::Ok) {
      if (!factors::aborted(rc))
        for (auto &x : out) {
          auto b = std::make_shared<PortfolioLedger>();
          b->lv = kBasketLevel;
          b->error = why;
          x = std::move(b);
        }
      return rc;
    }
  }
  assert(stock.ready() && basket.ready());
  out[kStock] = std::move(stock.view);
  out[kBasket] = std::move(basket.view);
  return Rc::Ok;
}

} // namespace alpha::app
