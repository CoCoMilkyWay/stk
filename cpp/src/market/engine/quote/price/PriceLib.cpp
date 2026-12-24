#include "features/engine/pool/BasketTable.hpp"
#include "market/engine/quote/price/price_lib/Common.hpp"

#include "data/engine/fund/Axis.hpp"
#include "features/engine/pool/Select.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/disk/Snap.hpp"
#include "market/engine/quote/price/Synth.hpp"
#include "market/engine/quote/route/StockRoute.hpp"

#include <bit>
#include <map>

namespace market::quote {

using base::snap::items;

namespace {

size_t seed_row(std::span<const base::Ymd> dates) {
  const size_t r = features::pool::src_of(features::pool::kRebalWeek, dates, dates.back());
  return r == SIZE_MAX ? 0 : r;
}

// 一类的首日 (只定成员, 无根): 空段
std::shared_ptr<const Seg> first_day(Kind s, const disk::Key &lib, base::Ymd d, uint64_t tag) {
  disk::ensure(kKindDir[s], lib);
  const std::filesystem::path p = disk::path(kFiles[s].day, at_day(lib, d));
  DayBuild{}.write(p, tag);
  return std::make_shared<const Seg>(p);
}

// 从近到远只解额。前 n 个有成交日的逐槽和在 n = 5 / 20 时各取一次; 行情日已入库则移出末日、补进第 n+1 日。
void amount_profile(const PriceStore &store, Kind kind, uint32_t key, size_t last, AmountProfile &out) {
  const auto &parts = store.kind[kind];
  std::array<double, kSlots> sum{}, newest{};
  size_t n = 0, shift = 0;
  bool complete = true;
  for (auto p = parts.rbegin(); p != parts.rend(); ++p) {
    uint32_t row = key;
    const Part &src = store.resolve(kind, *p, row);
    const RowAt *r = src.seg->row(row);
    if (!r)
      continue;
    for (uint64_t mask = r->day; mask; mask ^= std::bit_floor(mask)) {
      const size_t j = std::bit_width(mask) - 1;
      const Slot *m = src.seg->min(*r, j);
      ++n;
      if (p->day + j == last)
        shift = 1;
      // 缺分钟的成交日不能当成零额或跳过。只有末日本身不在 last 窗内。
      if (!m && n > shift)
        return;
      if (m) {
        double a = 0;
        for (size_t s = 0; s < kSlots; ++s) {
          if (m[s].c != kNoBar)
            a += unpack_amount(m[s]);
          sum[s] += a;
        }
        if (n == 1 && shift)
          newest = sum;
      } else
        complete = false;
      for (size_t k = 0; k < kAmountDays.size(); ++k) {
        const size_t days = kAmountDays[k];
        if (n == days && complete)
          for (size_t s = 0; s < kSlots; ++s)
            out.next[k][s] = static_cast<float>(sum[s] / days);
        if (n == days + shift)
          for (size_t s = 0; s < kSlots; ++s)
            out.last[k][s] = static_cast<float>((sum[s] - newest[s]) / days);
      }
      if (n == kAmountDays.back() + shift)
        return;
    }
  }
}

} // namespace

int PriceLib::threads() {
  const base::MemUsage mu = base::mem_usage();
  const size_t n = (mu.total_bytes - mu.used_bytes) / 2 / kThreadBytes;
  return static_cast<int>(std::clamp<size_t>(n, 1, static_cast<size_t>(base::exec::hw())));
}

PriceLib::PriceLib(std::shared_ptr<const Calendar> cal, Binds binds) : cal_(std::move(cal)), binds_(std::move(binds)) {
  assert(cal_ && !cal_->days.empty() && binds_.basket && binds_.foreign);
  start();
}
PriceLib::~PriceLib() {
  quit_.store(true, std::memory_order_relaxed);
  stop();
}

template <class Ar>
void PriceLib::snap(Ar &ar) {
  ar(prefix_);
  ar(table_);
  items(ar, bkeys_);
  items(ar, dates_);
  ar(lib_days_);
  ar(fund_days_);
  ar(bdays_);
  for (size_t &n : sealed_)
    ar(n);
  for (std::vector<Link> &l : link_)
    items(ar, l);
}

void PriceLib::save_head() {
  disk::save_snap(disk::RunLibPriceHead, lib_, head_, [&](auto &ar) { snap(ar); });
}

template <class Ar>
void PriceLib::hand(Ar &ar) {
  if constexpr (Ar::kLoad)
    basket_ = std::make_shared<BasketHandoff>();
  auto &[mem, level] = *basket_;
  items(ar, mem.id);
  items(ar, mem.at);
  items(ar, mem.ws);
  items(ar, mem.cap);
  items(ar, level);
  items(ar, grow_);
  for (Kind k : {kStock, kBasket}) {
    auto &p = store_->amount[k];
    if constexpr (Ar::kLoad)
      p = ar.template view<AmountProfile>(rows(k));
    else
      ar.raw(p.get(), rows(k) * sizeof(AmountProfile));
  }
}

PriceStamp PriceLib::stamp() const {
  const uint64_t spine = base::hash::fnv_bytes(prefix_, dates_.data(), dates_.size() * sizeof(base::Ymd));
  return {head_.lib, table_, spine, dates_.back(), dates_.size(), lib_days_, fund_days_};
}

bool PriceLib::open_kind(Kind s) {
  if (!kFiles[s].open(store_->kind[s], lib_, days(s), sealed_[s], [&](size_t i) { return dates_[i]; }))
    return false;
  if (s == kStock)
    return true;
  const auto key = disk::numbered(lib_, table_);
  if (disk::exists(disk::PriceMap, key) && !disk::load_snap(disk::PriceMap, key, table_, [&](auto &ar) { store_->layers.snap(ar); }))
    return false;
  return bind_baskets();
}

bool PriceLib::bind_baskets() {
  auto &pages = store_->layers.pages;
  auto &routes = store_->routes;
  routes.clear();
  routes.resize(bdays_);
  // 截掉的补段与后来封的块不再引用换表时的行表。
  std::map<size_t, std::map<uint32_t, Part>> parts;
  for (const Part &p : store_->kind[kBasket])
    if (p.seg->tag() != table_) {
      if (!pages.contains(p.day))
        return false;
      parts[p.day].emplace(0, p);
    }
  std::erase_if(pages, [&](const auto &x) { return !parts.contains(x.first); });
  if (!store_->layers.open(disk::PricePatch, lib_, rows(kBasket), [&](size_t day, uint32_t file, auto data, size_t bytes) {
        auto seg = std::make_shared<const Seg>(std::move(data), bytes);
        assert(seg->days() == parts.at(day).at(0).seg->days());
        parts.at(day).emplace(file, Part{day, std::move(seg)});
      }))
    return false;
  for (const auto &[day, page] : pages) {
    const auto &sources = parts.at(day);
    routes[day].reserve(page.rows.size());
    for (const auto &x : page.rows)
      routes[day].push_back({sources.at(x.file), x.row});
  }
  return true;
}

void PriceLib::wipe(const std::vector<base::Ymd> &dates) {
  store_ = std::make_unique<PriceStore>();
  dates_ = {dates.front()}, lib_days_ = 1, fund_days_ = 0, sealed_[kStock] = 0;
  link_[kStock].assign(data::fund::asset_axis().size(), Link{});
  prefix_ = data::fund::asset_axis().hash_at(rows(kStock));
  disk::remove(disk::RunLibPrice, lib_);
  store_->kind[kStock].push_back({0, first_day(kStock, lib_, dates_[0], 0)});
  wipe_baskets();
}

void PriceLib::wipe_baskets() {
  const features::pool::BasketTable &bt = features::pool::basket_table();
  table_ = bt.hash(), bkeys_ = bt.keys(), bdays_ = 1, sealed_[kBasket] = 0;
  link_[kBasket].assign(bt.size(), Link{});
  disk::remove(kKindDir[kBasket], lib_);
  store_->layers = {}, store_->routes.clear();
  store_->kind[kBasket].clear();
  store_->kind[kBasket].push_back({0, first_day(kBasket, lib_, dates_[0], table_)});
  save_head();
}

void PriceLib::reopen(const features::store::Lib &lib, const std::vector<base::Ymd> &dates) {
  lib_ = features::store::lib_key(lib.id);
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  const Head want{kMagic, lib.axis.hash, dates.front()};
  const auto fits = [&] { return head_ == want && features::pool::extends(std::span(dates_).first(lib_days_), dates); };
  if (!(store_ && fits())) {
    store_ = std::make_unique<PriceStore>();
    head_ = {}, prefix_ = table_ = 0, dates_.clear(), lib_days_ = fund_days_ = bdays_ = 0, sealed_ = {}, link_ = {}, at_ = {};
    if (disk::load_snap(disk::RunLibPriceHead, lib_, want, [&](auto &ar) { // 无件 / 过期 / 坏: 半份状态由下面 wipe 整份重置
          snap(ar);
          disk::need(lib_days_ >= 1 && lib_days_ + fund_days_ <= dates_.size() && bdays_ >= 1 && bdays_ <= dates_.size(), "head.bin: 段日数越界");
          disk::need(sealed_[kStock] * kB <= lib_days_ && sealed_[kBasket] * kB <= std::min(bdays_, lib_days_), "head.bin: 封块数越界");
        }))
      head_ = want;
    if (!(fits() && rows(kStock) <= ax.size() && ax.hash_at(rows(kStock)) == prefix_ && open_kind(kStock))) {
      head_ = want;
      wipe(dates);
    } else if (!open_kind(kBasket))
      wipe_baskets();
  }
  store_->layers.prune(disk::PricePatch, lib_);
  for (const auto &k : disk::list(disk::PriceMap, lib_))
    if (k.name != std::to_string(table_))
      disk::remove(disk::PriceMap, k);
  if (rows(kStock) < ax.size()) { // 资产轴长了: 新行的链自无起
    link_[kStock].resize(ax.size());
    prefix_ = ax.hash_at(rows(kStock));
    save_head();
  }
}

void PriceLib::cut(size_t D) {
  assert(D >= lib_days_ && D <= dates_.size());
  const std::vector<base::Ymd> gone(dates_.begin() + static_cast<ptrdiff_t>(D), dates_.end());
  dates_.resize(D), fund_days_ = std::min(fund_days_, D - lib_days_), bdays_ = std::min(bdays_, D);
  store_->routes.resize(std::min(store_->routes.size(), D));
  auto &pages = store_->layers.pages;
  pages.erase(pages.lower_bound(D), pages.end());
  save_head();
  for (auto &ps : store_->kind)
    while (ps.back().day >= D)
      ps.pop_back();
  for (const base::Ymd d : gone)
    for (const Files &files : kFiles)
      disk::remove(files.day, at_day(lib_, d));
}

bool PriceLib::sync(const features::store::Lib &lib, const std::vector<base::Ymd> &dates, base::Ymd mark) {
  assert(dates.size() >= 2 && mark > 0);
  reopen(lib, dates);
  const std::vector<base::Ymd> &trading = cal_->days;
  const size_t lo = base::upper(trading, dates.back()), mid = std::max(lo, base::upper(trading, mark));
  size_t hi = mid;
  while (hi < trading.size() && disk::exists(disk::QuoteDay, {.date = trading[hi]}))
    ++hi;
  const std::span<const base::Ymd> after = std::span(trading).subspan(lo, hi - lo);
  const std::vector<base::Ymd> tail(after.begin(), after.end());
  const size_t F = mid - lo;
  const bool grow = lib_days_ < dates.size();
  const bool rekey = table_ != features::pool::basket_table().hash(); // 篮子表换了: 篮子类按身份重排 (refold)
  size_t keep = 0;                                                    // 补段留着的日: 库段没长时, 打头 (日, 截) 都不变的
  if (!grow)
    while (keep < std::min(dates_.size() - lib_days_, tail.size()) && dates_[lib_days_ + keep] == tail[keep] && (keep < fund_days_) == (keep < F))
      ++keep;
  const HandHead hand_head{.at = stamp(), .next = cal_->next(dates_.back()), .rows = {rows(kStock), rows(kBasket)}};
  const bool loaded = at_ == hand_head.at;
  const bool ready = bdays_ == dates_.size() && (loaded || disk::load_snap(disk::RunLibPriceHand, lib_, hand_head, [&](auto &ar) { hand(ar); }));
  const bool append = !rekey && ready && !grow && dates_.size() == lib_days_ + keep;
  if (append && keep == tail.size()) {
    at_ = hand_head.at;
    if (!loaded)
      binds_.basket(basket_);
    return true;
  }
  at_ = {};
  store_->amount_from.clear();
  bool history = !ready;
  if (rekey) {
    const disk::Rekey keys(bkeys_, features::pool::basket_table().keys());
    history |= !keys.fresh.empty();
    if (ready && !grow && dates_.size() == lib_days_ + keep && keep == tail.size())
      store_->amount_from = keys.from;
  }
  if (store_->amount_from.empty())
    store_->amount = {};
  std::shared_ptr<const features::pool::Picks> pk;
  if (!append) {
    if (!history) {
      const size_t first = seed_row(std::span(dates).first(lib_days_));
      pk = features::pool::price_picks(lib, std::span(dates).subspan(first), grow_, quit_, *this);
    } else
      pk = features::pool::picks(lib, dates, quit_, *this);
    if (!pk) {
      doing.store(Step::Wait, std::memory_order_relaxed);
      return false;
    }
    const auto &s = *pk->strip;
    const auto seed = std::span(s.grow).subspan(seed_row(s.dates) * s.A(), s.A());
    grow_.assign(seed.begin(), seed.end());
  }
  if (dates_.size() > lib_days_ + keep)
    cut(lib_days_ + keep);
  // 进度一次定总量: 个股库段新日 + 补段要算的日 + 篮子类要重排的日 + 要合成的日 (日脊终长 = 库日轴 + 补段)
  doing.store(Step::Sync, std::memory_order_relaxed);
  begin(base::Phase::Loading, (grow ? dates.size() - lib_days_ : 0) + (tail.size() - keep) + (rekey ? bdays_ : 0) + (dates.size() + tail.size() - bdays_));

  // 篮子类跟得上 (表没换, 日数同个股类) → 库段新日的篮子同趟合成, 不回读个股段
  if (grow && !lib_pass(lib, dates, !rekey && bdays_ == lib_days_ ? pk.get() : nullptr))
    return false;
  if (!fill(tail, F, keep) || (rekey && !refold(*pk)) || !fold(pk.get()))
    return false;
  drop_archived(dates_[lib_days_ + fund_days_ - 1]);
  at_ = stamp();
  binds_.basket(basket_);
  return true;
}

bool PriceLib::run(PriceRequest &req) {
  assert(req.wants.size() <= kMinuteHistories && "请求超出留存");
  assert(std::ranges::all_of(req.wants, [](Ref r) { return r.ok() && r.kind < kMarkets; }));
  const auto to = [&](Step s) { doing.store(s, std::memory_order_relaxed); };
  if (!spine_ || synced_ != req.water) {
    to(Step::Check);
    const features::pool::AllBar ab = features::pool::all_bar("行情历史由 all.bar 特征库合成");
    if (!ab.lack.empty()) {
      to(Step::Idle);
      if (!res || res->lack != ab.lack)
        post(std::make_shared<Prices>(Prices{.lack = ab.lack}));
      return true;
    }
    const PriceStamp before = at_;
    if (!sync(ab.lib, ab.dates, req.water.fund))
      return false;
    synced_ = req.water;
    if (!spine_ || before != at_ || !store_->amount[kStock]) {
      to(Step::Rebuild);
      rebuild();
    }
  }
  // 日脊就绪即发常驻历史, 个股和篮子不等账户回放与外盘合成.
  if (!res || !res->view || res->view->dates != spine_)
    offer();
  if (!account_.tape || account_.in != req.account) {
    to(Step::Replay);
    account_ = account_history(req.account, dates_, [&](uint32_t id, size_t from) { return series({kStock, id}, Depth::Minute, from); });
  }
  if (!foreign_.tape || foreign_.in != req.foreign) {
    to(Step::Project);
    foreign_ = foreign_history(req.foreign, foreign_, fstore_, pool_, board());
    ForeignHandoff h{.done = req.foreign.raw->done};
    for (size_t k = 0; k < kForeigns; ++k)
      if (const auto &s = (*foreign_.tape)[k])
        h.close[k] = s->daily.back().close;
    binds_.foreign(h);
  }
  to(Step::Read);
  begin(base::Phase::Running, req.wants.size());
  for (Ref r : req.wants) {
    if (cancel_.load(std::memory_order_relaxed)) {
      offer(); // 新请求只打断按需读, 已完成的派生和全史仍可用
      return false;
    }
    if (row_at(resident_[r.kind], r.key))
      kept_.get(r, [&] { return series(r, Depth::Minute); }, kMinuteHistories);
    publish(1);
  }
  to(Step::Idle);
  offer();
  return true;
}

void PriceLib::offer() {
  auto view = res ? res->view : nullptr;
  PriceView v{.stamp = at_, .dates = spine_, .tape = {resident_[kStock], resident_[kBasket], account_.tape, foreign_.tape}, .census = census_, .ledger = account_.extra};
  v.full.reserve(kMinuteHistories);
  kept_.each([&](Ref r, const auto &s) { v.full.emplace_back(r, s); });
  std::ranges::sort(v.full, {}, &PriceView::Full::first);
  if (!view || view->dates != spine_ || view->tape != v.tape || view->full != v.full || view->ledger != v.ledger)
    view = std::make_shared<const PriceView>(std::move(v));
  else if (res->basket == basket_ && res->clocks == foreign_.extra)
    return;
  post(std::make_shared<Prices>(Prices{std::move(view), basket_, foreign_.extra}));
}

void PriceLib::rebuild() {
  kept_.clear();
  account_ = {};
  spine_ = std::make_shared<const std::vector<base::Ymd>>(dates_);
  const bool build = !store_->amount[kStock], remap = !store_->amount_from.empty();
  for (Kind kind : {kStock, kBasket}) {
    auto t = std::make_shared<Tape>(rows(kind));
    const Depth depth = resident_depth(kind);
    const auto &parts = store_->kind[kind];
    const auto old = store_->amount[kind];
    std::shared_ptr<AmountProfile[]> profiles;
    if (build || (remap && kind == kBasket)) {
      profiles = std::make_shared<AmountProfile[]>(t->size());
      store_->amount[kind] = {profiles, profiles.get()};
    }
    const size_t window = build ? kAmountDays.back() + 1 : kTailDays;
    const size_t first = dates_.size() - std::min(dates_.size(), window);
    pool_.tasks(static_cast<int>(parts.size()), [&](int j, int) {
      const Part &p = parts[parts.size() - 1 - static_cast<size_t>(j)];
      const size_t end = p.day + p.seg->days();
      // 有量能列时常驻表只建分钟视图, 不触碰全市场的分钟页。
      if (end > first || depth == Depth::Daily)
        p.seg->will_resident(build && end > first ? end - std::max(first, p.day) : 0);
    });
    pool_.tasks(static_cast<int>(t->size()), [&](int j, int) {
      const auto key = static_cast<uint32_t>(j);
      (*t)[key] = series({kind, key}, depth);
      if (profiles && (*t)[key]) {
        if (remap && store_->amount_from[key] != UINT32_MAX)
          profiles[key] = old.get()[store_->amount_from[key]];
        else
          amount_profile(*store_, kind, key, dates_.size() - 1, profiles[key]);
      }
    });
    resident_[kind] = std::move(t);
  }
  if (build || remap) {
    const HandHead h{.at = at_, .next = cal_->next(dates_.back()), .rows = {rows(kStock), rows(kBasket)}};
    disk::save_snap(disk::RunLibPriceHand, lib_, h, [&](auto &ar) { hand(ar); });
    store_->amount_from.clear();
  }
  census_ = std::make_shared<const Census>(census(basket_->mem, rows(kBasket)));
}

std::shared_ptr<const Series> PriceLib::series(Ref ref, Depth depth, size_t from) const {
  assert(ref.ok() && ref.kind < kMarkets);
  struct Run {
    const Part &part;
    const RowAt &row;
    uint64_t mask;
  };
  const auto &parts = store_->kind[ref.kind];
  std::vector<Run> runs;
  runs.reserve(depth == Depth::Tail ? kTailDays : parts.size());
  size_t count = 0;
  for (auto p = parts.rbegin(); p != parts.rend() && p->day + p->seg->days() > from; ++p) {
    uint32_t key = ref.key;
    const Part &src = store_->resolve(ref.kind, *p, key);
    const RowAt *r = src.seg->row(key);
    if (!r)
      continue;
    uint64_t mask = from > p->day ? r->day & ~below(from - p->day) : r->day;
    if (!mask)
      continue;
    count += static_cast<size_t>(std::popcount(mask));
    if (depth == Depth::Tail) {
      while (count > kTailDays)
        mask &= mask - 1, --count;
    } else if (depth == Depth::Minute)
      src.seg->will(*r);
    runs.push_back({src, *r, mask});
    if (depth == Depth::Tail && count == kTailDays)
      break;
  }
  if (!count)
    return nullptr;
  auto out = std::make_shared<Series>();
  out->through = dates_.back(), out->depth = depth;
  const auto &profiles = store_->amount[ref.kind];
  assert(profiles);
  out->amount = {profiles, profiles.get() + ref.key};
  const size_t minutes = depth == Depth::Minute ? count : std::min(count, kTailDays);
  out->daily.reserve(count), out->mins.reserve(minutes), out->hold.reserve(std::min(minutes, runs.size()));
  if (ref.kind == kStock)
    out->adj.reserve(count);
  for (auto i = runs.rbegin(); i != runs.rend(); ++i)
    i->part.append(*out, ref.kind, i->row, i->mask, count - minutes, [&](size_t j) { return dates_[j]; });
  return out;
}

} // namespace market::quote
