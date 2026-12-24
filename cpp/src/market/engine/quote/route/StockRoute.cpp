#include "market/engine/quote/route/StockRoute.hpp"

#include "data/engine/fund/Axis.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/rule/Sec.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <random>
#include <string_view>
#include <tuple>
#include <utility>

namespace market::quote {

namespace {

constexpr int kCloseSec = rule::aclock::kClose + 60; // 此后的成交 (盘后固定价格) 不进分钟 K

// 交易日里交易所出新快照的两段 [on, off) [当日秒]: 上午 / 下午 (竞价起; 两段各前后留余量, 收盘后多留收尾)
struct Snap {
  int on, off;
};
constexpr Snap kSnaps[] = {{rule::aclock::kOpenCall - 30, rule::aclock::kAmClose + 60}, {rule::aclock::kPmOpen - 60, rule::aclock::kClose + 91}};

// 缓存文件 = base::Grid<FileRec, AssetRec, SlotRec>: n 行 (全局 id [0, n)) + kSlots × n 格 (槽主序, cell_of); 头不符 = 别的格式 / 别的行情日, 弃.
//   原子单元 = 一只: AssetRec (= Track 的落盘头 TrackRec) 带 busy, 先 hold 再写其格, 末了 store 状态 (base::store); 格不另带 busy
constexpr uint32_t kMagic = 0x4C565153; // "SQVL"
struct FileRec {
  uint32_t magic;
  base::Ymd date;
  int32_t sec; // 末轮快照时刻
  uint32_t n;
  uint64_t hash; // 资产轴前 n 条的指纹
};
using AssetRec = TrackRec;
struct SlotRec {
  Cell bar;
  uint8_t has, exact, hole;

  void apply(Bars &b, size_t j) const {
    b.cell[j] = bar, b.has[j] = has, b.hole[j] = hole;
  }
};
using Layout = base::Grid<FileRec, AssetRec, SlotRec>;
Layout layout(size_t n) { return {n, n * kSlots}; }
// 格 (只 i, 槽 s) 的序号: 槽主序 (n 只一行) ⇒ 一轮快照只写此刻所在槽的那一行
size_t cell_of(size_t n, uint32_t i, int s) { return static_cast<size_t>(s) * n + i; }

// 一份盘上缓存的读 (blob 由调用方持有); 别的格式 / 长度与只数不符 → date() = 0
class Cache {
public:
  explicit Cache(std::string_view blob) : blob_(blob) {
    if (blob_.size() >= sizeof(FileRec))
      f_ = base::load<FileRec>(blob_, 0);
    if (f_.magic != kMagic || blob_.size() != layout(f_.n).bytes())
      f_ = {};
    g_ = layout(f_.n);
  }
  base::Ymd date() const { return f_.date; }
  int sec() const { return f_.sec; }
  uint32_t size() const { return f_.n; }
  bool on_axis() const { return f_.n <= data::fund::asset_axis().size() && f_.hash == data::fund::asset_axis().hash_at(f_.n); } // 条目与资产轴对得上
  AssetRec asset(uint32_t k) const { return base::load<AssetRec>(blob_, g_.row_at(k)); }
  SlotRec slot(uint32_t k, int s) const { return base::load<SlotRec>(blob_, g_.cell_at(cell_of(f_.n, k, s))); }
  // 收完了: 收盘后的快照 ∧ 各只无待补区间 (缺口 ⊂ 待补区间) ∧ 无写到一半的只
  bool whole() const {
    if (f_.sec < rule::aclock::kClose)
      return false;
    for (uint32_t k = 0; k < f_.n; ++k)
      if (const AssetRec a = asset(k); a.busy || a.lo <= a.hi)
        return false;
    return true;
  }

private:
  std::string_view blob_;
  FileRec f_{};
  Layout g_;
};

// 一只末快照的日根
Cell candle_of(const TrackRec &r) { return cell(r.open, r.high, r.low, r.close, r.amount); }

} // namespace

StockRoute::StockRoute(const std::vector<uint32_t> &ids, base::Ymd fund_end, std::shared_ptr<const Calendar> cal)
    : cal_(std::move(cal)), syms_(data::fund::asset_axis().size()), own_(disk::path(disk::QuoteLive).parent_path()), fund_end_(fund_end), tracks_(data::fund::asset_axis().size()),
      last_(tracks_.size()), changes_(tracks_.size()) {
  assert(!ids.empty() && cal_ && !cal_->days.empty());
  index_.reserve(ids.size());
  for (const uint32_t id : ids) {
    assert(id < syms_.size() && syms_[id].empty());
    const std::string &code = data::fund::asset_axis().code(id);
    syms_[id] = sina_sym(code.substr(0, 6), rule::exch_of(code));
    [[maybe_unused]] const bool fresh = index_.emplace(syms_[id], id).second;
    assert(fresh && "StockRoute: 新浪码重复");
  }
  order_ = ids;
  std::ranges::shuffle(order_, std::mt19937{});
  batch_.assign(syms_.size(), 0);
  for (size_t i = 0; i < syms_.size(); ++i)
    if (!syms_[i].empty()) {
      if (chunks_.empty() || chunks_.back().size() == static_cast<size_t>(data::api::sina::kQuoteMax))
        chunks_.emplace_back();
      chunks_.back().push_back(syms_[i]);
      batch_[i] = static_cast<uint32_t>(chunks_.size() - 1);
    }
  {
    std::lock_guard<std::mutex> lock(mu_);
    load();
  }
  bsec_.assign(chunks_.size(), sec_);
  tails_.assign(chunks_.size(), {1, 0});
  start(chunks_.size() + 1);
  snaps_.reserve(chunks_.size() + 1);
  for (size_t k = 0; k < chunks_.size(); ++k)
    snaps_.emplace_back(&StockRoute::snap, this, k);
  snaps_.emplace_back(&StockRoute::rewatch, this);
  fillers_.reserve(kFillers);
  for (int k = 0; k < kFillers; ++k)
    fillers_.emplace_back(&StockRoute::fill, this);
}

StockRoute::~StockRoute() {
  halt();
  for (std::thread &t : snaps_)
    t.join();
  for (std::thread &t : fillers_)
    t.join();
}

void StockRoute::select(uint32_t id) {
  edit([&] {
    sel_ = listed(id) ? id : ~0u;
    schedule();
  });
}

void StockRoute::set_fund_end(base::Ymd e) {
  edit([&] {
    if (e == fund_end_)
      return;
    fund_end_ = e;
    recount();
    schedule();
  });
}

void StockRoute::watch(std::vector<std::string> syms) {
  std::ranges::sort(syms);
  syms.erase(std::ranges::unique(syms).begin(), syms.end());
  assert(syms.size() <= static_cast<size_t>(data::api::sina::kQuoteMax) && "订阅码超出一批");
  edit([&] {
    if (syms == watch_)
      return;
    watch_ = std::move(syms);
    watch_ids_.clear();
    for (const std::string &s : watch_)
      if (const auto it = index_.find(s); it != index_.end())
        watch_ids_.push_back(it->second);
    rewatch_ = true;
    schedule();
  });
  rest_.notify_all();
}

void StockRoute::prefer(std::vector<uint32_t> ids) {
  std::erase_if(ids, [&](uint32_t id) { return !listed(id); });
  std::ranges::sort(ids);
  ids.erase(std::ranges::unique(ids).begin(), ids.end());
  edit([&] {
    if (ids == prefer_)
      return;
    prefer_ = std::move(ids);
    schedule();
  });
}

void StockRoute::see(std::vector<data::api::sina::Quote> fresh) {
  if (watch_.empty()) // 无订阅码: 末快照照旧
    return;
  std::ranges::sort(fresh, {}, &data::api::sina::Quote::sym);
  const auto at = [](const std::vector<data::api::sina::Quote> &v, const std::string &s) -> const data::api::sina::Quote * {
    const size_t i = find_key(v, s, &data::api::sina::Quote::sym);
    return i < v.size() ? &v[i] : nullptr;
  };
  const auto when = [](const data::api::sina::Quote &q) { return std::pair(q.date, q.sec); };
  auto seen = std::make_shared<std::vector<data::api::sina::Quote>>();
  seen->reserve(watch_.size());
  for (const std::string &s : watch_) {
    const data::api::sina::Quote *f = at(fresh, s), *o = seen_ ? at(*seen_, s) : nullptr;
    if (f || o)
      seen->push_back(*(f && (!o || when(*f) >= when(*o)) ? f : o));
  }
  const auto key = [](const data::api::sina::Quote &q) { return std::tuple(std::string_view(q.sym), q.date, q.sec); };
  if (!seen_ || !std::ranges::equal(*seen, *seen_, {}, key, key))
    seen_ = std::move(seen), dirty_ = true;
}

std::chrono::seconds StockRoute::tick() const {
  const base::Local c = base::local_now();
  const bool day = cal_->next(cal_->prev(c.date)) == c.date; // 今天是交易日
  const auto [am, pm] = kSnaps;
  if (day && ((c.sec >= am.on && c.sec < am.off) || (c.sec >= pm.on && c.sec < pm.off)))
    return std::chrono::seconds(timing::kStockTick);
  // 盘外: 收完 = 各批快照都到了上一段末 (午休 11:30 / 收盘 15:00) ∧ 无待补; 未收完照 timing::kStockIdle 再来
  const int end = date_ == c.date && c.sec < pm.on ? rule::aclock::kAmClose : rule::aclock::kClose;
  if (!date_ || *std::ranges::min_element(bsec_) < end || pending())
    return std::chrono::seconds(timing::kStockIdle);
  const int open = day && c.sec < am.on ? am.on
                   : day && c.sec < pm.on
                       ? pm.on
                       : static_cast<int>((base::to_days(cal_->next(c.date)) - base::to_days(c.date)).count()) * 86400 + am.on; // 下一段开 [自今日 0 点的秒]
  return std::chrono::seconds(std::min(open - c.sec, kRestCap));
}

void StockRoute::state(RouteStatus &s) const {
  const bool fill = date_ > fund_end_;
  const RouteCell c{.has = true,
                    .n = static_cast<uint32_t>(fetched_ + todo_.size() + inflight_),
                    .got = static_cast<uint32_t>(fetched_),
                    .lack = static_cast<uint32_t>(fill ? holes_ : 0),
                    .fail = static_cast<uint32_t>(failed_),
                    .idle = !sure_ ? "等快照" : !fill ? "不补"
                                                      : nullptr};
  s.date = date_, s.sec = sec_, s.rows = {{"A股", {c}}};
}

void StockRoute::recount() {
  holes_ = gaps_ = 0;
  for (size_t i = 0; i < tracks_.size(); ++i) {
    holes_ += tracks_[i].bars.hole.any();
    gaps_ += tracks_[i].gap();
    changes_[i].limit = limit(tracks_[i]);
  }
}

void StockRoute::bind(std::shared_ptr<const BasketHandoff> h) {
  assert(h && !h->level.empty() && (h->mem.id.empty() || h->mem.id.back() < tracks_.size()));
  edit([&] {
    hand_ = std::move(h);
    dirty_ = rush_ = true;
  });
}

void StockRoute::publish() {
  struct Pending {
    uint32_t id;
    float call;
    TrackRec rec;
    size_t at;
  };
  const auto &was = previous();
  auto y = std::make_shared<StockLive>();
  const size_t n = tracks_.size();
  std::vector<Pending> redo;
  std::vector<SlotRec> patch;
  int slots = 0, freeze = 0;
  bool rebased = false;
  std::vector<Change> changes;
  changes.reserve(n);
  redo.reserve(n);
  patch.reserve(n);
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!stale())
      return;
    dirty_ = false;
    const auto prior = tails_;
    const base::Local now = base::local_now();
    const int end = now.date == date_ ? sec_slot(now.sec) : -1;
    for (size_t k = 0; k < tails_.size(); ++k)
      tails_[k] = tail(k, end);
    changes = changes_;
    y->date = date_, y->prev = prev_, y->sec = sec_, y->low = *std::ranges::min_element(bsec_), y->watch = seen_;
    y->quotes = was && !quoted_ ? was->quotes : std::make_shared<const Quotes>(last_);
    rebased = std::exchange(rebased_, false);
    quoted_ = false;
    const bool same = was && was->date == date_;
    if (same)
      y->days[kStock] = was->days[kStock];
    y->basket = hand_;
    if (y->basket) {
      slots = std::max(live_slot(), sec_slot(sec_)) + 1;
      freeze = std::min(settled() + 1, slots);
    }
    size_t cells = 0;
    for (uint32_t i = 0; i < n; ++i) {
      const size_t k = batch_[i];
      const bool moved = tails_[k] != prior[k];
      Change &c = changes[i];
      if (same && c.touched > kSlots && !moved)
        continue;
      changes_[i] = {.limit = c.limit};
      const Track &t = tracks_[i];
      const Day *old = same ? was->at(i) : nullptr;
      if (!t.traded()) {
        const auto *q = y->quote(i);
        const float p = call_price(q);
        if (p > 0 ? old && old->call && old->candle.close == p && old->candle.ref == q->last_close : !old)
          continue;
        redo.push_back({i, p, t, 0});
        continue;
      }
      // 尾只在发布面存在。撤旧尾时从 Track 还原, 再在锁外铺新尾。
      if (!old || old->call)
        c = {.touched = 0, .last = t.last, .limit = c.limit};
      else if (moved) {
        c.include(prior[k].first, prior[k].second);
        c.include(tails_[k].first, tails_[k].second);
      } else if (c.touched >= kSlots && old->candle.ref == t.ref && static_cast<const Cell &>(old->candle) == candle_of(t) && old->auction == t.auction)
        continue;
      redo.push_back({i, 0, t, cells});
      cells += static_cast<size_t>(std::max(0, c.last + 1 - c.touched));
    }
    patch.reserve(cells);
    for (const Pending &p : redo) {
      if (!p.rec.traded())
        continue;
      const Track &t = tracks_[p.id];
      const Change &c = changes[p.id];
      for (int s = c.touched; s <= c.last; ++s) {
        const size_t j = static_cast<size_t>(s);
        patch.push_back({t.bars.cell[j], t.bars.has[j], t.exact[j], t.bars.hole[j]});
      }
    }
  }
  if (!redo.empty() || !y->days[kStock]) {
    if (!y->days[kStock])
      flows_.assign(n, {});
    const int active = sec_slot(y->sec);
    auto stocks = y->days[kStock] ? std::make_shared<Days>(*y->days[kStock]) : std::make_shared<Days>(n);
    pool_.tasks(static_cast<int>(redo.size()), [&](int j, int) {
      const auto &[i, price, rec, at] = redo[static_cast<size_t>(j)];
      auto &old = (*stocks)[i];
      if (!rec.traded()) {
        if (!(price > 0)) {
          old.reset();
          return;
        }
        auto d = std::make_shared<Day>();
        d->prev = y->prev, d->call = true;
        d->candle = {cell(price, price, price, price, 0), y->date, y->quote(i)->last_close};
        d->bars.add(0, d->candle);
        old = std::move(d);
        return;
      }
      auto d = old && !old->call ? std::make_shared<Day>(*old) : std::make_shared<Day>();
      d->prev = y->prev, d->auction = rec.auction;
      d->candle = {candle_of(rec), y->date, rec.ref};
      const Change &c = changes[i];
      size_t pos = at;
      for (int s = c.touched; s <= c.last; ++s) {
        const SlotRec &r = patch[pos++];
        r.apply(d->bars, static_cast<size_t>(s));
      }
      const auto [lo, hi] = tails_[batch_[i]]; // 尾: 没盯住的根成缺口
      for (int s = lo; s <= hi; ++s)
        if (!d->bars.has[static_cast<size_t>(s)])
          d->bars.hole.set(static_cast<size_t>(s));
      guess_holes(d->bars, rec.open, rec.ref);
      TickFlow &flow = flows_[i];
      if (!old || old->call || old->candle.ref != rec.ref || c.touched < flow.at)
        flow = {};
      d->candle.flow = flow.update(d->bars, rec.ref, d->bars.net, active, c.last + 1);
      old = retain(old, std::move(d));
    });
    y->days[kStock] = retain(y->days[kStock], std::move(stocks));
  }
  if (y->basket) {
    if (was && was->basket == y->basket && was->days[kStock] == y->days[kStock] && !rebased)
      y->days[kBasket] = was->days[kBasket];
    else
      fold(*y, was.get(), slots, freeze, changes);
  }
  put(std::move(y));
}

void StockRoute::fold(StockLive &y, const StockLive *was, int slots, int freeze, std::span<const Change> changes) {
  const auto &h = y.basket;
  const rule::Members &M = h->mem;
  Folding &g = folding_;
  const auto base = [](const StockLive &v, uint32_t i, const Day *s) {
    const auto *q = v.quote(i);
    return q ? q->last_close : s ? s->candle.ref
                                 : 0.f;
  };
  const bool fresh = !was || was->basket != h || was->date != y.date;
  if (fresh)
    g = {std::make_unique<Fold>(h->level.size()), std::vector<Fold::Update>(M.size())};
  else
    y.days[kBasket] = was->days[kBasket];
  g.dirty.assign(h->level.size(), 0);
  bool changed = fresh;
  for (size_t k = 0; k < M.size(); ++k) {
    const uint32_t i = M.id[k];
    const Day *s = y.at(i);
    const float ref = base(y, i, s);
    // 盘口单独跳动不合篮子。无成交的成员仍依赖快照昨收。
    if (!fresh && (s != was->at(i) || ref != g.legs[k].leg.base)) {
      changed = true;
      for (const auto &w : M.of(k))
        g.dirty[w.key] = 1;
    }
    int fz = std::min(freeze, changes[i].limit);
    if (const auto [lo, hi] = tails_[batch_[i]]; lo <= hi && s && !s->call)
      fz = std::min(fz, lo);
    g.legs[k] = {{ref, s ? &s->candle : nullptr, {.live = s ? &s->bars : nullptr}}, fz, changes[i].touched};
  }
  if (!changed)
    return;
  const bool all = g.fold->update(pool_, M, g.legs, slots);
  auto out = std::make_shared<Days>(h->level.size());
  pool_.rows(static_cast<int>(out->size()), [&](int lo, int hi, int) {
    Day d;
    d.prev = y.prev;
    for (size_t k = static_cast<size_t>(lo); k < static_cast<size_t>(hi); ++k) {
      const auto &old = row_at(y.days[kBasket], k);
      if (!all && !g.dirty[k]) {
        (*out)[k] = old;
        continue;
      }
      g.fold->finish(k, y.date, h->level[k], d);
      if (d.candle.date)
        (*out)[k] = keep_day(old, d);
    }
  });
  y.days[kBasket] = retain(y.days[kBasket], std::move(out));
}

// ============================================================================
// 快照
// ============================================================================
void StockRoute::snap(size_t k) {
  TRACE_THREAD("StockSnap");
  data::api::sina::Client c(data::api::sina::kQuoteHost, ip_pool().relay());
  snapping(k, [&] { return c.quotes(chunks_[k]); }, [&](const std::vector<data::api::sina::Quote> &qs) { take(k, qs); });
}

void StockRoute::rewatch() {
  TRACE_THREAD("StockWatch");
  data::api::sina::Client c(data::api::sina::kQuoteHost, ip_pool().relay());
  bool fresh = false; // 本拍取的是刚换的订阅码: 取到即催发
  snapping(
      chunks_.size(),
      [&]() -> std::optional<std::vector<data::api::sina::Quote>> {
        std::vector<std::string> syms;
        {
          std::lock_guard<std::mutex> lock(mu_);
          fresh = std::exchange(rewatch_, false), syms = watch_;
        }
        if (syms.empty())
          return std::vector<data::api::sina::Quote>{};
        return c.quotes(syms);
      },
      [&](std::vector<data::api::sina::Quote> &qs) {
        see(std::move(qs));
        rush_ = rush_ || fresh;
      },
      [&] { return rewatch_; });
}

void StockRoute::take(size_t k, const std::vector<data::api::sina::Quote> &qs) {
  base::Ymd d = 0;
  for (const data::api::sina::Quote &q : qs)
    d = std::max(d, q.date);
  if (d == 0) // 本批一只都没回
    return;
  if (d > date_) { // 换日 (含启动首轮): 从零, 盘上有同日缓存则续上
    date_ = d;
    prev_ = cal_->prev(d);
    ++gen_;
    for (Track &t : tracks_)
      t.clear();
    failed_ = 0;
    todo_.clear();
    sec_ = 0;
    dirty_ = true;
    load();
    std::ranges::fill(bsec_, sec_);
  }
  sure_ = true;
  int cur = 0;
  for (const data::api::sina::Quote &q : qs)
    if (q.date == date_)
      cur = std::max(cur, q.sec);
  const int was = bsec_[k];
  const int gap = was > 0 && cur > 0 && sec_slot(cur) != sec_slot(was) && rule::aclock::fold(cur, rule::aclock::kAmOpen) - rule::aclock::fold(was, rule::aclock::kAmOpen) > kGap ? sec_slot(was) : -1;
  for (const data::api::sina::Quote &q : qs) {
    const uint32_t i = index_.at(q.sym);
    std::shared_ptr<const data::api::sina::Quote> &o = last_[i];
    if (o && o->date == q.date && o->sec == q.sec) // 快照时刻没动 = 本只没变
      continue;
    const bool rebase = !o || o->last_close != q.last_close;
    rebased_ |= rebase;
    const float call = call_price(&q);
    if (call_price(o.get()) != call || (call > 0 && rebase))
      mark(i, 0, 0);
    o = std::make_shared<const data::api::sina::Quote>(q);
    quoted_ = dirty_ = true; // 盘口随快照时刻
    if (q.date != date_)     // 停牌等: 只留快照
      continue;
    sec_ = std::max(sec_, q.sec);
    touch(i, [&](Track &t) { // 改到的根: 首快照 / 断档的缺口起, 至所在根
      const int s = sec_slot(q.sec), from = t.volume < 0 ? 0 : gap >= 0 ? gap
                                                                        : s;
      return t.absorb(q, gap) ? std::pair(from, s) : std::pair(1, 0);
    });
  }
  bsec_[k] = std::max(was, cur);
  int low = 0; // 落盘的末轮时刻 = 各批取到过的之最早 (重启按它判断档; 都没取到过 = 0)
  for (const int s : bsec_)
    if (s > 0)
      low = low > 0 ? std::min(low, s) : s;
  std::atomic_ref<int32_t>(Layout::head(map_.data()).sec).store(low, std::memory_order_release); // 本批各只落定之后
  schedule();
}

void StockRoute::take(uint32_t i, int lo, int live, const std::vector<data::api::sina::Bar> &bars) {
  const int st = settled();
  touch(i, [&](Track &t) { return std::pair(lo, t.merge(lo, st, live, date_, bars)); });
  ++fetched_;
}

void StockRoute::Track::hole(int l, int h) {
  if (l > h)
    return;
  mark(l, h);
  for (int s = l; s <= h; ++s)
    if (!exact[static_cast<size_t>(s)])
      bars.hole.set(static_cast<size_t>(s)), bars.has.reset(static_cast<size_t>(s));
}

bool StockRoute::Track::holed(int done) const {
  for (int s = lo; s <= std::min(hi, done); ++s)
    if (bars.hole[static_cast<size_t>(s)])
      return true;
  return false;
}

bool StockRoute::Track::absorb(const data::api::sina::Quote &q, int gap) {
  const int s = sec_slot(q.sec);
  if (rule::aclock::phase_of(q.sec) == rule::aclock::kPhaseOpenMatch && q.volume > 0) // 撮合之后、连续竞价之前: 累计即撮合那一笔
    auction = cell(q.open, q.open, q.open, q.open, q.amount, q.volume);
  if (volume < 0) { // 首快照: 基线. 已有成交 ⇒ 所在根以前快照没盯住 (缺口); 所在根暂写现价 (量 0)
    volume = q.volume, amount = q.amount, high = q.high, low = q.low, open = q.open, close = q.price, ref = q.last_close;
    if (q.volume > 0) {
      mark(0, s);
      hole(0, s - 1);
      if (q.price > 0)
        bars.add(s, {q.price, q.price, q.price, q.price, 0});
    }
    return true;
  }
  const double dv = q.volume - volume, da = q.amount - amount;
  if (dv > 0 && gap >= 0) {
    mark(gap, s);
    hole(gap + 1, s - 1);
  }
  if (dv > 0 && q.price > 0 && q.sec <= kCloseSec) {
    if (!exact[static_cast<size_t>(s)] && !bars.hole[static_cast<size_t>(s)]) {
      float h = q.price, l = q.price;
      if (q.high > high)
        h = std::max(h, q.high);
      if (q.low > 0 && (low <= 0 || q.low < low))
        l = std::min(l, q.low);
      bars.add(s, {q.price, h, l, q.price, da, dv});
    }
  }
  volume = q.volume, amount = q.amount, high = q.high, low = q.low, open = q.open, close = q.price, ref = q.last_close;
  return dv != 0;
}

// ============================================================================
// 分钟 K
// ============================================================================
int StockRoute::settled() const {
  const base::Local c = base::local_now();
  if (c.date != date_)
    return kSlots - 1;
  int s = kSlots - 1;
  while (s >= 0 && slot_label(s) * 60 + kSettle > c.sec)
    --s;
  return s;
}

int StockRoute::live_slot() const {
  const base::Local c = base::local_now();
  return c.date != date_ ? kSlots - 1 : sec_slot(c.sec);
}

std::pair<int, int> StockRoute::tail(size_t k, int end) const {
  const int lo = sec_slot(bsec_[k]) + 1;
  return bsec_[k] > 0 && lo <= end && stalled(k) ? std::pair(lo, end) : std::pair(1, 0);
}

bool StockRoute::stale() const {
  if (!date_ || dirty_)
    return date_ != 0;
  const base::Local c = base::local_now();
  const int end = c.date == date_ ? sec_slot(c.sec) : -1;
  for (size_t k = 0; k < bsec_.size(); ++k)
    if (tails_[k] != tail(k, end))
      return true;
  return false;
}

void StockRoute::schedule() {
  if (!sure_ || date_ <= fund_end_)
    return;
  const int st = settled(), dn = std::max(st, live_slot() - 1);
  if (sel_ != ~0u && tracks_[sel_].volume >= 0) { // 选中: 定稿部分补成精确
    const Track &t = tracks_[sel_];
    int s = 0;
    while (s <= st && t.exact[s])
      ++s;
    if (s <= st)
      touch(sel_, [&](Track &u) { return u.mark(s, st), std::pair(1, 0); });
  }
  if (!gaps_)
    return;
  for (const uint32_t i : order_) { // 有缺口的排在补精确的之前
    if (changes_[i].limit == kSlots)
      continue;
    Track &t = tracks_[i];
    assert(t.gap());
    if (t.fill != Fill::Idle)
      continue;
    if (i == sel_ ? t.lo <= st : t.hi <= st || t.lo + kLag <= st) {
      t.fill = Fill::Queued;
      t.queued = todo_.insert(t.holed(dn) ? todo_.begin() : todo_.end(), i);
    }
  }
  if (todo_.empty())
    return;
  const auto promote = [&](uint32_t i) {
    if (const Track &t = tracks_[i]; t.fill == Fill::Queued)
      todo_.splice(todo_.begin(), todo_, t.queued);
  };
  for (const uint32_t i : prefer_)
    promote(i);
  for (const uint32_t i : watch_ids_)
    promote(i);
  if (sel_ != ~0u)
    promote(sel_);
  cv_.notify_all();
}

void StockRoute::fill() {
  TRACE_THREAD("StockFill");
  data::api::sina::Client c(data::api::sina::kBarHost);
  while (true) {
    uint32_t i;
    int lo, live, n;
    uint64_t gen;
    {
      std::unique_lock<std::mutex> lock(mu_);
      if (!wait_fill(lock, timing::kStockPoll, [&] { schedule(); }, [&] { return !todo_.empty(); }))
        return;
      i = todo_.front();
      todo_.pop_front();
      Track &t = tracks_[i];
      t.fill = Fill::Busy;
      lo = t.lo;
      live = live_slot();
      n = live - lo + 2; // [lo, 此刻所在根] 至多这么多根 (+1 防取的途中跨分钟)
      assert(n >= 2);
      gen = gen_;
      ++inflight_;
      post();
    }
    const std::optional<std::vector<data::api::sina::Bar>> bars = c.kline(syms_[i], n);
    if (!edit([&] {
          --inflight_;
          if (gen != gen_) // 取的途中换了日 (Track 已重置)
            return;
          Track &t = tracks_[i];
          t.fill = Fill::Idle;
          if (t.failed != !bars)
            t.failed = !bars, bars ? --failed_ : ++failed_;
          if (bars) // 没取到 = 待补区间原样留着, 下次排队 (schedule) 再入队
            take(i, lo, live, *bars);
        }))
      return;
  }
}

int StockRoute::Track::merge(int l, int settled, int live, base::Ymd date, const std::vector<data::api::sina::Bar> &got) {
  const int end = std::max(settled, std::min(hi, live - 1)); // 暂写段 (settled, end]: 待补区间内取时已走完的根 (l > settled = 全段暂写)
  for (int s = l; s <= end; ++s)
    bars.has.reset(static_cast<size_t>(s)), bars.hole.reset(static_cast<size_t>(s));
  for (int s = l; s <= settled; ++s)
    exact.set(static_cast<size_t>(s));
  for (const data::api::sina::Bar &b : got) {
    if (b.date != date)
      continue;
    const int s = label_slot(b.minute);
    assert(s >= 0 && "sina: 分钟 K 标号不在交易时段");
    if (s >= l && s <= end)
      bars.add(s, {b.open, b.high, b.low, b.close, b.amount, b.volume});
  }
  if (lo >= l)
    lo = std::max(lo, settled + 1);
  if (lo > hi)
    lo = kSlots, hi = -1;
  return end;
}

// ============================================================================
// 落盘
// ============================================================================
void StockRoute::store(uint32_t i, int lo, int hi) {
  const Layout g = layout(tracks_.size());
  const Track &t = tracks_[i];
  AssetRec &r = g.row(map_.data(), i);
  if (lo <= hi)
    base::hold(r);
  for (int s = lo; s <= hi; ++s) {
    const size_t k = static_cast<size_t>(s);
    g.cell(map_.data(), cell_of(g.n, i, s)) = SlotRec{t.bars.cell[k], t.bars.has[k], t.exact[k], t.bars.hole[k]};
  }
  base::store(r, static_cast<const AssetRec &>(t));
  disk_.saved = std::time(nullptr);
}

void StockRoute::load() {
  map_ = {};
  const uint32_t n = static_cast<uint32_t>(tracks_.size());
  const std::filesystem::path p = disk::path(disk::QuoteLive);
  std::vector<uint32_t> redo; // 盘上与读回不符的只 (写到一半 → 从零 / 已退市而盘上有值): 就地续用时重写
  if (disk::exists(disk::QuoteLive)) {
    base::Mapped m(p);
    const Cache c(std::string_view(reinterpret_cast<const char *>(m.data()), m.size()));
    if (!c.date()) // 别的格式 / 长度与只数不符: 坏件 (删, 下面按本次布局重写)
      disk::bad(disk::QuoteLive, {}, "格式不认识 / 长度与只数不符");
    if (!date_ && c.date() && c.on_axis()) // 启动: 认盘上的行情日 (待首快照确认)
      date_ = c.date(), prev_ = cal_->prev(date_), dirty_ = true;
    if (date_ && c.date() == date_ && c.on_axis()) {
      std::vector<uint32_t> took; // 读回的只
      for (uint32_t k = 0; k < c.size(); ++k) {
        const AssetRec a = c.asset(k);
        if (a.busy || !listed(k)) {
          if (a.busy || a.volume >= 0 || a.lo <= a.hi)
            redo.push_back(k);
          continue;
        }
        static_cast<AssetRec &>(tracks_[k]) = a;
        took.push_back(k);
      }
      for (int s = 0; s < kSlots; ++s) // 格按槽主序: 槽外层只内层, 顺序读
        for (const uint32_t k : took) {
          const SlotRec r = c.slot(k, s);
          const size_t j = static_cast<size_t>(s);
          Track &t = tracks_[k];
          r.apply(t.bars, j);
          t.exact[j] = r.exact;
          if (r.has || r.hole)
            t.last = s;
        }
      sec_ = c.sec();
      if (c.size() == n) // 同布局: 就地续用
        map_ = std::move(m);
    } else if (c.date() != 0 && c.date() < date_ && c.whole()) { // 往日收完了: 落到盘上, 转作归档
      m.sync();
      std::filesystem::rename(p, disk::path(disk::QuoteDay, {.date = c.date()}));
    }
  }
  if (!date_) // 启动且盘上无可认的缓存: 等首快照
    return;
  recount();
  if (map_) {
    for (const uint32_t i : redo)
      store(i, 0, kSlots - 1);
  } else { // 重写成本次布局 (base::Mapped: 写满再换上正式名; 新文件全零 = 空格: 格全空的只只写状态)
    map_ = base::Mapped(p, layout(n).bytes());
    Layout::head(map_.data()) = {kMagic, date_, sec_, n, data::fund::asset_axis().hash_at(n)};
    for (uint32_t i = 0; i < n; ++i) {
      const Track &t = tracks_[i];
      t.bars.has.any() || t.bars.hole.any() || t.exact.any() ? store(i, 0, kSlots - 1) : store(i, 1, 0);
    }
    map_.commit();
  }
  disk_.files = 1, disk_.bytes = map_.size();
}

void archived_day(base::Ymd d, size_t n, const std::function<void(uint32_t, const Candle &, const Bars &)> &put) {
  disk::load(disk::QuoteDay, {.date = d}, [&](const std::string &blob) { // 读不回 (格式 / 头与文件名不符 / 与资产轴对不上) → 已删, 同全无
    const Cache c(blob);
    disk::need(c.date() == d, "新浪归档: 格式不认识 / 头与文件名不符");
    disk::need(c.on_axis(), "新浪归档: 条目与资产轴对不上");
    // 槽主序转资产主序。每次只展开一小组, 直接交给价格库打包。
    constexpr uint32_t width = 32;
    std::array<Bars, width> bars;
    std::array<uint32_t, width> ids;
    std::array<Candle, width> price;
    const auto end = static_cast<uint32_t>(std::min<size_t>(c.size(), n));
    for (uint32_t i = 0; i < end;) {
      size_t count = 0;
      for (; i < end && count < width; ++i) {
        const AssetRec r = c.asset(i);
        if (r.volume < 0 || !traded(candle_of(r)))
          continue;
        ids[count] = i;
        price[count] = {candle_of(r), d, r.ref};
        bars[count++].has.reset();
      }
      for (int s = 0; s < kSlots; ++s)
        for (size_t j = 0; j < count; ++j)
          if (const SlotRec x = c.slot(ids[j], s); x.has)
            x.apply(bars[j], static_cast<size_t>(s));
      for (size_t j = 0; j < count; ++j)
        put(ids[j], price[j], bars[j]);
    }
    return true;
  });
}

void drop_archived(base::Ymd upto) {
  for (const disk::Key &k : disk::list(disk::QuoteDay))
    if (k.date <= upto)
      disk::remove(disk::QuoteDay, k);
}

} // namespace market::quote
