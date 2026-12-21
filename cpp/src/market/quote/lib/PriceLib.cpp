#include "market/quote/lib/PriceStore.hpp"

namespace market::quote {

namespace {

// 一类的首日 (只定成员, 无根): 空段
std::shared_ptr<const Seg> first_day(Kind s, const disk::Key &lib, base::Ymd d, uint64_t tag) {
  disk::ensure(kKindDir[s], lib);
  const std::filesystem::path p = disk::path(kDayFile[s], at_day(lib, d));
  DayBuild{}.write(p, tag);
  return std::make_shared<const Seg>(p);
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
  items(ar, mem_.id);
  items(ar, mem_.at);
  items(ar, mem_.ws);
  items(ar, mem_.cap);
  items(ar, level_);
}

PriceStamp PriceLib::stamp() const { return {head_.lib, table_, dates_.back(), dates_.size(), lib_days_, fund_days_}; }

bool PriceLib::open_kind(Kind s) {
  const size_t D = days(s), B = sealed_[s] * kB;
  std::set<base::Ymd> blocks, singles;
  for (size_t b = 0; b < sealed_[s]; ++b)
    blocks.insert(dates_[b * kB]);
  for (size_t i = B; i < D; ++i)
    singles.insert(dates_[i]);
  for (const disk::Key &k : disk::list(kBlockFile[s], lib_))
    if (!blocks.contains(k.date))
      disk::remove(kBlockFile[s], k);
  for (const disk::Key &k : disk::list(kDayFile[s], lib_))
    if (!singles.contains(k.date))
      disk::remove(kDayFile[s], k);
  const auto path = [&](size_t i) { return disk::path(i < B ? kBlockFile[s] : kDayFile[s], at_day(lib_, dates_[i])); };
  for (size_t i = 0; i < D; i += i < B ? kB : 1)
    if (!Seg::whole(path(i), i < B ? kB : 1)) { // 缺 = 当缺; 在而不完整 = 坏件 (删整个 price/ 单元)
      if (std::filesystem::exists(path(i)))
        disk::bad(i < B ? kBlockFile[s] : kDayFile[s], at_day(lib_, dates_[i]), "段不完整");
      return false;
    }
  std::vector<PriceStore::Part> &ps = store_->kind[s];
  ps.clear();
  for (size_t i = 0; i < D; i += i < B ? kB : 1)
    ps.push_back({i, std::make_shared<const Seg>(path(i))});
  return true;
}

void PriceLib::wipe(const std::vector<base::Ymd> &dates) {
  store_ = std::make_unique<PriceStore>();
  dates_ = {dates.front()}, lib_days_ = 1, fund_days_ = 0, sealed_[kStock] = 0;
  link_[kStock].assign(data::fundamental::asset_axis().size(), Link{});
  prefix_ = data::fundamental::asset_axis().hash_at(rows(kStock));
  disk::remove(disk::RunLibPrice, lib_);
  store_->kind[kStock].push_back({0, first_day(kStock, lib_, dates_[0], 0)});
  wipe_baskets();
}

void PriceLib::wipe_baskets() {
  const features::pool::BasketTable &bt = features::pool::basket_table();
  table_ = bt.hash(), bkeys_ = bt.keys(), bdays_ = 1, sealed_[kBasket] = 0;
  link_[kBasket].assign(bt.size(), Link{});
  disk::remove(kKindDir[kBasket], lib_);
  store_->kind[kBasket].clear();
  store_->kind[kBasket].push_back({0, first_day(kBasket, lib_, dates_[0], table_)});
  save_head();
}

void PriceLib::reopen(const features::store::Lib &lib, const std::vector<base::Ymd> &dates) {
  lib_ = features::store::lib_key(lib.id);
  const data::fundamental::AssetAxis &ax = data::fundamental::asset_axis();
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
    } else if (!open_kind(kBasket)) {
      if (disk::exists(disk::RunLibPriceHead, lib_)) // 篮子段只是缺: 只重建篮子类
        wipe_baskets();
      else // 篮子段坏, 整个单元已删
        wipe(dates);
    }
  }
  // 篮子表变了: 留给 refold 按身份重排; 段里混着第三张表的 (换到一半表又变) → 篮子类从头. 个股类不动
  if (const uint64_t h = features::pool::basket_table().hash();
      table_ != h && !std::ranges::all_of(store_->kind[kBasket], [&](const PriceStore::Part &p) { return p.seg->tag() == table_ || p.seg->tag() == h; }))
    wipe_baskets();
  if (rows(kStock) < ax.size()) { // 资产轴长了: 新行的链自无起
    link_[kStock].resize(ax.size());
    prefix_ = ax.hash_at(rows(kStock));
    save_head();
  }
}

template <Kind S>
void PriceLib::commit(base::Ymd d, DayBuild &b, std::vector<Link> &z) {
  const size_t i = days(S);
  assert(S == kStock || (i < dates_.size() && dates_[i] == d));
  chain<S>(b, z);
  const std::filesystem::path f = disk::path(kDayFile[S], at_day(lib_, d));
  b.write(f, S == kBasket ? table_ : 0);
  b.clear();
  store_->kind[S].push_back({i, std::make_shared<const Seg>(f)});
  if constexpr (S == kStock)
    dates_.push_back(d);
  else
    ++bdays_;
}

template <Kind S>
void PriceLib::seal() {
  std::vector<PriceStore::Part> &ps = store_->kind[S];
  size_t &n = sealed_[S];
  while ((n + 1) * kB <= std::min(days(S), lib_days_)) {
    const size_t i0 = n * kB, at = n; // 块前各段都是块 ⇒ 首个单日段在 ps[n]
    assert(ps[at].day == i0 && ps[at + kB - 1].day == i0 + kB - 1);
    std::vector<const Seg *> ds;
    for (size_t j = 0; j < kB; ++j)
      ds.push_back(ps[at + j].seg.get());
    const std::filesystem::path f = disk::path(kBlockFile[S], at_day(lib_, dates_[i0]));
    seal_block(f, ds);
    ++n;
    save_head();
    ps.erase(ps.begin() + static_cast<ptrdiff_t>(at), ps.begin() + static_cast<ptrdiff_t>(at + kB));
    ps.insert(ps.begin() + static_cast<ptrdiff_t>(at), PriceStore::Part{i0, std::make_shared<const Seg>(f)});
    for (size_t j = 0; j < kB; ++j)
      disk::remove(kDayFile[S], at_day(lib_, dates_[i0 + j]));
  }
}

void PriceLib::cut(size_t D) {
  assert(D >= lib_days_ && D <= dates_.size());
  const std::vector<base::Ymd> gone(dates_.begin() + static_cast<ptrdiff_t>(D), dates_.end());
  dates_.resize(D), fund_days_ = std::min(fund_days_, D - lib_days_), bdays_ = std::min(bdays_, D);
  save_head();
  for (std::vector<PriceStore::Part> &ps : store_->kind)
    while (ps.back().day >= D)
      ps.pop_back();
  for (const base::Ymd d : gone)
    for (const disk::Node n : kDayFile)
      disk::remove(n, at_day(lib_, d));
}

void PriceLib::cut_baskets(size_t B) {
  assert(B >= std::max<size_t>(1, sealed_[kBasket] * kB) && B <= bdays_);
  const size_t was = bdays_;
  bdays_ = B;
  save_head();
  std::vector<PriceStore::Part> &ps = store_->kind[kBasket];
  while (ps.back().day >= B)
    ps.pop_back();
  for (size_t i = B; i < was; ++i)
    disk::remove(kDayFile[kBasket], at_day(lib_, dates_[i]));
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
  const bool fresh = !grow && !rekey && keep == tail.size() && dates_.size() == lib_days_ + keep && bdays_ == dates_.size();
  if (fresh && at_ == stamp())
    return true;
  if (fresh && disk::load_snap(disk::RunLibPriceHand, lib_, HandHead{.at = stamp()}, [&](auto &ar) { hand(ar); })) { // 重开: 盘上的交接对得上本戳, 不读选股表 (读不成: 下面 fold 整份重算)
    at_ = stamp();
    binds_.basket(BasketHandoff{mem_, level_});
    return true;
  }
  at_ = {};
  const std::shared_ptr<const features::pool::Picks> pk = features::pool::picks(lib, &quit_);
  if (!pk || pk->strip->dates != dates) { // 库在落新日: 下趟再补
    doing.store(Step::Wait, std::memory_order_relaxed);
    return false;
  }
  if (dates_.size() > lib_days_ + keep)
    cut(lib_days_ + keep);
  if (rekey && bdays_ > lib_days_) // 篮子类的补段日 (冻结成员) 随后由 fold 重合
    cut_baskets(lib_days_);
  // 进度一次定总量: 个股库段新日 + 补段要算的日 + 篮子类要重排的日 + 要合成的日 (日脊终长 = 库日轴 + 补段)
  doing.store(Step::Sync, std::memory_order_relaxed);
  begin(base::Phase::Loading, (grow ? dates.size() - lib_days_ : 0) + (tail.size() - keep) + (rekey ? bdays_ : 0) + (dates.size() + tail.size() - bdays_));

  // 篮子类跟得上 (表没换, 日数同个股类) → 库段新日的篮子同趟合成, 不回读个股段
  if (grow && !lib_pass(lib, dates, !rekey && bdays_ == lib_days_ ? pk.get() : nullptr))
    return false;
  if (!fill(data::fundamental::Catalog{}, tail, F, keep) || (rekey && !refold(*pk)) || !fold(*pk))
    return false;
  drop_archived(dates_[lib_days_ + fund_days_ - 1]);
  at_ = stamp();
  disk::save_snap(disk::RunLibPriceHand, lib_, HandHead{.at = at_}, [&](auto &ar) { hand(ar); });
  binds_.basket(BasketHandoff{mem_, level_});
  return true;
}

bool PriceLib::run(PriceRequest &req) {
  assert(req.wants.size() <= kKeep && "请求超出留存");
  assert(std::ranges::all_of(req.wants, [](const Want &w) { return w.ref.kind == kStock || (w.ref.kind == kBasket && w.minute); }) &&
         "账户 / 外盘一类整条随发布, 篮子日根恒在全表");
  const auto to = [&](Step s) { doing.store(s, std::memory_order_relaxed); };
  // 读清单 → 补库 (请求只在流程就绪后发: 与写库 / 全量清库连 cache/price 一起删不同代)
  const features::pool::AllBar ab = features::pool::all_bar("行情历史由 all.bar 特征库合成");
  if (!ab.lack.empty()) {
    to(Step::Idle);
    if (!res || res->lack != ab.lack)
      post(std::make_shared<PriceView>(PriceView{.lack = ab.lack}));
    return true;
  }
  to(Step::Check);
  if (!sync(ab.lib, ab.dates, req.mark))
    return false;
  if (!(built_ == at_)) {
    to(Step::Rebuild);
    rebuild();
  }
  // 派生一类 d: 未算 / 输入变了 → 整条重算 (步 s); 有要重算的即先发一份: 篮子 / 个股 / 日脊末段不等账户回放与合外盘 (本戳未算的那类随后补上)
  const auto stale = [](const auto &d, const auto &in) { return !d.tape || !(d.in == in); };
  if (stale(derived_.account, req.in.account) || stale(derived_.foreign, req.in.foreign))
    offer();
  const auto derive = [&](auto &d, const auto &in, Step s, const auto &history) {
    if (stale(d, in))
      to(s), d = history(in);
  };
  derive(derived_.account, req.in.account, Step::Replay, [&](const AccountIn &in) {
    return account_history(in, dates_, [&](uint32_t id, size_t from, Series &s) { return series({kStock, id}, true, s, from); });
  });
  derive(derived_.foreign, req.in.foreign, Step::Project, [&](const ForeignIn &in) {
    Derived<ForeignIn, ForeignClocks> o = foreign_history(in, derived_.foreign, fstore_, board());
    ForeignHandoff h{.done = in.done};
    for (size_t k = 0; k < kForeigns; ++k)
      if (const Series *s = o.tape->line(static_cast<uint32_t>(k)))
        h.close[k] = s->daily.back().close;
    binds_.foreign(h);
    return o;
  });
  to(Step::Read);
  begin(base::Phase::Running, req.wants.size());
  for (const Want &w : req.wants) {
    if (cancel_.load(std::memory_order_relaxed))
      return false;
    const auto read = [&](bool minute) {
      auto s = std::make_shared<Series>();
      return series(w.ref, minute, *s) ? s : nullptr;
    };
    if (const std::shared_ptr<const Series> s = kept_.get(w.ref, [&] { return read(w.minute); }, kKeep); s && w.minute && !s->minute)
      kept_.put(w.ref, read(true));
    publish(1);
  }
  to(Step::Idle);
  offer();
  return true;
}

void PriceLib::offer() {
  static const std::shared_ptr<const Tape> none = std::make_shared<const Tape>();
  using Item = std::pair<uint32_t, std::shared_ptr<const Series>>;
  std::vector<Item> ks, bm;
  kept_.each([&](const Ref &r, const std::shared_ptr<const Series> &s) { (r.kind == kStock ? ks : bm).emplace_back(r.key, s); });
  std::ranges::sort(ks, {}, &Item::first);
  auto v = std::make_shared<PriceView>();
  v->stamp = at_;
  v->dates = spine_;
  v->tails = tails_, v->census = census_, v->extra = {derived_.account.extra, derived_.foreign.extra};
  auto st = std::make_shared<Tape>();
  for (auto &[k, s] : ks)
    st->keys.push_back(k), st->list.push_back(std::move(s));
  std::shared_ptr<const Tape> bt = baskets_;
  if (!bm.empty()) {
    auto t = std::make_shared<Tape>(*baskets_);
    for (auto &[k, s] : bm)
      if (const size_t j = t->find(k); s && j < t->keys.size())
        t->list[j] = std::move(s);
    bt = std::move(t);
  }
  const PriceView *o = res && res->lack.empty() && res->stamp == at_ ? res.get() : nullptr;
  const bool same_stocks = o && o->tape[kStock]->keys == st->keys && o->tape[kStock]->list == st->list;
  const bool same_baskets = o && o->tape[kBasket]->list == bt->list;
  v->tape[kStock] = same_stocks ? o->tape[kStock] : std::move(st);
  v->tape[kBasket] = same_baskets ? o->tape[kBasket] : std::move(bt);
  v->tape[kAccount] = derived_.account.tape ? derived_.account.tape : none;
  v->tape[kForeign] = derived_.foreign.tape ? derived_.foreign.tape : none;
  if (o && same_stocks && same_baskets && o->tape[kAccount] == v->tape[kAccount] && o->tape[kForeign] == v->tape[kForeign] && o->tails == v->tails &&
      o->census == v->census && o->extra == v->extra)
    return;
  post(std::move(v));
}

void PriceLib::rebuild() {
  built_ = at_;
  kept_.clear();
  derived_.account = {};
  spine_ = std::make_shared<const std::vector<base::Ymd>>(dates_);
  tails_ = {tails_of<kStock>(), tails_of<kBasket>()};
  auto b = std::make_shared<Tape>();
  b->keys.resize(rows(kBasket));
  std::iota(b->keys.begin(), b->keys.end(), 0u);
  b->list.resize(b->keys.size());
  pool_.tasks(static_cast<int>(b->keys.size()), [&](int j, int) {
    if (auto s = std::make_shared<Series>(); series({kBasket, b->keys[static_cast<size_t>(j)]}, false, *s))
      b->list[static_cast<size_t>(j)] = std::move(s);
  });
  baskets_ = std::move(b);
  census_ = std::make_shared<const Census>(census(mem_, rows(kBasket)));
}

template <Kind S>
std::shared_ptr<const Tails> PriceLib::tails_of() const {
  struct Got {
    Candle c;
    Series::Mins m;
  };
  const size_t N = rows(S);
  std::vector<std::array<Got, kTailDays>> g(N); // [行] 新 → 旧
  std::vector<uint8_t> n(N, 0);
  auto t = std::make_shared<Tails>();
  t->through = dates_.back();
  for (auto p = store_->kind[S].rbegin(); p != store_->kind[S].rend(); ++p) {
    const Seg &sg = *p->seg;
    bool used = false;
    for (const RowAt &r : sg.rows())
      for (uint64_t m = r.day; m && n[r.key] < kTailDays;) {
        assert(r.key < N);
        used = true;
        const size_t j = static_cast<size_t>(63 - std::countl_zero(m));
        const DayRec &x = sg.day(r, j);
        g[r.key][n[r.key]++] = {candle_of<S>(x, dates_[p->day + j]), {sg.min(r, j), x.k, scale_of<S>(x)}};
        m &= ~(uint64_t{1} << j);
      }
    if (used)
      t->hold.push_back(p->seg);
  }
  for (uint32_t key = 0; key < N; ++key) {
    if (!n[key])
      continue;
    t->ids.push_back(key);
    for (size_t k = n[key]; k-- > 0;)
      t->daily.v.push_back(g[key][k].c), t->mins.v.push_back(g[key][k].m);
    t->daily.off.push_back(static_cast<uint32_t>(t->daily.v.size()));
    t->mins.off.push_back(static_cast<uint32_t>(t->mins.v.size()));
  }
  return t;
}

bool PriceLib::series(Ref ref, bool minute, Series &out, size_t from) const {
  assert(ref.ok() && ref.kind < kMarkets);
  if (ref.key >= rows(ref.kind))
    return false;
  out.through = dates_.back();
  out.minute = minute;
  each_kind([&]<Kind S>() {
    if (S != ref.kind)
      return;
    std::vector<const PriceStore::Part *> on; // 有该行的段 (先一并发出读)
    std::vector<const RowAt *> at;
    for (const PriceStore::Part &p : store_->kind[S])
      if (p.day + p.seg->days() > from)
        if (const RowAt *r = p.seg->row(ref.key)) {
          p.seg->will(*r, minute);
          on.push_back(&p), at.push_back(r);
        }
    for (size_t q = 0; q < on.size(); ++q) {
      const PriceStore::Part &p = *on[q];
      const RowAt &r = *at[q];
      if (minute && r.min)
        out.hold.push_back(p.seg);
      bits(r.day, [&](size_t j) {
        if (const size_t i = p.day + j; i >= from) {
          const DayRec &x = p.seg->day(r, j);
          out.daily.push_back(candle_of<S>(x, dates_[i]));
          out.adj.push_back(S == kStock ? x.f : 1.0);
          if (minute)
            out.mins.push_back({p.seg->min(r, j), x.k, scale_of<S>(x)});
        }
      });
    }
  });
  return !out.daily.empty();
}

} // namespace market::quote
