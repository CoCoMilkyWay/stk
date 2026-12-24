// PriceLib — 篮子类 —— 篮子表一变的重合 refold / 补段合成 fold
#include "market/engine/quote/price/price_lib/Common.hpp"

#include "features/engine/pool/Basket.hpp"
#include "features/engine/pool/Select.hpp"
#include "market/engine/quote/price/Synth.hpp"

namespace market::quote {

namespace {

// 补段的成员 tm 过个股类第 i 日 (d → 次一交易日 next): 漂移比 = 当日的 收 / 前收 (无日根 1); rel = [全局 id] 暂存
void drift_day(const PriceStore &st, size_t i, base::Ymd d, base::Ymd next, rule::Members &tm, std::vector<float> &rel, std::span<const uint32_t> global = {}) {
  std::ranges::fill(rel, 1.f);
  const auto [sg, j] = st.at(kStock, i);
  for (const RowAt &r : sg->rows())
    if (r.day >> j & 1)
      rel[r.key] = rel_of(sg->day(r, j));
  features::pool::drift(tm, d, next, rel, global);
}

} // namespace

bool PriceLib::refold(const features::pool::Picks &pk) {
  const features::pool::BasketTable &bt = features::pool::basket_table();
  const size_t NB = bt.size();
  assert(bkeys_.size() == rows(kBasket));
  const disk::Rekey keys(bkeys_, bt.keys());
  disk::Patch patch(store_->layers, keys, disk::PricePatch, lib_);
  const auto &parts = store_->kind[kBasket];
  std::vector<BasketSeg> outs;
  for (const Part &p : parts)
    outs.push_back({p.day, p.seg->days()});
  std::vector<Link> z(NB), tail;
  if (keys.fresh.empty()) {
    for (const Part &p : parts)
      patch.add(p.day, [](auto &, auto) { assert(false); });
    publish(bdays_);
  } else {
    rule::Members tm;
    const auto step = [&](size_t i, DayBuild &b) {
      if (i == lib_days_)
        tail = z;
      chain<kBasket>(b, i < lib_days_ ? z : tail);
    };
    const auto put = [&](size_t q, std::span<DayBuild> batch) {
      const Part &p = parts[q];
      patch.add(p.day, [&](base::TmpFile &out, std::span<const uint32_t> put) {
        std::vector<uint32_t> local(put.size());
        std::iota(local.begin(), local.end(), 0u);
        put_seg(out, bt.hash(), batch.size(), local, kShapeA, [&](size_t x, size_t j) {
          const uint32_t b = put[x], old = keys.from[b];
          return old == UINT32_MAX ? batch[j].entry(b) : store_->basket_entry(p, old, j);
        });
      });
      publish(batch.size());
    };
    if (!basket_pass(&pk, keys.fresh, &tm, outs, step, put))
      return false;
  }
  std::vector<Link> l(NB);
  for (size_t b = 0; b < NB; ++b)
    l[b] = keys.from[b] == UINT32_MAX ? z[b] : link_[kBasket][keys.from[b]];
  store_->layers = patch.finish();
  const auto previous = disk::numbered(lib_, table_);
  link_[kBasket] = std::move(l), bkeys_ = bt.keys(), table_ = bt.hash();
  [[maybe_unused]] const bool bound = bind_baskets();
  assert(bound);
  disk::save_snap(disk::PriceMap, disk::numbered(lib_, table_), table_, [&](auto &ar) { store_->layers.snap(ar); });
  save_head();
  disk::remove(disk::PriceMap, previous);
  store_->layers.prune(disk::PricePatch, lib_);
  return true;
}

bool PriceLib::fold(const features::pool::Picks *pk) {
  const size_t D = dates_.size(), L = lib_days_, NB = rows(kBasket);
  assert(bdays_ >= 1 && bdays_ <= D && table_ == features::pool::basket_table().hash());
  rule::Members tm;                     // 补段的成员: 库末日之后冻结, 逐日过 drift (漂移比 = 个股类当日的 收 / 前收; 无日根 1)
  std::vector<Link> z = link_[kBasket]; // 补段的链 (库段的链落在 link_)
  if (pk) {
    members(*pk, cal_->next(dates_[L - 1]), tm);
    std::vector<float> rel(rows(kStock));
    for (size_t i = L; i < bdays_; ++i) {
      rechain<kBasket>(*store_, i, z);
      drift_day(*store_, i, dates_[i], cal_->next(dates_[i]), tm, rel);
    }
  } else {
    assert(bdays_ >= L && basket_ && basket_->level.size() == NB);
    tm = basket_->mem;
    // 篮子存前日比, 下一根的因子就是交接点位。
    for (size_t b = 0; b < NB; ++b)
      z[b] = {basket_->level[b], 1.f};
  }
  // 段 (同 lib_pass): 库段整块 (起于块界且块在库段内) 直写成块, 其余单日段
  std::vector<BasketSeg> outs;
  for (size_t i = bdays_; i < D;) {
    const bool block = i % kB == 0 && i + kB <= L;
    outs.push_back({i, block ? kB : 1, block});
    i += block ? kB : 1;
  }
  if (!basket_pass(pk, {}, &tm, outs, [&](size_t i, DayBuild &b) {
        chain<kBasket>(b, i < L ? link_[kBasket] : z);
        if (i + 1 == L)
          z = link_[kBasket];
      }))
    return false;
  const std::vector<Link> &e = D > L ? z : link_[kBasket];
  basket_ = std::make_shared<BasketHandoff>();
  basket_->mem = std::move(tm);
  basket_->level.resize(NB);
  for (size_t b = 0; b < NB; ++b)
    basket_->level[b] = e[b].f > 0 ? e[b].f * e[b].ref : kBase;
  return true;
}

bool PriceLib::basket_pass(const features::pool::Picks *pk, std::span<const uint32_t> global, rule::Members *tm,
                           const std::vector<BasketSeg> &outs, const std::function<void(size_t, DayBuild &)> &chain,
                           const std::function<void(size_t, std::span<DayBuild>)> &patch) {
  if (outs.empty())
    return true;
  const features::pool::BasketTable &bt = features::pool::basket_table();
  const uint64_t tag = bt.hash();
  const size_t NB = bt.size(), L = lib_days_, T = static_cast<size_t>(pool_.threads());
  const features::pool::BasketSlice slice(global);
  const size_t NF = global.empty() ? NB : global.size();
  if (patch && bdays_ > L)
    members(*pk, cal_->next(dates_[L - 1]), *tm, &slice);
  std::vector<uint32_t> keys(NB); // 段的行 = 全部篮子
  std::iota(keys.begin(), keys.end(), 0u);
  std::vector<std::unique_ptr<Lane>> lanes(T);
  std::vector<float> rel(tm ? rows(kStock) : 0);
  // 一批 = 接连的段 [q0, q1) = 日 [i0, i1): 至少一段, 日数够分给全部线程 (同 lib_pass); 两批的件至多占此刻可用内存的一半
  struct Batch {
    size_t q0, q1, i0, i1;
  };
  const size_t want = [&] {
    const base::MemUsage mu = base::mem_usage();
    const size_t est = std::max<size_t>(NF, 1) * (sizeof(DayRec) + sizeof(Packed));
    return std::clamp<size_t>(T, 1, std::max<size_t>(1, (mu.total_bytes - mu.used_bytes) / 4 / est));
  }();
  std::vector<Batch> plan;
  size_t widest = 0; // 批的最多日数
  for (size_t q = 0; q < outs.size();) {
    Batch b{q, q, outs[q].day, outs[q].day};
    while (b.q1 < outs.size() && (b.q1 == b.q0 || b.i1 - b.i0 < want))
      b.i1 = outs[b.q1].day + outs[b.q1].n, ++b.q1;
    plan.push_back(b);
    widest = std::max(widest, b.i1 - b.i0);
    q = b.q1;
  }
  std::array<std::vector<rule::Members>, 3> mem; // 合成 / 预读 / 定成员
  std::array<std::vector<DayBuild>, 2> bs;       // 落盘 / 合成
  for (auto &m : mem)
    m.resize(widest);
  for (auto &v : bs)
    v.resize(widest);
  std::vector<std::shared_ptr<const Seg>> made; // [上一批的段] 落成的
  // 一趟的一件 (属批 k): 一组日的成员 / 同一个股段上一组日的成员行交内核预读 / 一段的落盘 / 一日的合成
  struct Job {
    enum Kind : uint8_t { kMem,
                          kWill,
                          kPut,
                          kDay } kind;
    size_t k, a, z; // kMem / kWill = 日 [a, z), kPut = 段 a, kDay = 日 a
  };
  std::vector<Job> seq;
  // 批 k 要合成的各日 f(日)
  const auto each_day = [&](size_t k, auto &&f) {
    for (size_t q = plan[k].q0; q < plan[k].q1; ++q)
      for (size_t i = outs[q].day; i < outs[q].day + outs[q].n; ++i)
        f(i);
  };
  const auto mems = [&](size_t k) { // 库段日各一件; 补段日 (批末接连) 一件, 按日序过 drift
    size_t tail = plan[k].i1;
    each_day(k, [&](size_t i) {
      if (i < L)
        seq.push_back({Job::kMem, k, i, i + 1});
      else
        tail = std::min(tail, i);
    });
    if (tail < plan[k].i1)
      seq.push_back({Job::kMem, k, tail, plan[k].i1});
  };
  const auto wills = [&](size_t k) { // 接连的日落在同一个股段的并成一件
    const Seg *last = nullptr;
    size_t prev = SIZE_MAX;
    each_day(k, [&](size_t i) {
      if (const Seg *sg = store_->at(kStock, i).first; sg == last && i == prev + 1)
        ++seq.back().z;
      else
        seq.push_back({Job::kWill, k, i, i + 1}), last = sg;
      prev = i;
    });
  };
  const auto exec = [&](const Job &jb, int t) {
    const Batch &b = plan[jb.k];
    std::vector<rule::Members> &ms = mem[jb.k % mem.size()];
    std::vector<DayBuild> &bb = bs[jb.k % 2];
    switch (jb.kind) {
    case Job::kMem: // 库段日 = 选股表 (只收要合成的篮子); 补段日 = 冻结成员按日序过 drift; 首日只定成员, 无根
      for (size_t i = jb.a; i < jb.z; ++i) {
        rule::Members &m = ms[i - b.i0];
        if (i >= L) {
          assert(tm && "补段日须给冻结成员");
          m = *tm;
          drift_day(*store_, i, dates_[i], cal_->next(dates_[i]), *tm, rel, global);
        } else if (i > 0) {
          assert(pk);
          members(*pk, dates_[i], m, global.empty() ? nullptr : &slice);
        } else {
          m.clear();
        }
      }
      return;
    case Job::kWill: {
      std::vector<uint8_t> on(rows(kStock), 0);
      for (size_t i = jb.a; i < jb.z; ++i)
        for (const uint32_t g : ms[i - b.i0].id)
          on[g] = 1;
      std::vector<uint32_t> ids;
      for (uint32_t g = 0; g < on.size(); ++g)
        if (on[g])
          ids.push_back(g);
      return store_->at(kStock, jb.a).first->will(ids);
    }
    case Job::kPut: {
      const BasketSeg &s = outs[jb.a];
      const size_t o = s.day - b.i0;
      const std::filesystem::path f = disk::path(s.block ? kFiles[kBasket].block : kFiles[kBasket].day, at_day(lib_, dates_[s.day]));
      write_seg(f, tag, s.n, keys, kShapeA, [&](size_t x, size_t j) {
        return bb[o + j].entry(static_cast<uint32_t>(x));
      });
      made[jb.a - b.q0] = std::make_shared<const Seg>(f);
      return publish(s.n);
    }
    case Job::kDay:
      break;
    }
    const size_t i = jb.a;
    DayBuild &y = bb[i - b.i0];
    y.clear();
    if (i == 0)
      return;
    auto &w = lanes[static_cast<size_t>(t)];
    if (!w)
      w = std::make_unique<Lane>(NF);
    const auto [sg, d] = store_->at(kStock, i);
    w->run(ms[i - b.i0], SegDay{dates_[i], *sg, d});
    y.put_baskets(w->day, global);
  };
  // 新段接到篮子类末尾 (单日段满块即并), 落头
  const auto adopt = [&](size_t k) {
    auto &ps = store_->kind[kBasket];
    bool grew = false;
    for (size_t q = plan[k].q0; q < plan[k].q1; ++q) {
      const BasketSeg &s = outs[q];
      std::shared_ptr<const Seg> sg = std::move(made[q - plan[k].q0]);
      assert(s.day == bdays_ && (!s.block || s.day == sealed_[kBasket] * kB));
      ps.push_back({s.day, std::move(sg)});
      bdays_ += s.n, sealed_[kBasket] += s.block ? 1 : 0, grew = true;
      if (!s.block)
        seal<kBasket>();
    }
    if (grew)
      save_head();
  };
  // 批 k 按日序过链, 覆盖包同序写
  const auto settle = [&](size_t k) {
    for (size_t q = plan[k].q0; q < plan[k].q1; ++q) {
      const BasketSeg &s = outs[q];
      for (size_t i = s.day; i < s.day + s.n; ++i)
        chain(i, bs[k % 2][i - plan[k].i0]);
      if (patch)
        patch(q, std::span(bs[k % 2]).subspan(s.day - plan[k].i0, s.n));
    }
  };
  const auto run = [&] {
    pool_.tasks(static_cast<int>(seq.size()), [&](int j, int t) { exec(seq[static_cast<size_t>(j)], t); });
    seq.clear();
  };
  // 个股行提前一趟发出读, 不让同块各日一起等同一页。
  if (NF > 0) {
    mems(0);
    run();
    wills(0);
    if (plan.size() > 1)
      mems(1);
    run();
  }
  for (size_t k = 0; k <= plan.size(); ++k) {
    if (quit_.load(std::memory_order_relaxed))
      return false;
    if (NF > 0 && k + 1 < plan.size())
      wills(k + 1);
    if (NF > 0 && k + 2 < plan.size())
      mems(k + 2);
    if (k > 0 && !patch) {
      made.assign(plan[k - 1].q1 - plan[k - 1].q0, nullptr);
      for (size_t q = plan[k - 1].q0; q < plan[k - 1].q1; ++q)
        seq.push_back({Job::kPut, k - 1, q, 0});
    }
    if (NF > 0 && k < plan.size())
      each_day(k, [&](size_t i) { seq.push_back({Job::kDay, k, i, 0}); });
    run();
    if (k > 0 && !patch)
      adopt(k - 1);
    if (k < plan.size())
      settle(k);
  }
  return true;
}

} // namespace market::quote
