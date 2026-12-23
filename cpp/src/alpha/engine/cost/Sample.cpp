#include "alpha/engine/cost/Sample.hpp"
#include "data/engine/fund/Axis.hpp"
#include "data/engine/orders/Day.hpp"
#include "features/engine/tier/lob/book/Replay.hpp"
#include "lib/base/hash/Hash.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/disk/Snap.hpp"
#include "lib/rule/AClock.hpp"
#include "lib/rule/Sweep.hpp"

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <iterator>
#include <limits>
#include <memory>
#include <random>

namespace alpha::cost {

// 每线程常驻的工作区: 重放工作区 + 一次快照的整侧价位
struct Sampler::Lane {
  features::lob::Replay rp;
  std::vector<float> lpx[rule::kSideCount], lq[rule::kSideCount];
  std::vector<int32_t> grid;
  std::vector<Rec> out;
};

namespace {

using Lane = Sampler::Lane;

constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

// 缓存件的头: 源 (该日 orders 日文件的长度 + 写时刻: 重编 / 补编过即变, 资产下标随之) / 记录布局 (字节数 / 金额网格) 变了即过期
struct Head {
  uint64_t src = 0;
  uint32_t magic = 0x504D5343; // 'C','S','M','P' 小端
  uint32_t rec = sizeof(Rec), amounts = kAmounts;
  int32_t wan[kAmounts] = {};
  bool operator==(const Head &) const = default;
};
Head head(base::Ymd d) {
  const std::filesystem::path p = data::orders::orders_day_path(d);
  std::error_code ec;
  const uintmax_t bytes = std::filesystem::file_size(p, ec);
  const std::filesystem::file_time_type at = std::filesystem::last_write_time(p, ec);
  Head h;
  h.src = base::hash::fnv_u64(base::hash::fnv_u64(base::hash::kFnv, bytes), static_cast<uint64_t>(at.time_since_epoch().count()));
  std::copy(std::begin(kWan), std::end(kWan), h.wan);
  return h;
}

// 此刻 (两笔逐笔之间) 的簿 → 一条记录; 簿两侧 0 = 买盘 (卖出吃它 = kSell), 1 = 卖盘 (买入吃它 = kBuy)
void snapshot(Lane &L, base::Ymd date, uint32_t asset, int32_t T) {
  constexpr rule::Side kOf[2] = {rule::kSell, rule::kBuy};
  Rec r{};
  r.date = date, r.asset = asset, r.clock = T;
  for (int s = 0; s < rule::kSideCount; ++s)
    L.lpx[s].clear(), L.lq[s].clear();
  if (L.rp.lob.walk_sides([&](int b, float p, int32_t q) {
        L.lpx[kOf[b]].push_back(p);
        L.lq[kOf[b]].push_back(static_cast<float>(q));
        return true;
      }))
    r.flags = (L.lpx[rule::kSell].empty() ? 0u : kHasBid) | (L.lpx[rule::kBuy].empty() ? 0u : kHasAsk);
  const bool b = r.flags & kHasBid, a = r.flags & kHasAsk;
  r.bid1 = b ? L.lpx[rule::kSell][0] : 0.0f, r.ask1 = a ? L.lpx[rule::kBuy][0] : 0.0f;
  r.mid = b && a ? 0.5f * (r.bid1 + r.ask1) : b ? r.bid1
                                          : a   ? r.ask1
                                                : kNaN;
  for (int s = 0; s < rule::kSideCount && r.flags; ++s) {
    const std::vector<float> &price = L.lpx[s], &q = L.lq[s];
    for (int k = 0; k < kAmounts; ++k) {
      const rule::Swept w = rule::sweep(static_cast<int>(price.size()), [&](int i, double &p, double &v) { p = price[i], v = q[i]; }, kWan[k] * 1e4);
      r.vwap[s][k] = static_cast<float>(w.price);
      r.left[s][k] = static_cast<float>(w.left);
    }
  }
  L.out.push_back(r);
}

// 一只个股一天: 回放全部逐笔, 网格点上取样
void replay(Lane &L, data::orders::DayReader &rd, const data::orders::FrameRef &ref, base::Ymd d) {
  const data::orders::FrameView v = L.rp.frame(rd, ref);
  std::mt19937_64 rng(base::hash::mix(base::hash::mix(kSeed, static_cast<uint64_t>(d)), ref.asset_id));
  const int32_t phase = static_cast<int32_t>(rng() % static_cast<uint64_t>(kSampleStep));
  L.grid.clear();
  for (const rule::aclock::Phase p : {rule::aclock::kPhaseAm, rule::aclock::kPhasePm})
    for (int32_t c = rule::aclock::begin_of(p) + phase; c < rule::aclock::end_of(p); c += kSampleStep)
      L.grid.push_back(c);
  size_t k = 0;
  int prev = -1;
  L.rp.replay(
      v, ref.asset_id, rule::exch_of(data::fund::asset_axis().code(ref.asset_id)),
      [&](int c) { // 网格点 T < c: 时刻 ≤ T 的逐笔已全部处理
        assert(c >= prev && "帧内逐笔须按时刻升序");
        prev = c;
        for (; k < L.grid.size() && L.grid[k] < c; ++k)
          snapshot(L, d, ref.asset_id, L.grid[k]);
        return true;
      },
      [](const data::orders::Order &) {});
}

} // namespace

std::vector<base::Ymd> sample_days() {
  std::vector<base::Ymd> days = data::orders::orders_days();
  std::shuffle(days.begin(), days.end(), std::mt19937_64(kSeed));
  days.resize(std::min(days.size(), static_cast<size_t>(kSampleDays)));
  std::sort(days.begin(), days.end());
  return days;
}

Sampler::Sampler() = default;
Sampler::~Sampler() = default;

std::vector<Rec> Sampler::day(base::Ymd d) {
  const Head h = head(d);
  std::vector<Rec> recs;
  if (disk::load_snap(disk::RunCostSample, {.date = d}, h, [&](auto &ar) { base::snap::items(ar, recs); }))
    return recs;
  recs.clear(); // 坏件可能已读进一半
  data::orders::DayReader idx(d);
  std::vector<data::orders::FrameRef> pick;
  for (const data::orders::FrameRef &r : idx.index().refs)
    if (r.size > 0 && r.asset_id < data::fund::asset_axis().size())
      pick.push_back(r);
  std::shuffle(pick.begin(), pick.end(), std::mt19937_64(base::hash::mix(kSeed, static_cast<uint64_t>(d))));
  pick.resize(std::min(pick.size(), static_cast<size_t>(kSampleStocks)));
  std::sort(pick.begin(), pick.end(), [](const data::orders::FrameRef &x, const data::orders::FrameRef &y) { return x.offset < y.offset; }); // 顺盘读

  if (!ex_) {
    ex_ = std::make_unique<base::exec::ForkJoin>(std::min(16, base::exec::hw()));
    for (int t = 0; t < ex_->threads(); ++t)
      lanes_.push_back(std::make_unique<Lane>());
  }
  base::exec::ForkJoin &ex = *ex_;
  std::vector<std::unique_ptr<Lane>> &ls = lanes_;
  std::vector<std::unique_ptr<data::orders::DayReader>> rds(static_cast<size_t>(ex.threads()));
  ex.tasks(static_cast<int>(pick.size()), [&](int i, int tid) {
    std::unique_ptr<data::orders::DayReader> &rd = rds[static_cast<size_t>(tid)];
    if (!rd)
      rd = std::make_unique<data::orders::DayReader>(d);
    replay(*ls[static_cast<size_t>(tid)], *rd, pick[static_cast<size_t>(i)], d);
  });
  for (int t = 0; t < ex.threads(); ++t) {
    std::vector<Rec> &o = ls[static_cast<size_t>(t)]->out;
    recs.insert(recs.end(), o.begin(), o.end());
    o.clear();
  }
  std::sort(recs.begin(), recs.end(), [](const Rec &x, const Rec &y) { return x.asset != y.asset ? x.asset < y.asset : x.clock < y.clock; });
  disk::save_snap(disk::RunCostSample, {.date = d}, h, [&](auto &ar) { base::snap::items(ar, recs); });
  return recs;
}

void drop_stale(std::span<const base::Ymd> keep) {
  for (const disk::Key &k : disk::list(disk::RunCostSample))
    if (!std::binary_search(keep.begin(), keep.end(), k.date))
      disk::remove(disk::RunCostSample, k);
}

} // namespace alpha::cost
