#include "cost/Sample.hpp"
#include "define/Sweep.hpp"
#include "disk/Disk.hpp"
#include "features/DataDefine.hpp" // TickData
#include "features/OrderBook/LimitOrderBook.hpp"
#include "fundamental/AssetAxis.hpp"
#include "misc/exec.hpp"
#include "orders/OrdersDay.hpp"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <string>

namespace cost {

// 每线程常驻的工作区: 解码器 + 订单簿 + 一次快照的整侧价位
struct Sampler::Lane {
  L2::FrameDecoder dec;
  LimitOrderBook lob{L2::LOB_ORDER_CAPACITY};
  TickData sink;
  std::vector<float> lpx[kSides], lq[kSides];
  std::vector<int32_t> grid;
  std::vector<Record> out;
};

namespace {

using Lane = Sampler::Lane;

constexpr uint32_t kMagic = 0x504D5343; // 'C','S','M','P' 小端
constexpr int32_t kAmOpen = 9 * 3600 + 30 * 60, kAmClose = 11 * 3600 + 30 * 60, kPmOpen = 13 * 3600, kCloseCall = 14 * 3600 + 57 * 60;
constexpr float kNaN = std::numeric_limits<float>::quiet_NaN();

int32_t clock_of(uint32_t tick) { return L2::tick_hour(tick) * 3600 + L2::tick_minute(tick) * 60 + L2::tick_second(tick); }

uint64_t mix(uint64_t a, uint64_t b) { // splitmix64 合两键
  uint64_t z = a * 0x9E3779B97F4A7C15ull + b + 0x632BE59BD9B4E019ull;
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
  return z ^ (z >> 31);
}

// 此刻 (两笔逐笔之间) 的簿 → 一条记录; 簿两侧 0 = 买盘 (卖出吃它 = kSell), 1 = 卖盘 (买入吃它 = kBuy)
void snapshot(Lane &L, misc::Ymd date, uint32_t asset, int32_t T) {
  constexpr Side kOf[2] = {kSell, kBuy};
  Record r{};
  r.date = date, r.asset = asset, r.clock = T;
  for (int s = 0; s < kSides; ++s)
    L.lpx[s].clear(), L.lq[s].clear();
  if (L.lob.walk_book([&](int b, float p, int32_t q) {
        L.lpx[kOf[b]].push_back(p);
        L.lq[kOf[b]].push_back(static_cast<float>(q));
        return true;
      }))
    r.flags = (L.lpx[kSell].empty() ? 0u : kHasBid) | (L.lpx[kBuy].empty() ? 0u : kHasAsk);
  const bool b = r.flags & kHasBid, a = r.flags & kHasAsk;
  r.bid1 = b ? L.lpx[kSell][0] : 0.0f, r.ask1 = a ? L.lpx[kBuy][0] : 0.0f;
  r.mid = b && a ? 0.5f * (r.bid1 + r.ask1) : b ? r.bid1
                                          : a   ? r.ask1
                                                : kNaN;
  for (int s = 0; s < kSides && r.flags; ++s) {
    const std::vector<float> &px = L.lpx[s], &q = L.lq[s];
    for (int k = 0; k < kAmts; ++k) {
      const Swept<double> w = sweep<double>(static_cast<int>(px.size()), [&](int i, double &p, double &v) { p = px[i], v = q[i]; }, kWan[k] * 1e4, 0.0);
      r.vwap[s][k] = static_cast<float>(w.px);
      r.left[s][k] = static_cast<float>(w.left);
    }
  }
  L.out.push_back(r);
}

// 一只个股一天: 回放全部逐笔, 网格点上取样
void replay(Lane &L, DayReader &rd, const FrameRef &ref, misc::Ymd d) {
  const L2::FrameView v = rd.get(ref, L.dec);
  std::mt19937_64 rng(mix(mix(kSeed, static_cast<uint64_t>(d)), ref.asset_id));
  const int32_t phase = static_cast<int32_t>(rng() % static_cast<uint64_t>(kSampleStep));
  L.grid.clear();
  for (int32_t c = kAmOpen + phase; c < kAmClose; c += kSampleStep)
    L.grid.push_back(c);
  for (int32_t c = kPmOpen + phase; c < kCloseCall; c += kSampleStep)
    L.grid.push_back(c);
  L.lob.bind(&L.sink, ref.asset_id, L2::infer_exchange_type(asset_axis().code(ref.asset_id)));
  L.lob.begin_frame(v);
  size_t k = 0;
  const auto settle = [&](int32_t upto) { // 网格点 T < upto: 时刻 ≤ T 的逐笔已全部处理
    for (; k < L.grid.size() && L.grid[k] < upto; ++k)
      snapshot(L, d, ref.asset_id, L.grid[k]);
  };
  int32_t prev = -1;
  for (size_t i = 0; i < v.head.count; ++i) {
    const int32_t c = clock_of(v.orders[i].tick);
    assert(c >= prev && "帧内逐笔须按时刻升序");
    settle(c);
    prev = c;
    L.lob.process(v.orders[i]);
  }
  settle(std::numeric_limits<int32_t>::max());
  L.lob.unbind();
}

std::vector<uint32_t> head() {
  std::vector<uint32_t> h = {kMagic, static_cast<uint32_t>(sizeof(Record)), static_cast<uint32_t>(kAmts)};
  for (const int w : kWan)
    h.push_back(static_cast<uint32_t>(w));
  return h;
}

// 缓存件 → 记录; 头不符 → 无
std::optional<std::vector<Record>> read_cache(misc::Ymd d) {
  if (!disk::exists(disk::RunCostSample, {.date = d}))
    return std::nullopt;
  const std::string bytes = disk::read(disk::RunCostSample, {.date = d});
  const std::vector<uint32_t> h = head();
  const size_t hb = h.size() * 4;
  if (bytes.size() < hb + 4 || std::memcmp(bytes.data(), h.data(), hb) != 0)
    return std::nullopt;
  uint32_t n = 0;
  std::memcpy(&n, bytes.data() + hb, 4);
  if (bytes.size() != hb + 4 + static_cast<size_t>(n) * sizeof(Record))
    return std::nullopt;
  std::vector<Record> recs(n);
  std::memcpy(recs.data(), bytes.data() + hb + 4, recs.size() * sizeof(Record));
  return recs;
}

} // namespace

std::vector<misc::Ymd> sample_days() {
  std::vector<misc::Ymd> days = orders_days();
  std::shuffle(days.begin(), days.end(), std::mt19937_64(kSeed));
  days.resize(std::min(days.size(), static_cast<size_t>(kSampleDays)));
  std::sort(days.begin(), days.end());
  return days;
}

Sampler::Sampler() = default;
Sampler::~Sampler() = default;

std::vector<Record> Sampler::day(misc::Ymd d) {
  if (std::optional<std::vector<Record>> c = read_cache(d))
    return std::move(*c);
  DayReader idx(d);
  std::vector<FrameRef> pick;
  for (const FrameRef &r : idx.index().refs)
    if (r.size > 0 && r.asset_id < asset_axis().size() && L2::infer_exchange_type(asset_axis().code(r.asset_id)) != L2::ExchangeType::UNKNOWN)
      pick.push_back(r);
  std::shuffle(pick.begin(), pick.end(), std::mt19937_64(mix(kSeed, static_cast<uint64_t>(d))));
  pick.resize(std::min(pick.size(), static_cast<size_t>(kSampleStocks)));
  std::sort(pick.begin(), pick.end(), [](const FrameRef &x, const FrameRef &y) { return x.offset < y.offset; }); // 顺盘读

  if (!ex_) {
    ex_ = std::make_unique<misc::exec::ForkJoin>(std::min(16, misc::exec::hw()));
    for (int t = 0; t < ex_->threads(); ++t)
      lanes_.push_back(std::make_unique<Lane>());
  }
  misc::exec::ForkJoin &ex = *ex_;
  std::vector<std::unique_ptr<Lane>> &ls = lanes_;
  std::vector<std::unique_ptr<DayReader>> rds(static_cast<size_t>(ex.threads()));
  ex.tasks(static_cast<int>(pick.size()), [&](int i, int tid) {
    std::unique_ptr<DayReader> &rd = rds[static_cast<size_t>(tid)];
    if (!rd)
      rd = std::make_unique<DayReader>(d);
    replay(*ls[static_cast<size_t>(tid)], *rd, pick[static_cast<size_t>(i)], d);
  });
  std::vector<Record> recs;
  for (int t = 0; t < ex.threads(); ++t) {
    std::vector<Record> &o = ls[static_cast<size_t>(t)]->out;
    recs.insert(recs.end(), o.begin(), o.end());
    o.clear();
  }
  std::sort(recs.begin(), recs.end(), [](const Record &x, const Record &y) { return x.asset != y.asset ? x.asset < y.asset : x.clock < y.clock; });

  const std::vector<uint32_t> h = head();
  const uint32_t n = static_cast<uint32_t>(recs.size());
  std::string bytes(h.size() * 4 + 4 + recs.size() * sizeof(Record), '\0');
  std::memcpy(bytes.data(), h.data(), h.size() * 4);
  std::memcpy(bytes.data() + h.size() * 4, &n, 4);
  std::memcpy(bytes.data() + h.size() * 4 + 4, recs.data(), recs.size() * sizeof(Record));
  disk::write(disk::RunCostSample, {.date = d}, bytes);
  return recs;
}

void drop_stale(std::span<const misc::Ymd> keep) {
  for (const disk::Key &k : disk::list(disk::RunCostSample))
    if (!std::binary_search(keep.begin(), keep.end(), k.date))
      disk::remove(disk::RunCostSample, k);
}

} // namespace cost
