// PriceLib 的内部件 (PriceLib.cpp / price_lib/*.cpp 共用): 盘上件 (头 / 交接 / 块与单日段的节点) / 直写段 / 链的一步 / 两类的段 PriceStore / 一类一日的件 DayBuild
//   PriceLib.cpp = 开库 / 截 / 封块 / 同步 / 发布 / 读; Stock = 个股类 (库段 lib_pass + 补段 fill); Basket = 篮子类 (refold / fold)
#pragma once

#include "market/engine/quote/price/PriceLib.hpp"

#include "market/engine/quote/base/Segment.hpp" // 段 (个股 / 篮子两类与外盘全史同一套)

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>

namespace market::quote {

using namespace segment;

namespace detail {

constexpr uint64_t kMagic = 0x4441454852504B53ULL;     // "SKPRHEAD" 小端
constexpr uint64_t kHandMagic = 0x444E414852504B53ULL; // "SKPRHAND"
// hand.bin 的头: 交接所对的戳 (与本戳同 = 盘上的交接可直接交)
struct HandHead {
  uint64_t magic = kHandMagic;
  PriceStamp at;
  base::Ymd next = 0;
  PerMarket<size_t> rows{};
  std::array<size_t, kAmountDays.size()> windows = kAmountDays;
  size_t slots = kSlots;
  bool operator==(const HandHead &) const = default;
};
constexpr size_t kB = kMaxDays;
constexpr disk::Node kKindDir[kMarkets] = {disk::RunLibPriceStock, disk::RunLibPriceBasket}; // [类]
constexpr Files kFiles[kMarkets] = {{disk::RunLibPriceStockBlock, disk::RunLibPriceStockDay}, {disk::RunLibPriceBasketBlock, disk::RunLibPriceBasketDay}};

// 一段的直写 (库段个股整块): 文件映像在 4K 对齐的内存里, tmp 先定长 (能预分配则预分配) 到对齐长, 各片绕过页缓存并发写
//   (缓冲写同一文件在 inode 写锁上排队; 界内对齐直写只拿共享锁), done 截到实长换上 (lib/base/file/TmpFile.hpp 直写; 没 done 即弃 tmp)
class SegDirect {
public:
  static constexpr size_t kAlign = 4096, kChunk = size_t{64} << 20; // 对齐 / 一片
  static size_t span(size_t n) { return (n + kAlign - 1) / kAlign * kAlign; }
  SegDirect(std::filesystem::path p, size_t bytes) : f_(std::move(p), true), bytes_(bytes) {
    const off_t len = static_cast<off_t>(span(bytes_));
    [[maybe_unused]] const int t = ::fallocate(f_.fd(), 0, 0, len) == 0 ? 0 : ::ftruncate(f_.fd(), len); // 不支持预分配 → 只定长
    assert(t == 0 && "price/: 段建不出来");
  }
  // 映像 img 的 [off, off + n) 落盘 (off / n 皆 4K 的倍数)
  void put(const std::byte *img, size_t off, size_t n) const {
    assert(off % kAlign == 0 && n % kAlign == 0 && off + n <= span(bytes_));
    f_.pwrite(img + off, n, off);
  }
  void done() { f_.done(bytes_); }

private:
  base::TmpFile f_;
  size_t bytes_ = 0;
};

// 4K 对齐的内存 (只增不减)
class Aligned {
public:
  Aligned() = default;
  Aligned(const Aligned &) = delete;
  Aligned &operator=(const Aligned &) = delete;
  ~Aligned() { std::free(p_); }
  std::byte *data() const { return p_; }
  void reserve(size_t n) { // n = 4K 的倍数
    assert(n % SegDirect::kAlign == 0);
    if (n <= cap_)
      return;
    std::free(p_);
    cap_ = n + n / 8 / SegDirect::kAlign * SegDirect::kAlign;
    p_ = static_cast<std::byte *>(std::aligned_alloc(SegDirect::kAlign, cap_));
    assert(p_ && "price/: 块映像分配失败");
  }

private:
  std::byte *p_ = nullptr;
  size_t cap_ = 0;
};

inline disk::Key at_day(const disk::Key &lib, base::Ymd d) {
  disk::Key k = lib;
  k.date = d;
  return k;
}

// 一行一日过链 z: base = 当日前收 (存价口径), close = 当日收; origin = 首个有根日的因子. 返回当日因子
inline double step(PriceLib::Link &z, float base, float close, double origin) {
  assert(close > 0);
  if (z.ref > 0 && base > 0)
    z.f *= z.ref / base, z.ref = base;
  if (!(z.f > 0))
    z.f = origin;
  z.ref = close;
  return z.f;
}
template <Kind S>
constexpr double origin() { return S == kStock ? 1.0 : PriceLib::kBase; }

// 一行一日的 收 / 前收: 成员过日的漂移比
inline float rel_of(const DayRec &r) { return r.ref > 0 ? r.close / r.ref : 1.f; }

// 个股存价即原价, 内存件与映射段给同一份视图
inline Leg leg_of(const DayRec &d, const Slot *m, Cell &c) {
  c = cell(d.open, d.high, d.low, d.close, d.amount);
  return {d.ref, &c, {{m, d.k}}};
}

// 篮子的源 = 个股类一段的段内第 j 日 (行 = 全局 id; 该日无根的行 = 无日根无分钟根)
struct SegDay {
  base::Ymd date;
  const Seg &sg;
  size_t j;
  size_t size() const { return sg.rows().size(); }
  uint32_t id(size_t r) const { return sg.rows()[r].key; }
  Leg leg(size_t r, Cell &c) const {
    const RowAt &x = sg.rows()[r];
    return x.day >> j & 1 ? leg_of(sg.day(x, j), sg.min(x, j), c) : Leg{1.f};
  }
};

} // namespace detail

using namespace detail;

// 两类的段 (各自日序): 一段 = 首日下标 + 映射 (与读出的全史共持)
struct PriceStore {
  PerMarket<std::vector<Part>> kind;
  PerMarket<std::shared_ptr<const AmountProfile>> amount; // [类] 同期累计额列首, 与交接同戳
  std::vector<uint32_t> amount_from;                      // 日脊不变的换表: 新表号 → 交接中的旧表号
  disk::Layers layers;
  struct Route {
    Part part;
    uint32_t row;
  };
  std::vector<std::vector<Route>> routes; // [段首日][表号], 开库 / 换表时解一次
  const Part &resolve(Kind s, const Part &p, uint32_t &key) const {
    if (s != kBasket || p.day >= routes.size() || routes[p.day].empty())
      return p;
    const Route &r = routes[p.day][key];
    key = r.row;
    return r.part;
  }
  Entry basket_entry(const Part &p, uint32_t key, size_t j) const {
    const Part &src = resolve(kBasket, p, key);
    return src.seg->entry(src.seg->row(key), j);
  }
  // 一类日 i 所在的段 + 段内日
  std::pair<const Seg *, size_t> at(Kind s, size_t i) const {
    const std::vector<Part> &ps = kind[s];
    const auto it = std::ranges::upper_bound(ps, i, {}, &Part::day);
    assert(it != ps.begin() && i - it[-1].day < it[-1].seg->days());
    return {it[-1].seg.get(), i - it[-1].day};
  }
};

// 一类一日的件: 行按键升序追加, 过链后落成单日段
struct DayBuild {
  std::vector<uint32_t> keys;
  std::vector<DayRec> recs;
  std::vector<int32_t> at; // [行] 分钟根在 mins 的下标 (−1 = 无)
  std::vector<Packed> mins;

  void clear() { keys.clear(), recs.clear(), at.clear(), mins.clear(); }
  // 第 q 行的分钟根; 无 → nullptr
  const Slot *minute(size_t q) const { return at[q] >= 0 ? mins[static_cast<size_t>(at[q])].s : nullptr; }
  // 稠密行直接取, 稀疏行按键定位一次.
  Entry entry(uint32_t key) const {
    const size_t q = key < keys.size() && keys[key] == key ? key : find_key(keys, key);
    return q < keys.size() ? Entry{&recs[q], minute(q)} : Entry{};
  }
  // 一行: 日根 c (存价口径) + 前收 ref + 资金流摘要 + 分钟根 b
  template <Kind S>
  void add(uint32_t key, const Cell &c, float ref, const DayFlow &flow, const Bars &b, std::span<const double> net) {
    assert(keys.empty() || keys.back() < key);
    const bool m = b.has.any();
    const Scale scale = m ? pack(b, net, S == kStock, mins.emplace_back()) : Scale{};
    keys.push_back(key), recs.push_back(DayRec::of(c, ref, flow, scale, 0)), at.push_back(m ? static_cast<int32_t>(mins.size()) - 1 : -1);
  }
  void stock(uint32_t key, const Candle &c, const Bars &bars) {
    std::array<double, kSlots> net;
    const DayFlow flow = TickFlow{}.update(bars, c.ref, net);
    add<kStock>(key, c, c.ref, flow, bars, net);
  }
  // 篮子各行 ← Lane 的一日 (前日 = 1)
  void put_baskets(std::span<const Day> ys, std::span<const uint32_t> keys_of = {}) {
    assert(keys_of.empty() || keys_of.size() == ys.size());
    for (size_t b = 0; b < ys.size(); ++b)
      if (const Day &y = ys[b]; y.candle.date)
        add<kBasket>(keys_of.empty() ? static_cast<uint32_t>(b) : keys_of[b], y.candle, 1.f, y.candle.flow, y.bars, y.bars.net);
  }
  // 落成单日段 (tag 见 SegHead)
  void write(const std::filesystem::path &p, uint64_t tag) const {
    write_seg(p, tag, 1, keys, kShapeA, [&](size_t q, size_t) { return Entry{&recs[q], minute(q)}; });
  }
};

// 篮子类一趟要落的一段: 首日 + 日数
struct BasketSeg {
  size_t day = 0, n = 0;
  bool block = false;
};

namespace detail {

// 一类一日的件 b 过链 z (就地推进, 填因子)
template <Kind S>
void chain(DayBuild &b, std::vector<PriceLib::Link> &z) {
  for (size_t j = 0; j < b.keys.size(); ++j) {
    DayRec &r = b.recs[j];
    r.f = step(z[b.keys[j]], r.ref, r.close, origin<S>());
  }
}

// 一类盘上第 i 日的根照样过链 z (留着的日: 只重放链, 不动段)
template <Kind S>
void rechain(const PriceStore &st, size_t i, std::vector<PriceLib::Link> &z) {
  if constexpr (S == kBasket) {
    const auto &ps = st.kind[S];
    const Part &p = std::ranges::upper_bound(ps, i, {}, &Part::day)[-1];
    for (uint32_t b = 0; b < z.size(); ++b)
      if (const auto e = st.basket_entry(p, b, i - p.day); e.day)
        step(z[b], e.day->ref, e.day->close, origin<S>());
    return;
  }
  const auto [sg, j] = st.at(S, i);
  for (const RowAt &r : sg->rows())
    if (r.day >> j & 1) {
      const DayRec &x = sg->day(r, j);
      step(z[r.key], x.ref, x.close, origin<S>());
    }
}

} // namespace detail

// 一类一日的件落盘并过链 (个股 / 篮子两类同一份) / 满 64 日封块
template <Kind S>
void PriceLib::commit(base::Ymd d, DayBuild &b, std::vector<Link> &z) {
  const size_t i = days(S);
  assert(S == kStock || (i < dates_.size() && dates_[i] == d));
  chain<S>(b, z);
  const std::filesystem::path f = disk::path(kFiles[S].day, at_day(lib_, d));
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
  size_t &n = sealed_[S];
  while ((n + 1) * kB <= std::min(days(S), lib_days_)) {
    if constexpr (S == kStock)
      kFiles[S].seal(store_->kind[S], lib_, n, [&](size_t i) { return dates_[i]; }, [&] { ++n; save_head(); });
    else {
      auto &ps = store_->kind[S];
      const size_t first = n * kB;
      const auto path = disk::path(kFiles[S].block, at_day(lib_, dates_[first]));
      std::vector<uint32_t> keys(rows(S));
      std::iota(keys.begin(), keys.end(), 0u);
      write_seg(path, table_, kB, keys, kShapeA, [&](size_t q, size_t j) { return store_->basket_entry(ps[n + j], keys[q], 0); });
      ps[n].seg = std::make_shared<const Seg>(path);
      ps.erase(ps.begin() + static_cast<ptrdiff_t>(n + 1), ps.begin() + static_cast<ptrdiff_t>(n + kB));
      ++n;
      save_head();
      for (size_t j = first; j < first + kB; ++j) {
        store_->layers.pages.erase(j);
        if (j < store_->routes.size())
          store_->routes[j].clear();
        disk::remove(kFiles[S].day, at_day(lib_, dates_[j]));
      }
    }
  }
}

} // namespace market::quote
