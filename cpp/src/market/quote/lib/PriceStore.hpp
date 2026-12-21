// PriceLib 的内部件 (PriceLib.cpp / PriceStock.cpp / PriceBasket.cpp 共用): 盘上件 (头 / 交接 / 块与单日段的节点) / 直写段 / 链的一步 / 两类的段 PriceStore / 一类一日的件 DayBuild
//   PriceLib.cpp = 开库 / 截 / 封块 / 同步 / 发布 / 读; PriceStock = 个股类 (库段 lib_pass + 补段 fill); PriceBasket = 篮子类 (refold / fold)
#pragma once

#include "market/quote/lib/PriceLib.hpp"

#include "base/os/Sys.hpp" // memory_usage
#include "data/fundamental/Scan.hpp"
#include "disk/Snap.hpp"
#include "features/bar/Bar1mDay.hpp"
#include "features/pool/Basket.hpp" // basket_table
#include "features/pool/Select.hpp" // all_bar / picks / extends
#include "features/store/Lib.hpp"
#include "features/store/Reader.hpp"
#include "market/quote/lib/BasketRow.hpp"
#include "market/quote/lib/Segment.hpp"      // 段 (个股 / 篮子两类与外盘全史同一套)
#include "market/quote/route/StockRoute.hpp" // 新浪归档

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <numeric>
#include <optional>
#include <set>
#include <string>

namespace market::quote {

using namespace segment;

namespace detail {

constexpr uint64_t kMagic = 0x4441454852504B53ULL;     // "SKPRHEAD" 小端
constexpr uint64_t kHandMagic = 0x444E414852504B53ULL; // "SKPRHAND"
// hand.bin 的头: 交接所对的戳 (与本戳同 = 盘上的交接可直接交)
struct HandHead {
  uint64_t magic = kHandMagic;
  PriceStamp at;
  bool operator==(const HandHead &) const = default;
};
constexpr size_t kB = PriceLib::kBlock;
static_assert(kB == kMaxDays, "封块 = 段的日位图满");
constexpr disk::Node kKindDir[kMarkets] = {disk::RunLibPriceStock, disk::RunLibPriceBasket}; // [类]
constexpr disk::Node kBlockFile[kMarkets] = {disk::RunLibPriceStockBlock, disk::RunLibPriceBasketBlock};
constexpr disk::Node kDayFile[kMarkets] = {disk::RunLibPriceStockDay, disk::RunLibPriceBasketDay};

// 一段的直写 (库段个股整块): 文件映像在 4K 对齐的内存里, tmp 先定长 (能预分配则预分配) 到对齐长, 各片绕过页缓存并发写
//   (缓冲写同一文件在 inode 写锁上排队; 界内对齐直写只拿共享锁), done 截到实长换上 (base/file/TmpFile.hpp 直写; 没 done 即弃 tmp)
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

// 两类逐个: f.template operator()<类>()
template <class F>
inline void each_kind(F &&f) {
  f.template operator()<kStock>();
  f.template operator()<kBasket>();
}

using base::snap::items;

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

// 存价 → 有效价的倍数: 个股 1 (原价), 篮子 = 因子
template <Kind S>
inline double scale_of(const DayRec &r) { return S == kBasket ? r.f : 1.0; }

template <Kind S>
inline Candle candle_of(const DayRec &r, base::Ymd d) {
  const double a = scale_of<S>(r);
  const auto at = [a](float v) { return static_cast<float>(v * a); };
  return {{at(r.open), at(r.high), at(r.low), at(r.close), r.amount}, d, at(r.ref), r.flow};
}

// 一只一日 (个股类存的日根 d + 分钟根 m, nullptr = 无) → 篮子合成的 Leg (基准 = 存的前收, 根 = 存价即原价); 分钟根只解槽 [lo, hi)
inline Leg leg_of(const DayRec &d, const Slot *m, Cell &c, Bars &b, int lo, int hi) {
  c = cell(d.open, d.high, d.low, d.close, d.amount);
  if (m)
    unpack(m, AxisId::A, d.k, 1.0, b, lo, hi);
  else
    b.has.reset();
  return {d.ref, &c, &b};
}

// 篮子的源 = 个股类一段的段内第 j 日 (行 = 全局 id; 该日无根的行 = 无日根无分钟根)
struct SegDay {
  base::Ymd date;
  const Seg &sg;
  size_t j;
  size_t size() const { return sg.rows().size(); }
  uint32_t id(size_t r) const { return sg.rows()[r].key; }
  Leg leg(size_t r, Cell &c, Bars &b, int lo, int hi) const {
    const RowAt &x = sg.rows()[r];
    if (!(x.day >> j & 1)) {
      b.has.reset();
      return {1.f, nullptr, &b};
    }
    return leg_of(sg.day(x, j), sg.min(x, j), c, b, lo, hi);
  }
};

} // namespace detail

using namespace detail;

// 两类的段 (各自日序): 一段 = 首日下标 + 映射 (与读出的全史共持)
struct PriceStore {
  struct Part {
    size_t day = 0;
    std::shared_ptr<const Seg> seg;
  };
  PerMarket<std::vector<Part>> kind;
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
  bool keep = false;      // 另留分钟根的还原 (库段同趟合成篮子用: 一只一日只解一次, 与 leg_of 解出的逐位相同)
  std::vector<Bars> full; // [分钟根] mins 的还原 (keep; 只增不减, 逐日复用前 mins.size() 个)

  void clear() { keys.clear(), recs.clear(), at.clear(), mins.clear(); }
  // 第 q 行的分钟根; 无 → nullptr
  const Slot *minute(size_t q) const { return at[q] >= 0 ? mins[static_cast<size_t>(at[q])].s : nullptr; }
  // 键 key 的日根 / 分钟根; 无 → nullptr
  const DayRec *rec(uint32_t key) const {
    const size_t q = find_key(keys, key);
    return q < keys.size() ? &recs[q] : nullptr;
  }
  const Slot *min(uint32_t key) const {
    const size_t q = find_key(keys, key);
    return q < keys.size() ? minute(q) : nullptr;
  }
  // 一行: 日根 c (存价口径) + 前收 ref + 资金流摘要 + 分钟根 b (nullptr / 无根 = 无; 各根净流入 net)
  template <Kind S>
  void add(uint32_t key, const Cell &c, float ref, const DayFlow &flow, const Bars *b, std::span<const double> net) {
    assert(keys.empty() || keys.back() < key);
    DayRec r{0, c.open, c.high, c.low, c.close, ref, static_cast<float>(c.amount), flow, {}};
    const bool m = b && b->has.any();
    if (m) {
      r.k = pack(*b, net, S == kStock, mins.emplace_back());
      if (keep) {
        if (full.size() < mins.size())
          full.emplace_back();
        unpack(mins.back(), r.k, 1.0, full[mins.size() - 1]);
      }
    }
    keys.push_back(key), recs.push_back(r), at.push_back(m ? static_cast<int32_t>(mins.size()) - 1 : -1);
  }
  // 个股各行 ← 源的一日 (无成交不收; 净流入 = 本只分钟涨跌法)
  template <class Src>
  void put_stocks(const Src &src) {
    Cell c;
    Bars b;
    std::array<double, kSlots> net;
    for (size_t j = 0; j < src.size(); ++j)
      if (const Leg g = src.leg(j, c, b); g.day) {
        net.fill(0);
        net_flow(*g.bars, g.base, net);
        add<kStock>(src.id(j), *g.day, g.base, day_flow(*g.bars, net), g.bars, net);
      }
  }
  // 篮子各行 ← Lane 的一日 (前日 = 1)
  void put_baskets(std::span<const Day> ys) {
    for (size_t b = 0; b < ys.size(); ++b)
      if (const Day &y = ys[b]; y.candle.date)
        add<kBasket>(static_cast<uint32_t>(b), y.candle, 1.f, y.candle.flow, &y.bars, y.bars.net);
  }
  // 落成单日段 (tag 见 SegHead)
  void write(const std::filesystem::path &p, uint64_t tag) const {
    write_seg(p, tag, 1, keys, kShapeA, [&](size_t q, size_t) { return &recs[q]; }, [&](size_t q, size_t) { return minute(q); });
  }
};

// 篮子类一趟要落的一段: 首日 + 日数; old = 换掉的旧段 (refold; 空 = 新段, fold); keep = 已是新表的段 (只重放链); block = 落成块 (否则单日段)
struct BasketSeg {
  size_t day = 0, n = 0;
  std::shared_ptr<const Seg> old;
  bool keep = false, block = false;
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

} // namespace market::quote
