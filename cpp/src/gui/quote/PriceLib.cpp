#include "gui/quote/PriceLib.hpp"

#include "features/Bar1mDay.hpp"
#include "features/Panel/PoolSelect.hpp" // all_bar / picks / extends
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "fundamental/Scan.hpp"
#include "gui/account/AccountSide.hpp" // 账户一侧的回放
#include "gui/quote/BasketRow.hpp"
#include "gui/quote/services/QuoteService.hpp" // 新浪归档
#include "live/Flows.hpp"                      // 资金流水账本
#include "misc/cross_platform.hpp"             // memory_usage
#include "misc/snap.hpp"
#include "shared/Basket.hpp" // basket_table

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <map>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <system_error>

namespace GUI::Quote {

namespace {

constexpr uint64_t kMagic = 0x4441454852504B53ULL;    // "SKPRHEAD" 小端
constexpr uint64_t kSegMagic = 0x5452415052504B53ULL; // "SKPRPART"
constexpr size_t kB = PriceLib::kBlock;
constexpr disk::Node kSideDir[kMarkets] = {disk::LibPriceStock, disk::LibPriceBasket}; // [侧]
constexpr disk::Node kBlockFile[kMarkets] = {disk::LibPriceStockBlock, disk::LibPriceBasketBlock};
constexpr disk::Node kDayFile[kMarkets] = {disk::LibPriceStockDay, disk::LibPriceBasketDay};

// 一行一日的日根 (只存有日根的): 存价口径 (个股 = 原价, 篮子 = 比), ref = 前收 (篮子 = 1); k = 当日分钟紧凑根的价基 / 步长
struct DayRec {
  double f; // 因子 (过链后)
  float open, high, low, close, ref, amount;
  DayFlow flow;
  Scale k;
};

// 段 = SegHead + RowAt [rows] + DayRec [recs] + Packed [recs] (分钟根与日根同位: 有日根缺分钟根的占一格空根);
//   tag = 篮子侧所依的篮子表指纹 (个股侧 0)
struct SegHead {
  uint64_t magic, tag;
  uint32_t days, rows;
  uint64_t recs;
};
// 段里的一行: 日根 / 分钟根的位图 (位 j = 段内第 j 日; 分钟根 ⊂ 日根), 日根与分钟根同自 at 起按日序连续
struct RowAt {
  uint32_t key, at;
  uint64_t day, min;
};
size_t seg_bytes(const SegHead &h) { return sizeof(SegHead) + h.rows * sizeof(RowAt) + h.recs * (sizeof(DayRec) + sizeof(Packed)); }
uint64_t below(size_t j) { return (uint64_t{1} << j) - 1; }
// 行 r 段内第 j 日 (须有日根) 的格
size_t slot(const RowAt &r, size_t j) { return r.at + static_cast<size_t>(std::popcount(r.day & below(j))); }
// 空根 (占位的格)
const Packed &void_packed() {
  static const Packed p = [] {
    Packed x;
    for (Slot &s : x.s)
      s = {0, 0, 0, kNoBar, 0, 0};
    return x;
  }();
  return p;
}
// m 的各位 j 升序: f(j)
template <class F>
void bits(uint64_t m, F &&f) {
  for (; m; m &= m - 1)
    f(static_cast<size_t>(std::countr_zero(m)));
}

// 一段的只读映射 (各份 Series 的分钟视图随 shared_ptr 共持; 文件被删 / 换掉后映射照旧可读)
class Seg {
public:
  // p 是 days 日的完整段 (头 + 长度对得上): 掉电截断 / 写坏的段当作缺
  static bool whole(const std::filesystem::path &p, size_t days) {
    std::error_code ec;
    const uintmax_t n = std::filesystem::file_size(p, ec);
    if (ec || n < sizeof(SegHead))
      return false;
    SegHead h{};
    std::FILE *f = std::fopen(p.c_str(), "rb");
    const bool got = f && std::fread(&h, sizeof(h), 1, f) == 1;
    if (f)
      std::fclose(f);
    return got && h.magic == kSegMagic && h.days == days && seg_bytes(h) == n;
  }
  explicit Seg(const std::filesystem::path &p) {
    const int fd = ::open(p.c_str(), O_RDONLY);
    assert(fd >= 0 && "price/: 段打不开");
    struct stat sb{};
    [[maybe_unused]] const int st = ::fstat(fd, &sb);
    assert(st == 0);
    n_ = static_cast<size_t>(sb.st_size);
    void *m = ::mmap(nullptr, n_, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    assert(m != MAP_FAILED && "price/: 段映射失败");
    ::madvise(m, n_, MADV_RANDOM);
    base_ = static_cast<const std::byte *>(m);
    h_ = reinterpret_cast<const SegHead *>(base_);
    assert(n_ >= sizeof(SegHead) && h_->magic == kSegMagic && seg_bytes(*h_) == n_ && "price/: 段损坏");
    rows_ = {reinterpret_cast<const RowAt *>(h_ + 1), h_->rows};
    recs_ = reinterpret_cast<const DayRec *>(rows_.data() + rows_.size());
    mins_ = reinterpret_cast<const Packed *>(recs_ + h_->recs);
  }
  Seg(const Seg &) = delete;
  Seg &operator=(const Seg &) = delete;
  ~Seg() { ::munmap(const_cast<std::byte *>(base_), n_); }

  size_t days() const { return h_->days; }
  uint64_t tag() const { return h_->tag; }
  std::span<const RowAt> rows() const { return rows_; }
  const RowAt *row(uint32_t key) const {
    const auto it = std::ranges::lower_bound(rows_, key, {}, &RowAt::key);
    return it != rows_.end() && it->key == key ? &*it : nullptr;
  }
  // 行 r 段内第 j 日 (须有日根) 的日根 / 分钟根 (无 → nullptr)
  const DayRec &day(const RowAt &r, size_t j) const {
    assert(r.day >> j & 1);
    return recs_[slot(r, j)];
  }
  const Packed *min(const RowAt &r, size_t j) const { return r.min >> j & 1 ? &mins_[slot(r, j)] : nullptr; }
  // 行 r 的记录先一并发出读
  void will(const RowAt &r, bool minute) const {
    const size_t n = static_cast<size_t>(std::popcount(r.day));
    advise(recs_ + r.at, n * sizeof(DayRec));
    if (minute)
      advise(mins_ + r.at, n * sizeof(Packed));
  }
  // 键 keys (升序) 的行 (连分钟根) 先一并发出读: 段内相邻的行并成一次
  void will(std::span<const uint32_t> keys) const {
    auto k = keys.begin();
    for (size_t r = 0; r < rows_.size() && k != keys.end();) {
      if (rows_[r].key < *k) {
        ++r;
      } else if (*k < rows_[r].key) {
        ++k;
      } else {
        const size_t r0 = r;
        while (r < rows_.size() && k != keys.end() && rows_[r].key == *k)
          ++r, ++k;
        will_rows(r0, r);
      }
    }
  }
  // 整段先发出读
  void will() const { will_rows(0, rows_.size()); }

private:
  // 行 [r0, r1) 的日根 / 分钟根 (段内各自连续)
  void will_rows(size_t r0, size_t r1) const {
    if (r0 == r1)
      return;
    const size_t a = rows_[r0].at, z = rows_[r1 - 1].at + static_cast<size_t>(std::popcount(rows_[r1 - 1].day));
    advise(recs_ + a, (z - a) * sizeof(DayRec));
    advise(mins_ + a, (z - a) * sizeof(Packed));
  }
  static void advise(const void *p, size_t n) {
    static const uintptr_t pg = static_cast<uintptr_t>(::sysconf(_SC_PAGESIZE));
    const uintptr_t a = reinterpret_cast<uintptr_t>(p) / pg * pg;
    if (n > 0)
      ::madvise(reinterpret_cast<void *>(a), reinterpret_cast<uintptr_t>(p) + n - a, MADV_WILLNEED);
  }
  const std::byte *base_ = nullptr;
  size_t n_ = 0;
  const SegHead *h_ = nullptr;
  std::span<const RowAt> rows_;
  const DayRec *recs_ = nullptr;
  const Packed *mins_ = nullptr;
};

// 一段的写: tmp 上顺序写, done 换上
class SegOut {
public:
  explicit SegOut(std::filesystem::path p) : p_(std::move(p)), tmp_(p_) {
    tmp_ += ".tmp";
    f_ = std::fopen(tmp_.c_str(), "wb");
    assert(f_ && "price/: 段建不出来");
  }
  template <class T>
  void all(std::span<const T> x) {
    [[maybe_unused]] const size_t n = std::fwrite(x.data(), sizeof(T), x.size(), f_);
    assert(n == x.size() && "price/: 段写入失败");
  }
  template <class T>
  void put(const T &x) {
    all(std::span<const T>(&x, 1));
  }
  void done() {
    [[maybe_unused]] const int c = std::fclose(f_);
    assert(c == 0 && "price/: 段写入失败");
    std::filesystem::rename(tmp_, p_);
  }

private:
  std::filesystem::path p_, tmp_;
  std::FILE *f_ = nullptr;
};

// 一段的直写 (库段个股整块): 文件映像在 4K 对齐的内存里, tmp 先定长 (能预分配则预分配) 到对齐长, 各片绕过页缓存并发写
//   (缓冲写同一文件在 inode 写锁上排队; 界内对齐直写只拿共享锁), done 截到实长换上; 没 done 即弃 tmp.
//   文件系统不支持直写 (tmpfs 等) → 退回缓冲写 (照样对, 只是各片排队)
class SegDirect {
public:
  static constexpr size_t kAlign = 4096, kChunk = size_t{64} << 20; // 对齐 / 一片
  static size_t span(size_t n) { return (n + kAlign - 1) / kAlign * kAlign; }
  SegDirect(std::filesystem::path p, size_t bytes) : p_(std::move(p)), tmp_(p_), bytes_(bytes) {
    tmp_ += ".tmp";
    const off_t len = static_cast<off_t>(span(bytes_));
#ifdef __linux__
    fd_ = ::open(tmp_.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_DIRECT, 0644);
    if (fd_ < 0 && errno == EINVAL)
      fd_ = ::open(tmp_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    assert(fd_ >= 0 && "price/: 段建不出来");
    [[maybe_unused]] const int t = ::fallocate(fd_, 0, 0, len) == 0 ? 0 : ::ftruncate(fd_, len); // 不支持预分配 → 只定长
#else
    fd_ = ::open(tmp_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    assert(fd_ >= 0 && "price/: 段建不出来");
#ifdef __APPLE__
    ::fcntl(fd_, F_NOCACHE, 1);
#endif
    [[maybe_unused]] const int t = ::ftruncate(fd_, len);
#endif
    assert(t == 0 && "price/: 段建不出来");
  }
  SegDirect(const SegDirect &) = delete;
  SegDirect &operator=(const SegDirect &) = delete;
  ~SegDirect() {
    if (fd_ >= 0) {
      ::close(fd_);
      std::filesystem::remove(tmp_);
    }
  }
  // 映像 img 的 [off, off + n) 落盘 (off / n 皆 4K 的倍数)
  void put(const std::byte *img, size_t off, size_t n) const {
    assert(off % kAlign == 0 && n % kAlign == 0 && off + n <= span(bytes_));
    [[maybe_unused]] const size_t w = file_pwrite(fd_, img + off, n, off);
    assert(w == n && "price/: 段写入失败");
  }
  void done() {
    [[maybe_unused]] const int t = ::ftruncate(fd_, static_cast<off_t>(bytes_));
    [[maybe_unused]] const int c = ::close(fd_);
    assert(t == 0 && c == 0 && "price/: 段写入失败");
    fd_ = -1;
    std::filesystem::rename(tmp_, p_);
  }

private:
  std::filesystem::path p_, tmp_;
  size_t bytes_ = 0;
  int fd_ = -1;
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

disk::Key at_day(const disk::Key &lib, misc::Ymd d) {
  disk::Key k = lib;
  k.date = d;
  return k;
}

// 两侧逐个: f.template operator()<侧>()
template <class F>
void each_side(F &&f) {
  f.template operator()<kStock>();
  f.template operator()<kBasket>();
}

using misc::snap::items;

// head.bin = 头 + 体 (体 = body(ar)): 读 = 有文件且头 == want 才读体, 返回 = 读了体 ⇄ 写
template <class Head, class Body>
bool snap_read(disk::Node n, const disk::Key &k, const Head &want, Body &&body) {
  if (!disk::exists(n, k))
    return false;
  const std::string blob = disk::read(n, k);
  misc::snap::Load ar(std::as_bytes(std::span(blob)));
  Head h;
  ar(h);
  if (!(h == want))
    return false;
  body(ar);
  assert(ar.done() && "head.bin: 文件尾有多余字节");
  return true;
}
template <class Head, class Body>
void snap_write(disk::Node n, const disk::Key &k, const Head &head, Body &&body) {
  std::vector<std::byte> blob;
  misc::snap::Save ar(blob);
  ar(head);
  body(ar);
  disk::write(n, k, {reinterpret_cast<const char *>(blob.data()), blob.size()});
}

// 一行一日过链 z: base = 当日前收 (存价口径), close = 当日收; origin = 首个有根日的因子. 返回当日因子
double step(PriceLib::Link &z, float base, float close, double origin) {
  assert(close > 0);
  if (z.ref > 0 && base > 0)
    z.f *= z.ref / base, z.ref = base;
  if (!(z.f > 0))
    z.f = origin;
  z.ref = close;
  return z.f;
}
template <Side S>
constexpr double origin() { return S == kStock ? 1.0 : PriceLib::kBase; }

// 一行一日的 收 / 前收: 成员过日的漂移比
float rel_of(const DayRec &r) { return r.ref > 0 ? r.close / r.ref : 1.f; }
float rel_of(const Candle &c) { return traded(c) && c.ref > 0 ? c.close / c.ref : 1.f; }

// 存价 → 有效价的倍数: 个股 1 (原价), 篮子 = 因子
template <Side S>
double scale_of(const DayRec &r) { return S == kBasket ? r.f : 1.0; }

template <Side S>
Candle candle_of(const DayRec &r, misc::Ymd d) {
  const double a = scale_of<S>(r);
  const auto at = [a](float v) { return static_cast<float>(v * a); };
  return {{at(r.open), at(r.high), at(r.low), at(r.close), r.amount}, d, at(r.ref), r.flow};
}

// 一只一日 (个股侧存的日根 d + 分钟根 m, nullptr = 无) → 篮子合成的 Leg (基准 = 存的前收, 根 = 存价即原价); 分钟根只解槽 [lo, hi)
Leg leg_of(const DayRec &d, const Packed *m, Cell &c, Bars &b, int lo, int hi) {
  c = cell(d.open, d.high, d.low, d.close, d.amount);
  if (m)
    unpack(*m, d.k, 1.0, b, lo, hi);
  else
    b.has.reset();
  return {d.ref, &c, &b};
}

// 篮子的源 = 个股侧一段的段内第 j 日 (行 = 全局 id; 该日无根的行 = 无日根无分钟根)
struct SegDay {
  misc::Ymd date;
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

// 一段 n 日写到 p: 行 = 键 keys (升序) 里有根的; rec(q, j) / min(q, j) = 第 q 个键段内第 j 日的日根 / 分钟根 (nullptr = 无; 分钟根只随日根)
template <class Rec, class Min>
void write_seg(const std::filesystem::path &p, uint64_t tag, size_t n, std::span<const uint32_t> keys, Rec &&rec, Min &&min) {
  assert(n >= 1 && n <= kB);
  std::vector<RowAt> rows;
  std::vector<size_t> qs; // [行] 键位
  uint64_t recs = 0;
  for (size_t q = 0; q < keys.size(); ++q) {
    RowAt x{keys[q], static_cast<uint32_t>(recs), 0, 0};
    for (size_t j = 0; j < n; ++j)
      if (rec(q, j)) {
        x.day |= uint64_t{1} << j;
        if (min(q, j))
          x.min |= uint64_t{1} << j;
      }
    if (!x.day)
      continue;
    recs += static_cast<uint64_t>(std::popcount(x.day));
    rows.push_back(x), qs.push_back(q);
  }
  SegOut o(p);
  o.put(SegHead{kSegMagic, tag, static_cast<uint32_t>(n), static_cast<uint32_t>(rows.size()), recs});
  o.all(std::span<const RowAt>(rows));
  for (size_t r = 0; r < rows.size(); ++r)
    bits(rows[r].day, [&](size_t j) { o.put(*rec(qs[r], j)); });
  for (size_t r = 0; r < rows.size(); ++r)
    bits(rows[r].day, [&](size_t j) {
      const Packed *m = min(qs[r], j);
      o.put(m ? *m : void_packed());
    });
  o.done();
}

// kBlock 个单日段 ds (日序) 并成一块 p
void seal_block(const std::filesystem::path &p, std::span<const Seg *const> ds) {
  assert(ds.size() == kB);
  std::vector<uint32_t> keys;
  for (const Seg *d : ds)
    for (const RowAt &r : d->rows())
      keys.push_back(r.key);
  std::ranges::sort(keys);
  keys.erase(std::ranges::unique(keys).begin(), keys.end());
  write_seg(
      p, ds[0]->tag(), kB, keys,
      [&](size_t q, size_t j) -> const DayRec * { const RowAt *r = ds[j]->row(keys[q]); return r ? &ds[j]->day(*r, 0) : nullptr; },
      [&](size_t q, size_t j) -> const Packed * { const RowAt *r = ds[j]->row(keys[q]); return r ? ds[j]->min(*r, 0) : nullptr; });
}

} // namespace

// 两侧的段 (各自日序): 一段 = 首日下标 + 映射 (与读出的全史共持)
struct PriceStore {
  struct Part {
    size_t day = 0;
    std::shared_ptr<const Seg> seg;
  };
  PerMarket<std::vector<Part>> side;
  // 一侧日 i 所在的段 + 段内日
  std::pair<const Seg *, size_t> at(Side s, size_t i) const {
    const std::vector<Part> &ps = side[s];
    const auto it = std::ranges::upper_bound(ps, i, {}, &Part::day);
    assert(it != ps.begin() && i - it[-1].day < it[-1].seg->days());
    return {it[-1].seg.get(), i - it[-1].day};
  }
};

// 一侧一日的件: 行按键升序追加, 过链后落成单日段
struct DayBuild {
  std::vector<uint32_t> keys;
  std::vector<DayRec> recs;
  std::vector<int32_t> at; // [行] 分钟根在 mins 的下标 (−1 = 无)
  std::vector<Packed> mins;
  bool keep = false;      // 另留分钟根的还原 (库段同趟合成篮子用: 一只一日只解一次, 与 leg_of 解出的逐位相同)
  std::vector<Bars> full; // [分钟根] mins 的还原 (keep; 只增不减, 逐日复用前 mins.size() 个)

  void clear() { keys.clear(), recs.clear(), at.clear(), mins.clear(); }
  // 第 q 行的分钟根; 无 → nullptr
  const Packed *minute(size_t q) const { return at[q] >= 0 ? &mins[static_cast<size_t>(at[q])] : nullptr; }
  // 键 key 的日根 / 分钟根; 无 → nullptr
  const DayRec *rec(uint32_t key) const {
    const size_t q = find(key);
    return q < keys.size() ? &recs[q] : nullptr;
  }
  const Packed *min(uint32_t key) const {
    const size_t q = find(key);
    return q < keys.size() ? minute(q) : nullptr;
  }
  // 一行: 日根 c (存价口径) + 前收 ref + 资金流摘要 + 分钟根 b (nullptr / 无根 = 无; 各根净流入 net)
  template <Side S>
  void add(uint32_t key, const Cell &c, float ref, const DayFlow &flow, const Bars *b, std::span<const double, kSlots> net) {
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
    write_seg(p, tag, 1, keys, [&](size_t q, size_t) { return &recs[q]; }, [&](size_t q, size_t) { return minute(q); });
  }

private:
  size_t find(uint32_t key) const {
    const auto it = std::ranges::lower_bound(keys, key);
    return it != keys.end() && *it == key ? static_cast<size_t>(it - keys.begin()) : keys.size();
  }
};

// 篮子侧一趟要落的一段: 首日 + 日数; old = 换掉的旧段 (refold; 空 = 新段, fold); keep = 已是新表的段 (只重放链); block = 落成块 (否则单日段)
struct BasketSeg {
  size_t day = 0, n = 0;
  std::shared_ptr<const Seg> old;
  bool keep = false, block = false;
};

namespace {

// 一侧一日的件 b 过链 z (就地推进, 填因子)
template <Side S>
void chain(DayBuild &b, std::vector<PriceLib::Link> &z) {
  for (size_t j = 0; j < b.keys.size(); ++j) {
    DayRec &r = b.recs[j];
    r.f = step(z[b.keys[j]], r.ref, r.close, origin<S>());
  }
}

// 篮子的源 = 个股侧一日的件 (库段同趟, 内存里, keep; 与落盘后的 SegDay 同值: 分钟根 = 件里留的还原, 不逐块再解)
struct BuildDay {
  misc::Ymd date;
  const DayBuild &b;
  size_t size() const { return b.keys.size(); }
  uint32_t id(size_t r) const { return b.keys[r]; }
  Leg leg(size_t r, Cell &c, Bars &, int, int) const {
    static const Bars kNone{};
    assert(b.keep);
    const DayRec &d = b.recs[r];
    c = cell(d.open, d.high, d.low, d.close, d.amount);
    return {d.ref, &c, b.at[r] >= 0 ? &b.full[static_cast<size_t>(b.at[r])] : &kNone};
  }
};

// 库段一趟的一件 (每线程一份, 逐日复用): 日根行 / 分钟的读 (+ 按组读的分钟根) + 个股一日的件 + 篮子合成件 (同趟时)
struct LibWork {
  LibWork(size_t A, size_t baskets) : lane(baskets) {
    row_alloc(dc, A);
    minute_alloc(mc, A);
    b.keep = baskets > 0;
  }
  FeatureRead::DayColumns dc, mc;
  MinuteBlock mb;
  DayBuild b;
  Members mem;
  Lane lane;
};

// 库段一块的件 (两批轮用: 上一批各块的收尾与本批各块的合成并行): 块首日 + 日根行 [块内日 + 1] (首项 = 块首日的前一日) + 篮子件 [块内日];
//   整块另有 段头 / 行表 / 带分钟根 [日][行] + 个股块的文件映像 (各日的日根 / 分钟根直接进格) 与其直写;
//   收尾分片落盘: 头片 [0, head) = 段头 + 行表 + 日根 (过链后) 连分钟根打头不足 4K 的, 其后分钟根每 kChunk 一片
struct LibBlock {
  size_t i0 = 0;
  std::vector<Row> rws = std::vector<Row>(kB + 1);
  std::vector<DayBuild> bb;
  SegHead h{};
  std::vector<RowAt> rs;
  std::vector<uint8_t> has;
  Aligned img;
  std::optional<SegDirect> out;
  size_t bytes() const { return seg_bytes(h); }
  size_t at_rec() const { return sizeof(SegHead) + rs.size() * sizeof(RowAt); }
  size_t at_min() const { return at_rec() + h.recs * sizeof(DayRec); }
  DayRec *recs() const { return reinterpret_cast<DayRec *>(img.data() + at_rec()); }
  Packed *mins() const { return reinterpret_cast<Packed *>(img.data() + at_min()); }
  size_t head() const { return SegDirect::span(at_min()); }
  size_t pieces() const { return (SegDirect::span(bytes()) - head() + SegDirect::kChunk - 1) / SegDirect::kChunk; } // 分钟根的片数
};

// 个股补段一日的件 (逐批复用): 源的读 (基本面段 = bar1m, 新浪段 = 归档的日根 / 分钟根 [全局 id]) + 一日的件
struct TailWork {
  Bar1mDay bd;
  fundamental::Scratch xs;
  std::vector<Candle> spx;
  std::vector<Bars> sbars;
  DayBuild b;
};

// 一侧盘上第 i 日的根照样过链 z (留着的日: 只重放链, 不动段)
template <Side S>
void rechain(const PriceStore &st, size_t i, std::vector<PriceLib::Link> &z) {
  const auto [sg, j] = st.at(S, i);
  for (const RowAt &r : sg->rows())
    if (r.day >> j & 1) {
      const DayRec &x = sg->day(r, j);
      step(z[r.key], x.ref, x.close, origin<S>());
    }
}

// 补段的成员 tm 过个股侧第 i 日 (d → 次一交易日 next): 漂移比 = 当日的 收 / 前收 (无日根 1); rel = [全局 id] 暂存
void drift_day(const PriceStore &st, size_t i, misc::Ymd d, misc::Ymd next, Members &tm, std::vector<float> &rel) {
  std::ranges::fill(rel, 1.f);
  const auto [sg, j] = st.at(kStock, i);
  for (const RowAt &r : sg->rows())
    if (r.day >> j & 1)
      rel[r.key] = rel_of(sg->day(r, j));
  drift(tm, d, next, rel);
}

// 一侧的首日 (只定成员, 无根): 空段
std::shared_ptr<const Seg> first_day(Side s, const disk::Key &lib, misc::Ymd d, uint64_t tag) {
  disk::ensure(kSideDir[s], lib);
  const std::filesystem::path p = disk::path(kDayFile[s], at_day(lib, d));
  DayBuild{}.write(p, tag);
  return std::make_shared<const Seg>(p);
}

} // namespace

int PriceLib::threads() {
  const MemoryUsage mu = memory_usage();
  const size_t n = (mu.total_bytes - mu.used_bytes) / 2 / kThreadBytes;
  return static_cast<int>(std::clamp<size_t>(n, 1, static_cast<size_t>(misc::exec::hw())));
}

PriceLib::PriceLib(std::shared_ptr<const Calendar> cal, std::function<void(const Handoff &)> bind) : cal_(std::move(cal)), bind_(std::move(bind)) {
  assert(cal_ && !cal_->days.empty() && bind_);
  Start();
}
PriceLib::~PriceLib() {
  quit_.store(true, std::memory_order_relaxed);
  Stop();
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
  snap_write(disk::LibPriceHead, lib_, head_, [&](auto &ar) { snap(ar); });
}

PriceStamp PriceLib::stamp() const { return {head_.lib, table_, dates_.back(), dates_.size(), lib_days_, fund_days_}; }

bool PriceLib::open_side(Side s) {
  const size_t D = days(s), B = sealed_[s] * kB;
  std::set<misc::Ymd> blocks, singles;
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
    if (!Seg::whole(path(i), i < B ? kB : 1))
      return false;
  std::vector<PriceStore::Part> &ps = store_->side[s];
  ps.clear();
  for (size_t i = 0; i < D; i += i < B ? kB : 1)
    ps.push_back({i, std::make_shared<const Seg>(path(i))});
  return true;
}

void PriceLib::wipe(const std::vector<misc::Ymd> &dates) {
  store_ = std::make_unique<PriceStore>();
  dates_ = {dates.front()}, lib_days_ = 1, fund_days_ = 0, sealed_[kStock] = 0;
  link_[kStock].assign(asset_axis().size(), Link{});
  prefix_ = asset_axis().hash_at(rows(kStock));
  disk::remove(disk::LibPrice, lib_);
  store_->side[kStock].push_back({0, first_day(kStock, lib_, dates_[0], 0)});
  wipe_baskets();
}

void PriceLib::wipe_baskets() {
  const BasketTable &bt = basket_table();
  table_ = bt.hash(), bkeys_ = bt.keys(), bdays_ = 1, sealed_[kBasket] = 0;
  link_[kBasket].assign(bt.size(), Link{});
  disk::remove(kSideDir[kBasket], lib_);
  store_->side[kBasket].clear();
  store_->side[kBasket].push_back({0, first_day(kBasket, lib_, dates_[0], table_)});
  save_head();
}

void PriceLib::reopen(const FeatureLib &lib, const std::vector<misc::Ymd> &dates) {
  lib_ = lib_key(lib.id);
  const AssetAxis &ax = asset_axis();
  const Head want{kMagic, lib.axis.hash, dates.front()};
  const auto fits = [&] { return head_ == want && pool::extends(std::span(dates_).first(lib_days_), dates); };
  if (!(store_ && fits())) {
    store_ = std::make_unique<PriceStore>();
    head_ = {}, prefix_ = table_ = 0, dates_.clear(), lib_days_ = fund_days_ = bdays_ = 0, sealed_ = {}, link_ = {}, at_ = {};
    if (snap_read(disk::LibPriceHead, lib_, want, [&](auto &ar) { snap(ar); })) {
      head_ = want;
      assert(lib_days_ >= 1 && lib_days_ + fund_days_ <= dates_.size() && bdays_ >= 1 && bdays_ <= dates_.size() && "price/head.bin: 段日数越界");
      assert(sealed_[kStock] * kB <= lib_days_ && sealed_[kBasket] * kB <= std::min(bdays_, lib_days_) && "price/head.bin: 封块数越界");
    }
    if (!(fits() && rows(kStock) <= ax.size() && ax.hash_at(rows(kStock)) == prefix_ && open_side(kStock))) {
      head_ = want;
      wipe(dates);
    } else if (!open_side(kBasket)) {
      wipe_baskets();
    }
  }
  // 篮子表变了: 留给 refold 按身份重排; 段里混着第三张表的 (换到一半表又变) → 篮子侧从头. 个股侧不动
  if (const uint64_t h = basket_table().hash();
      table_ != h && !std::ranges::all_of(store_->side[kBasket], [&](const PriceStore::Part &p) { return p.seg->tag() == table_ || p.seg->tag() == h; }))
    wipe_baskets();
  if (rows(kStock) < ax.size()) { // 资产轴长了: 新行的链自无起
    link_[kStock].resize(ax.size());
    prefix_ = ax.hash_at(rows(kStock));
    save_head();
  }
}

template <Side S>
void PriceLib::commit(misc::Ymd d, DayBuild &b, std::vector<Link> &z) {
  const size_t i = days(S);
  assert(S == kStock || (i < dates_.size() && dates_[i] == d));
  chain<S>(b, z);
  const std::filesystem::path f = disk::path(kDayFile[S], at_day(lib_, d));
  b.write(f, S == kBasket ? table_ : 0);
  b.clear();
  store_->side[S].push_back({i, std::make_shared<const Seg>(f)});
  if constexpr (S == kStock)
    dates_.push_back(d);
  else
    ++bdays_;
}

template <Side S>
void PriceLib::seal() {
  std::vector<PriceStore::Part> &ps = store_->side[S];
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
  const std::vector<misc::Ymd> gone(dates_.begin() + static_cast<ptrdiff_t>(D), dates_.end());
  dates_.resize(D), fund_days_ = std::min(fund_days_, D - lib_days_), bdays_ = std::min(bdays_, D);
  save_head();
  for (std::vector<PriceStore::Part> &ps : store_->side)
    while (ps.back().day >= D)
      ps.pop_back();
  for (const misc::Ymd d : gone)
    for (const disk::Node n : kDayFile)
      disk::remove(n, at_day(lib_, d));
}

void PriceLib::cut_baskets(size_t B) {
  assert(B >= std::max<size_t>(1, sealed_[kBasket] * kB) && B <= bdays_);
  const size_t was = bdays_;
  bdays_ = B;
  save_head();
  std::vector<PriceStore::Part> &ps = store_->side[kBasket];
  while (ps.back().day >= B)
    ps.pop_back();
  for (size_t i = B; i < was; ++i)
    disk::remove(kDayFile[kBasket], at_day(lib_, dates_[i]));
}

bool PriceLib::sync(const FeatureLib &lib, const std::vector<misc::Ymd> &dates, misc::Ymd mark) {
  assert(dates.size() >= 2 && mark > 0);
  reopen(lib, dates);
  const fundamental::Catalog cat;
  const std::vector<misc::Ymd> &trading = cal_->days;
  const auto lo = std::upper_bound(trading.begin(), trading.end(), dates.back());
  const auto mid = std::max(lo, std::upper_bound(trading.begin(), trading.end(), mark));
  auto hi = mid;
  while (hi != trading.end() && disk::exists(disk::QuoteDay, {.date = *hi}))
    ++hi;
  const std::vector<misc::Ymd> tail(lo, hi);
  const size_t F = static_cast<size_t>(mid - lo);
  const bool grow = lib_days_ < dates.size();
  const bool rekey = table_ != basket_table().hash(); // 篮子表换了: 篮子侧按身份重排 (refold)
  size_t keep = 0;                                    // 补段留着的日: 库段没长时, 打头 (日, 截) 都不变的
  if (!grow)
    while (keep < std::min(dates_.size() - lib_days_, tail.size()) && dates_[lib_days_ + keep] == tail[keep] && (keep < fund_days_) == (keep < F))
      ++keep;
  const bool fresh = !grow && !rekey && keep == tail.size() && dates_.size() == lib_days_ + keep && bdays_ == dates_.size();
  if (fresh && at_ == stamp())
    return true;
  at_ = {};
  const std::shared_ptr<const pool::Picks> pk = pool::picks(lib, &quit_);
  if (!pk || pk->strip->dates != dates) { // 库在落新日: 下趟再补
    doing.store(Step::Wait, std::memory_order_relaxed);
    return false;
  }
  if (dates_.size() > lib_days_ + keep)
    cut(lib_days_ + keep);
  if (rekey && bdays_ > lib_days_) // 篮子侧的补段日 (冻结成员) 随后由 fold 重合
    cut_baskets(lib_days_);
  // 进度一次定总量: 个股库段新日 + 补段要算的日 + 篮子侧要重排的日 + 要合成的日 (日脊终长 = 库日轴 + 补段)
  begin(Phase::Loading, (grow ? dates.size() - lib_days_ : 0) + (tail.size() - keep) + (rekey ? bdays_ : 0) + (dates.size() + tail.size() - bdays_));

  // 篮子侧跟得上 (表没换, 日数同个股侧) → 库段新日的篮子同趟合成, 不回读个股段
  if (grow && !lib_pass(lib, dates, !rekey && bdays_ == lib_days_ ? pk.get() : nullptr))
    return false;
  if (!fill(cat, tail, F, keep) || (rekey && !refold(*pk)) || !fold(*pk))
    return false;
  drop_archived(dates_[lib_days_ + fund_days_ - 1]);
  at_ = stamp();
  bind_(Handoff{mem_, level_});
  return true;
}

bool PriceLib::lib_pass(const FeatureLib &lib, const std::vector<misc::Ymd> &dates, const pool::Picks *pk) {
  FeatureRead rd(lib, &quit_);
  const PoolAxis &ax = lib.axis;
  const size_t A = ax.size(), N = dates.size(), T = static_cast<size_t>(pool_.threads()), NB = pk ? rows(kBasket) : 0;
  assert(lib_days_ >= 1 && dates_.size() == lib_days_ && (!pk || bdays_ == lib_days_));
  std::vector<std::unique_ptr<LibWork>> works;
  for (size_t t = 0; t < T; ++t)
    works.push_back(std::make_unique<LibWork>(A, NB));
  std::vector<DayBuild> sb(T); // [批内日] 个股件 (单日段)
  for (DayBuild &b : sb)
    b.keep = pk != nullptr;
  // 一批的整块数 G: 核多于一块的日数时多块同批 (各日任务够分给全部线程); 两批的块件至多占此刻可用内存的一半 (映像按行表满估, 连篮子件)
  const size_t G = [&] {
    const MemoryUsage mu = memory_usage();
    const size_t est = kB * (A + NB) * (sizeof(DayRec) + sizeof(Packed));
    return std::clamp<size_t>((T + kB - 1) / kB, 1, std::max<size_t>(1, (mu.total_bytes - mu.used_bytes) / 4 / est));
  }();
  std::vector<LibBlock> blk(2 * G); // 两批轮用
  for (LibBlock &x : blk)
    x.bb.resize(pk ? kB : 0);
  std::vector<uint32_t> bkeys(NB); // 篮子块的行 = 全部篮子
  std::iota(bkeys.begin(), bkeys.end(), 0u);
  // 块 x 内第 k 日 (线程 t): 读分钟 → 个股件 b; 同趟 → 篮子件 x.bb[k]
  const auto day = [&](LibBlock &x, size_t k, int t, DayBuild &b) {
    LibWork &w = *works[static_cast<size_t>(t)];
    const misc::Ymd d = dates[x.i0 + k];
    read_minutes(rd, d, w.mc);
    b.clear();
    b.put_stocks(LibDay{d, ax, x.rws[k], x.rws[k + 1], w.mc, w.mb});
    if (pk) {
      members(*pk, d, w.mem, true);
      w.lane.run(w.mem, BuildDay{d, b});
      x.bb[k].clear();
      x.bb[k].put_baskets(w.lane.day);
    }
    publish(pk ? 2 : 1);
  };
  const auto block_path = [&](Side s, const LibBlock &x) { return disk::path(kBlockFile[s], at_day(lib_, dates[x.i0])); };
  // 整块 x 备件: 行表 = 库轴行 (全局 id 升序) 在块内有日根的日 (判据同 LibDay) ⇒ 各行的格先定, 映像定长;
  //   映像的各格恰由其日填一次 (合成时断言行表与当日的根相符), 尾补零到 4K
  const auto prepare = [&](LibBlock &x) {
    x.rs.clear();
    uint64_t R = 0;
    for (size_t a = 0; a < A; ++a) {
      uint64_t m = 0;
      for (size_t j = 0; j < kB; ++j)
        m |= uint64_t{traded_row(x.rws[j + 1], a)} << j;
      if (m)
        x.rs.push_back({ax.global(a), static_cast<uint32_t>(R), m, 0}), R += static_cast<uint64_t>(std::popcount(m));
    }
    x.h = {kSegMagic, 0, static_cast<uint32_t>(kB), static_cast<uint32_t>(x.rs.size()), R};
    x.has.assign(kB * x.rs.size(), 0);
    x.img.reserve(SegDirect::span(x.bytes()));
    std::memset(x.img.data() + x.bytes(), 0, SegDirect::span(x.bytes()) - x.bytes());
    x.out.emplace(block_path(kStock, x), x.bytes());
  };
  // 一批各块 xs 的收尾 (过链按块序, 各串成一件): 个股逐行过链 (行内即日序)、补分钟位图, 段头 + 行表进映像, 落头片
  const auto heads = [&](std::span<LibBlock> xs) {
    for (size_t d = 0; d < xs.size(); ++d) {
      LibBlock &x = xs[d];
      assert((sealed_[kStock] + d) * kB == x.i0);
      DayRec *rec = x.recs();
      for (size_t r = 0; r < x.rs.size(); ++r) {
        RowAt &y = x.rs[r];
        bits(y.day, [&](size_t i) {
          DayRec &e = rec[slot(y, i)];
          e.f = step(link_[kStock][y.key], e.ref, e.close, origin<kStock>());
          y.min |= uint64_t{x.has[i * x.rs.size() + r]} << i;
        });
      }
      std::memcpy(x.img.data(), &x.h, sizeof(x.h));
      std::memcpy(x.img.data() + sizeof(x.h), x.rs.data(), x.rs.size() * sizeof(RowAt));
      x.out->put(x.img.data(), 0, x.head());
    }
  };
  //   同趟 → 篮子件按日序过链, 直写成块
  const auto baskets = [&](std::span<LibBlock> xs) {
    for (size_t d = 0; d < xs.size(); ++d) {
      LibBlock &x = xs[d];
      assert(bdays_ + d * kB == x.i0 && (sealed_[kBasket] + d) * kB == x.i0);
      for (DayBuild &b : x.bb)
        chain<kBasket>(b, link_[kBasket]);
      write_seg(
          block_path(kBasket, x), table_, kB, bkeys, [&](size_t q, size_t i) { return x.bb[i].rec(static_cast<uint32_t>(q)); },
          [&](size_t q, size_t i) { return x.bb[i].min(static_cast<uint32_t>(q)); });
    }
  };
  //   分钟根第 c 片落盘 (映像在合成时已齐, 各片与上面两件并发)
  const auto piece = [&](LibBlock &x, size_t c) {
    const size_t off = x.head() + c * SegDirect::kChunk;
    x.out->put(x.img.data(), off, std::min(SegDirect::kChunk, SegDirect::span(x.bytes()) - off));
  };
  // 收尾件都落了: 换上两侧的块, 推进日脊, 落头
  const auto adopt = [&](LibBlock &x) {
    x.out->done();
    store_->side[kStock].push_back({x.i0, std::make_shared<const Seg>(block_path(kStock, x))});
    dates_.insert(dates_.end(), dates.begin() + static_cast<ptrdiff_t>(x.i0), dates.begin() + static_cast<ptrdiff_t>(x.i0 + kB));
    ++sealed_[kStock];
    if (pk) {
      store_->side[kBasket].push_back({x.i0, std::make_shared<const Seg>(block_path(kBasket, x))});
      bdays_ += kB, ++sealed_[kBasket];
    }
    lib_days_ = dates_.size();
    save_head();
  };
  const auto stale = [&] {
    if (rd.stale()) // 库在重算: 下次从头核对
      head_ = {};
    return rd.stale();
  };
  // 一趟的一件: 本批第 b 块第 k 日 / 下一批各日的预读 / 上一批各块的过链 + 头片 / 上一批各块的篮子块 / 上一批第 b 块分钟根第 k 片
  struct Job {
    enum Kind : uint8_t { kDay,
                          kAhead,
                          kHeads,
                          kBaskets,
                          kPiece } kind;
    size_t b = 0, k = 0;
  };
  std::span<LibBlock> cur, done; // 本批 / 上一批合成完、待收尾的各块 (随本批的合成一并收尾)
  size_t ahead0 = 0, ahead1 = 0; // 预读的日 [ahead0, ahead1)
  FeatureDay::Scratch pre;       // 预读件 (只用其目录)
  std::vector<Job> seq, pcs;     // 一趟的件序 / 待插的分钟根各片
  const auto exec = [&](const Job &jb, int t) {
    switch (jb.kind) {
    case Job::kAhead:
      for (size_t i = ahead0; i < ahead1; ++i)
        prefetch_day(rd, dates[i], pre);
      return;
    case Job::kHeads:
      return heads(done);
    case Job::kBaskets:
      return baskets(done);
    case Job::kPiece:
      return piece(done[jb.b], jb.k);
    case Job::kDay:
      break;
    }
    // 个股件的行 = 行表里该日有根的行 (同序) → 日根 / 分钟根进格
    LibBlock &x = cur[jb.b];
    const size_t k = jb.k;
    DayBuild &b = works[static_cast<size_t>(t)]->b;
    day(x, k, t, b);
    DayRec *rec = x.recs();
    Packed *mn = x.mins();
    size_t r = 0;
    for (size_t q = 0; q < b.keys.size(); ++q, ++r) {
      while (r < x.rs.size() && !(x.rs[r].day >> k & 1))
        ++r;
      assert(r < x.rs.size() && x.rs[r].key == b.keys[q] && "库段整块: 当日的根与行表不符");
      const size_t s = slot(x.rs[r], k);
      const Packed *m = b.minute(q);
      rec[s] = b.recs[q], mn[s] = m ? *m : void_packed(), x.has[k * x.rs.size() + r] = m != nullptr;
    }
    assert(std::ranges::count_if(x.rs, [&](const RowAt &y) { return y.day >> k & 1; }) == static_cast<ptrdiff_t>(b.keys.size()) && "库段整块: 当日的根与行表不符");
  };
  // 上一批收尾的件: 排头 (过链 / 篮子块) 进 seq, 分钟根各片进 pcs
  const auto finishing = [&] {
    pcs.clear();
    if (done.empty())
      return;
    seq.push_back({Job::kHeads});
    if (pk)
      seq.push_back({Job::kBaskets});
    for (size_t d = 0; d < done.size(); ++d)
      for (size_t c = 0; c < done[d].pieces(); ++c)
        pcs.push_back({Job::kPiece, d, c});
  };
  const auto run = [&] { pool_.tasks(static_cast<int>(seq.size()), [&](int i, int t) { exec(seq[static_cast<size_t>(i)], t); }); };
  const auto flush = [&] { // 上一批单独收尾 (其后没有整块可并)
    seq.clear();
    finishing();
    seq.insert(seq.end(), pcs.begin(), pcs.end());
    run();
    for (LibBlock &x : done)
      adopt(x);
    done = {};
  };
  for (size_t i0 = lib_days_; i0 < N;) {
    if (quit_.load(std::memory_order_relaxed))
      return false;
    if (i0 % kB != 0 || N - i0 < kB) { // 块界前 / 不足一块: 单日段
      if (!done.empty())
        flush();
      const size_t n = std::min({T, N - i0, kB - i0 % kB});
      LibBlock &x = blk[0];
      x.i0 = i0;
      pool_.tasks(static_cast<int>(n + 1), [&](int k, int t) {
        read_row(rd, dates[i0 - 1 + static_cast<size_t>(k)], works[static_cast<size_t>(t)]->dc, x.rws[static_cast<size_t>(k)]);
      });
      if (stale())
        return false;
      pool_.tasks(static_cast<int>(n), [&](int k, int t) { day(x, static_cast<size_t>(k), t, sb[static_cast<size_t>(k)]); });
      if (stale())
        return false;
      for (size_t k = 0; k < n; ++k)
        commit<kStock>(dates[i0 + k], sb[k], link_[kStock]);
      for (size_t k = 0; pk && k < n; ++k)
        commit<kBasket>(dates[i0 + k], x.bb[k], link_[kBasket]);
      lib_days_ = dates_.size();
      seal<kStock>();
      if (pk)
        seal<kBasket>();
      save_head();
      i0 += n;
      continue;
    }
    // 整块一批 g 块 (直写成块, 不经单日段): 读各块的日根行 → 各块备件 → 各日并行合成, 上一批的收尾件同趟
    const size_t g = std::min(G, (N - i0) / kB), D = g * kB;
    cur = std::span<LibBlock>(blk.data() + (done.data() == blk.data() ? G : 0), g);
    for (size_t b = 0; b < g; ++b)
      cur[b].i0 = i0 + b * kB;
    pool_.tasks(static_cast<int>(g * (kB + 1)), [&](int kk, int t) {
      const size_t b = static_cast<size_t>(kk) / (kB + 1), k = static_cast<size_t>(kk) % (kB + 1);
      read_row(rd, dates[cur[b].i0 - 1 + k], works[static_cast<size_t>(t)]->dc, cur[b].rws[k]);
    });
    if (stale())
      return false;
    pool_.tasks(static_cast<int>(g), [&](int b, int) { prepare(cur[static_cast<size_t>(b)]); });
    // 件序: 排头 = 下一批各日的预读 (读盘与本批合成重叠) + 上一批收尾的排头;
    //   分钟根各片 (等盘) 匀插在各日之间 ⇒ 核少 / 盘慢时等盘的件不扎堆, 写盘与合成重叠
    ahead0 = i0 + D, ahead1 = std::min(N, i0 + 2 * D);
    seq.clear();
    seq.push_back({Job::kAhead});
    finishing();
    for (size_t i = 0, c = 0; i < D; ++i) {
      seq.push_back({Job::kDay, i / kB, i % kB});
      for (; c < pcs.size() && c * D < (i + 1) * pcs.size(); ++c)
        seq.push_back(pcs[c]);
    }
    run();
    for (LibBlock &x : done)
      adopt(x);
    if (stale())
      return false;
    done = cur;
    i0 += D;
  }
  if (!done.empty())
    flush();
  return true;
}

bool PriceLib::fill(const fundamental::Catalog &cat, const std::vector<misc::Ymd> &tail, size_t F, size_t keep) {
  const size_t N = rows(kStock), T = tail.size(), L = lib_days_;
  assert(F <= T && keep <= T && dates_.size() == L + keep);
  std::vector<Link> z = link_[kStock];
  for (size_t i = L; i < L + keep; ++i) // 留着的日: 链照盘上的根重放
    rechain<kStock>(*store_, i, z);
  if (keep < T) {
    fundamental::Ids ids(fundamental::Ids::Cover::Part); // 资产轴前 N 条, 下标 = 全局 id
    for (size_t a = 0; a < N; ++a)
      ids.add(asset_axis().code(a));
    // 基本面段要算的日的日根: bar1d 行 [日 − keep][全局 id] (无行 → 收 0)
    std::vector<Candle> px(F > keep ? (F - keep) * N : 0);
    if (F > keep) {
      fundamental::Scratch xs;
      const auto f0 = tail.begin() + static_cast<std::ptrdiff_t>(keep), f1 = tail.begin() + static_cast<std::ptrdiff_t>(F);
      for (const fundamental::Shard &sh : cat.shards(kBar1d)) {
        if (sh.ym() < misc::ym_of(*f0) || sh.ym() > misc::ym_of(f1[-1]))
          continue;
        each_daily(xs, sh, ids, [&](uint32_t a, const Candle &c) {
          const auto it = std::lower_bound(f0, f1, c.date);
          if (it != f1 && *it == c.date)
            px[static_cast<size_t>(it - f0) * N + a] = c;
        });
      }
    }
    const size_t W = std::min(static_cast<size_t>(pool_.threads()), T - keep);
    std::vector<std::unique_ptr<TailWork>> works;
    for (size_t j = 0; j < W; ++j)
      works.push_back(std::make_unique<TailWork>());
    // 每批 W 日: 并行读源合成 → 串行过链落盘
    for (size_t k0 = keep; k0 < T; k0 += W) {
      if (quit_.load(std::memory_order_relaxed))
        return false;
      const size_t n = std::min(W, T - k0);
      pool_.tasks(static_cast<int>(n), [&](int j, int) {
        const size_t k = k0 + static_cast<size_t>(j);
        TailWork &w = *works[static_cast<size_t>(j)];
        if (k < F) {
          w.bd.load(cat, ids, w.xs, tail[k]);
          w.b.put_stocks(FundDay{tail[k], std::span<const Candle>(px.data() + (k - keep) * N, N), w.bd});
        } else {
          archived_day(tail[k], N, w.spx, w.sbars);
          w.b.put_stocks(SinaDay{tail[k], w.spx, w.sbars});
        }
      });
      for (size_t j = 0; j < n; ++j) {
        commit<kStock>(tail[k0 + j], works[j]->b, z);
        publish(1);
      }
    }
    fund_days_ = F;
    save_head();
  }
  return true;
}

bool PriceLib::refold(const pool::Picks &pk) {
  const BasketTable &bt = basket_table();
  const size_t NB = bt.size();
  assert(bdays_ <= lib_days_ && bkeys_.size() == rows(kBasket));
  // 新下标 → 旧下标 (身份对得上); 对不上的 (fresh) 合成
  std::vector<std::pair<uint64_t, uint32_t>> was;
  for (size_t b = 0; b < bkeys_.size(); ++b)
    was.emplace_back(bkeys_[b], static_cast<uint32_t>(b));
  std::ranges::sort(was);
  assert(std::ranges::adjacent_find(was, {}, &std::pair<uint64_t, uint32_t>::first) == was.end() && "篮子身份重复");
  std::vector<uint32_t> from(NB, Ref::kNone);
  std::vector<uint8_t> fresh(NB, 1);
  for (size_t b = 0; b < NB; ++b)
    if (const auto it = std::ranges::lower_bound(was, bt.key(b), {}, &std::pair<uint64_t, uint32_t>::first); it != was.end() && it->first == bt.key(b))
      from[b] = it->second, fresh[b] = 0;
  // 段 = 篮子侧现有各段 (中断前已换上的只重放链)
  std::vector<BasketSeg> outs;
  for (const PriceStore::Part &p : store_->side[kBasket])
    outs.push_back({p.day, p.seg->days(), p.seg, p.seg->tag() == bt.hash(), p.day < sealed_[kBasket] * kB});
  std::vector<Link> z(NB); // fresh 的链
  if (!basket_pass(pk, fresh, from, nullptr, outs, [&](size_t i, DayBuild *b) { b ? chain<kBasket>(*b, z) : rechain<kBasket>(*store_, i, z); }))
    return false;
  std::vector<Link> l(NB); // 搬来的照旧, fresh 的接 z
  for (size_t b = 0; b < NB; ++b)
    l[b] = fresh[b] ? z[b] : link_[kBasket][from[b]];
  link_[kBasket] = std::move(l), bkeys_ = bt.keys(), table_ = bt.hash();
  save_head();
  return true;
}

bool PriceLib::fold(const pool::Picks &pk) {
  const size_t D = dates_.size(), L = lib_days_, NB = rows(kBasket);
  assert(bdays_ >= 1 && bdays_ <= D && table_ == basket_table().hash());
  Members tm; // 补段的成员: 库末日之后冻结, 逐日过 drift (漂移比 = 个股侧当日的 收 / 前收; 无日根 1)
  members(pk, cal_->next(dates_[L - 1]), tm, true);
  std::vector<float> rel(rows(kStock));
  std::vector<Link> z = link_[kBasket]; // 补段的链 (库段的链落在 link_)
  for (size_t i = L; i < bdays_; ++i) { // 留着的补段日: 链 / 成员照盘上的根重放
    rechain<kBasket>(*store_, i, z);
    drift_day(*store_, i, dates_[i], cal_->next(dates_[i]), tm, rel);
  }
  // 段 (同 lib_pass): 库段整块 (起于块界且块在库段内) 直写成块, 其余单日段
  std::vector<BasketSeg> outs;
  for (size_t i = bdays_; i < D;) {
    const bool block = i % kB == 0 && i + kB <= L;
    outs.push_back({i, block ? kB : 1, nullptr, false, block});
    i += block ? kB : 1;
  }
  if (!basket_pass(pk, {}, {}, &tm, outs, [&](size_t i, DayBuild *b) {
        chain<kBasket>(*b, i < L ? link_[kBasket] : z);
        if (i + 1 == L)
          z = link_[kBasket];
      }))
    return false;
  const std::vector<Link> &e = D > L ? z : link_[kBasket];
  level_.resize(NB);
  for (size_t b = 0; b < NB; ++b)
    level_[b] = e[b].f > 0 ? e[b].f * e[b].ref : kBase;
  mem_ = std::move(tm);
  return true;
}

bool PriceLib::basket_pass(const pool::Picks &pk, std::span<const uint8_t> only, std::span<const uint32_t> from, Members *tm,
                           const std::vector<BasketSeg> &outs, const std::function<void(size_t, DayBuild *)> &chain) {
  const BasketTable &bt = basket_table();
  const uint64_t tag = bt.hash();
  const size_t NB = bt.size(), L = lib_days_, T = static_cast<size_t>(pool_.threads());
  const size_t NF = only.empty() ? NB : static_cast<size_t>(std::ranges::count(only, uint8_t{1})); // 要合成的篮子数
  const auto fresh = [&](size_t x) { return only.empty() || only[x] != 0; };
  std::vector<uint32_t> keys(NB); // 段的行 = 全部篮子
  std::iota(keys.begin(), keys.end(), 0u);
  std::vector<std::unique_ptr<Lane>> lanes; // [线程]
  for (size_t t = 0; NF > 0 && t < T; ++t)
    lanes.push_back(std::make_unique<Lane>(NB));
  std::vector<float> rel(tm ? rows(kStock) : 0);
  // 一批 = 接连的段 [q0, q1) = 日 [i0, i1): 至少一段, 日数够分给全部线程 (同 lib_pass); 两批的件至多占此刻可用内存的一半
  struct Batch {
    size_t q0, q1, i0, i1;
  };
  const size_t want = [&] {
    const MemoryUsage mu = memory_usage();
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
  if (plan.empty())
    return true;
  std::array<std::vector<Members>, 2> mem; // [批号 % 2][批内日] 成员表 (两批轮用)
  std::array<std::vector<DayBuild>, 2> bs; // [批号 % 2][批内日] 合成的件
  for (size_t p = 0; p < 2; ++p)
    mem[p].resize(widest), bs[p].resize(widest);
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
  // 批 k 要合成的各日 f(日) (留着的段不合成)
  const auto each_day = [&](size_t k, auto &&f) {
    for (size_t q = plan[k].q0; q < plan[k].q1; ++q)
      for (size_t i = outs[q].day; !outs[q].keep && i < outs[q].day + outs[q].n; ++i)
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
    std::vector<Members> &ms = mem[jb.k % 2];
    std::vector<DayBuild> &bb = bs[jb.k % 2];
    switch (jb.kind) {
    case Job::kMem: // 库段日 = 选股表 (只收要合成的篮子); 补段日 = 冻结成员按日序过 drift; 首日只定成员, 无根
      for (size_t i = jb.a; i < jb.z; ++i) {
        Members &m = ms[i - b.i0];
        if (i >= L) {
          assert(tm && "补段日须给冻结成员");
          m = *tm;
          drift_day(*store_, i, dates_[i], cal_->next(dates_[i]), *tm, rel);
        } else if (i > 0) {
          members(pk, dates_[i], m, true, only);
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
    case Job::kPut: { // 要合成的篮子取件, 其余搬旧段的 from 行 (旧段整段先发出读)
      const BasketSeg &s = outs[jb.a];
      const Seg *sg = s.old.get();
      const size_t o = s.day - b.i0;
      std::vector<const RowAt *> old(NB, nullptr);
      if (sg) {
        sg->will();
        for (size_t x = 0; x < NB; ++x)
          old[x] = fresh(x) ? nullptr : sg->row(from[x]);
      }
      const std::filesystem::path f = disk::path(s.block ? kBlockFile[kBasket] : kDayFile[kBasket], at_day(lib_, dates_[s.day]));
      write_seg(
          f, tag, s.n, keys,
          [&](size_t x, size_t j) -> const DayRec * { return fresh(x) ? bb[o + j].rec(static_cast<uint32_t>(x)) : old[x] && (old[x]->day >> j & 1) ? &sg->day(*old[x], j)
                                                                                                                                                   : nullptr; },
          [&](size_t x, size_t j) -> const Packed * { return fresh(x) ? bb[o + j].min(static_cast<uint32_t>(x)) : old[x] ? sg->min(*old[x], j)
                                                                                                                         : nullptr; });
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
    Lane &w = *lanes[static_cast<size_t>(t)];
    const auto [sg, d] = store_->at(kStock, i);
    w.run(ms[i - b.i0], SegDay{dates_[i], *sg, d});
    y.put_baskets(w.day);
  };
  // 批 k 落成的段按段序换上: 旧段原位换掉; 新段接到篮子侧末尾 (单日段满块即并), 落头
  const auto adopt = [&](size_t k) {
    std::vector<PriceStore::Part> &ps = store_->side[kBasket];
    bool grew = false;
    for (size_t q = plan[k].q0; q < plan[k].q1; ++q) {
      const BasketSeg &s = outs[q];
      if (s.keep)
        continue;
      std::shared_ptr<const Seg> sg = std::move(made[q - plan[k].q0]);
      if (s.old) {
        const auto it = std::ranges::lower_bound(ps, s.day, {}, &PriceStore::Part::day);
        assert(it != ps.end() && it->day == s.day && it->seg == s.old);
        it->seg = std::move(sg);
        continue;
      }
      assert(s.day == bdays_ && (!s.block || s.day == sealed_[kBasket] * kB));
      ps.push_back({s.day, std::move(sg)});
      bdays_ += s.n, sealed_[kBasket] += s.block ? 1 : 0, grew = true;
      if (!s.block)
        seal<kBasket>();
    }
    if (grew)
      save_head();
  };
  // 批 k 按日序过链 (留着的段照盘上的根)
  const auto settle = [&](size_t k) {
    for (size_t q = plan[k].q0; q < plan[k].q1; ++q) {
      const BasketSeg &s = outs[q];
      for (size_t i = s.day; i < s.day + s.n; ++i)
        chain(i, s.keep ? nullptr : &bs[k % 2][i - plan[k].i0]);
      if (s.keep)
        publish(s.n);
    }
  };
  const auto run = [&] {
    pool_.tasks(static_cast<int>(seq.size()), [&](int j, int t) { exec(seq[static_cast<size_t>(j)], t); });
    seq.clear();
  };
  // 第 k 趟 = 本批的成员行预读 + 下一批的成员 + 上一批各段的落盘 + 本批各日的合成 (读盘的件排头, 同 lib_pass);
  //   趟后换上上一批的段, 本批按日序过链
  if (NF > 0)
    mems(0);
  run();
  for (size_t k = 0; k <= plan.size(); ++k) {
    if (quit_.load(std::memory_order_relaxed))
      return false;
    if (NF > 0 && k < plan.size())
      wills(k);
    if (NF > 0 && k + 1 < plan.size())
      mems(k + 1);
    if (k > 0) {
      made.assign(plan[k - 1].q1 - plan[k - 1].q0, nullptr);
      for (size_t q = plan[k - 1].q0; q < plan[k - 1].q1; ++q)
        if (!outs[q].keep)
          seq.push_back({Job::kPut, k - 1, q, 0});
    }
    if (NF > 0 && k < plan.size())
      each_day(k, [&](size_t i) { seq.push_back({Job::kDay, k, i, 0}); });
    run();
    if (k > 0)
      adopt(k - 1);
    if (k < plan.size())
      settle(k);
  }
  return true;
}

bool PriceLib::run(PriceRequest &req) {
  assert(std::ranges::count(req.wants, false, &Want::minute) <= static_cast<ptrdiff_t>(kKeep) &&
         std::ranges::count(req.wants, true, &Want::minute) <= static_cast<ptrdiff_t>(kKeepMinutes) && "请求超出留存");
  assert(std::ranges::all_of(req.wants, [](const Want &w) { return w.ref.side < kMarkets; }) && "账户 / 外盘一侧整条随发布");
  const pool::AllBar ab = pool::all_bar("行情历史由 all.bar 特征库合成");
  const auto to = [&](Step s) { doing.store(s, std::memory_order_relaxed); };
  if (!ab.lack.empty()) {
    to(Step::Idle);
    if (!result || result->lack != ab.lack)
      put(std::make_shared<PriceView>(PriceView{.lack = ab.lack}));
    return true;
  }
  to(Step::Sync);
  if (!sync(ab.lib, ab.dates, req.mark))
    return false;
  if (!(built_ == at_)) {
    to(Step::Rebuild);
    rebuild();
  }
  if (!account_ || ledger_ != req.ledger || !(spot_ == req.spot) || !(fee_ == req.fee)) {
    to(Step::Replay);
    replay(req.ledger, req.spot, req.fee);
  }
  if (!foreign_ || fsrc_ != req.foreign) {
    to(Step::Project);
    reproject(req.foreign);
  }
  to(Step::Read);
  begin(Phase::Running, req.wants.size());
  for (const Want &w : req.wants) {
    if (cancel_.load(std::memory_order_relaxed))
      return false;
    const auto read = [&] {
      auto s = std::make_shared<Series>();
      return series(w.ref, w.minute, *s) ? s : nullptr;
    };
    if (w.minute)
      minute_.get(w.ref, read, kKeepMinutes);
    else if (w.ref.side == kStock)
      daily_.get(w.ref.key, read, kKeep);
    publish(1);
  }
  to(Step::Idle);
  // 发布 = 本戳留着的全部 (不只本次要的: 切页不闪), 键升序; 连分钟的盖过不连的
  using Item = std::pair<uint32_t, std::shared_ptr<const Series>>;
  std::vector<Item> ks, bm;
  minute_.each([&](const Ref &r, const std::shared_ptr<const Series> &s) { (r.side == kStock ? ks : bm).emplace_back(r.key, s); });
  daily_.each([&](uint32_t k, const std::shared_ptr<const Series> &s) { ks.emplace_back(k, s); });
  std::ranges::stable_sort(ks, {}, &Item::first);
  ks.erase(std::ranges::unique(ks, {}, &Item::first).begin(), ks.end());
  auto v = std::make_shared<PriceView>();
  v->stamp = at_;
  v->dates = spine_;
  v->tails = tails_, v->census = census_, v->equity = equity_;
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
  const PriceView *o = result && result->lack.empty() && result->stamp == at_ ? result.get() : nullptr;
  const bool same_stocks = o && o->tape[kStock]->keys == st->keys && o->tape[kStock]->list == st->list;
  const bool same_baskets = o && o->tape[kBasket]->list == bt->list;
  v->tape[kStock] = same_stocks ? o->tape[kStock] : std::move(st);
  v->tape[kBasket] = same_baskets ? o->tape[kBasket] : std::move(bt);
  v->tape[kAccount] = account_;
  v->tape[kForeign] = foreign_;
  v->clock = fclock_;
  if (o && same_stocks && same_baskets && o->tape[kAccount] == account_ && o->tape[kForeign] == foreign_ && o->clock == fclock_ && o->tails == tails_ &&
      o->census == census_)
    return true;
  put(std::move(v));
  return true;
}

void PriceLib::put(std::shared_ptr<const PriceView> v) {
  std::lock_guard<std::mutex> lock(mutex);
  result = std::move(v);
  Progress::publish();
}

void PriceLib::rebuild() {
  built_ = at_;
  daily_.clear(), minute_.clear();
  account_ = foreign_ = nullptr;
  spine_ = std::make_shared<const std::vector<misc::Ymd>>(dates_);
  // 个股日脊末段: 自末段往前, 各只取够 kTailDays 个有根日
  const size_t N = rows(kStock);
  std::vector<std::array<Candle, kTailDays>> c(N);
  std::vector<uint8_t> n(N, 0);
  for (auto p = store_->side[kStock].rbegin(); p != store_->side[kStock].rend(); ++p) {
    const Seg &sg = *p->seg;
    for (const RowAt &r : sg.rows())
      for (uint64_t m = r.day; m && n[r.key] < kTailDays;) {
        const size_t j = static_cast<size_t>(63 - std::countl_zero(m));
        c[r.key][n[r.key]++] = candle_of<kStock>(sg.day(r, j), dates_[p->day + j]);
        m &= ~(uint64_t{1} << j);
      }
  }
  auto t = std::make_shared<Tails>();
  for (uint32_t id = 0; id < N; ++id) {
    if (!n[id])
      continue;
    t->ids.push_back(id);
    for (size_t k = n[id]; k-- > 0;)
      t->daily.v.push_back(c[id][k]);
    t->daily.off.push_back(static_cast<uint32_t>(t->daily.v.size()));
  }
  tails_ = std::move(t);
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

bool PriceLib::series(Ref ref, bool minute, Series &out, size_t from) const {
  assert(ref.ok() && ref.side < kMarkets);
  if (ref.key >= rows(ref.side))
    return false;
  out.minute = minute;
  each_side([&]<Side S>() {
    if (S != ref.side)
      return;
    std::vector<const PriceStore::Part *> on; // 有该行的段 (先一并发出读)
    std::vector<const RowAt *> at;
    for (const PriceStore::Part &p : store_->side[S])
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

void PriceLib::replay(uint64_t ledger, const account::Spot &spot, const Fee &fee) {
  ledger_ = ledger, spot_ = spot, fee_ = fee;
  Account::Replay r = Account::replay(live::flows::load(), dates_, spot, fee, [&](uint32_t id, size_t from, Series &s) { return series({kStock, id}, true, s, from); });
  auto t = std::make_shared<Tape>();
  t->keys = {0};
  t->list = {std::move(r.se)};
  equity_ = r.eq;
  account_ = std::move(t);
}

void PriceLib::reproject(const std::shared_ptr<const ForeignView> &fv) {
  fsrc_ = fv;
  std::set<misc::Ymd> archived; // 往日归档的日
  for (const disk::Key &k : disk::list(disk::ForeignDay))
    archived.insert(k.date);
  const misc::Ymd fixed = fv ? fv->days.front().date : 0;    // 近日窗之前的原始根不再变 (无窗 = 都不认作不变)
  misc::Ymd head = archived.empty() ? 0 : *archived.begin(); // 首个有原始根的日
  if (fv)
    for (const RawDay &r : fv->days)
      if (std::ranges::any_of(r.s, [](const auto &s) { return s != nullptr; })) {
        head = head ? std::min(head, r.date) : r.date;
        break;
      }
  std::map<misc::Ymd, RawDay> read; // 本趟读过的归档 (日升序用, 只留末几份)
  const RawOf raw = [&](misc::Ymd d) -> const RawDay * {
    if (fv && d >= fixed)
      return fv->day(d);
    if (!archived.contains(d))
      return nullptr;
    auto it = read.find(d);
    if (it == read.end()) {
      std::vector<RawDay> got = foreign_read(disk::read(disk::ForeignDay, {.date = d}));
      assert(got.size() == 1 && got[0].date == d && "外盘归档: 头与文件名不符");
      it = read.emplace(d, std::move(got[0])).first;
      while (read.size() > 4)
        read.erase(read.begin());
    }
    return &it->second;
  };
  // 投影自首个有原始根的日起 (之前的日无价; 首日的前一交易日取日脊上的)
  const auto at = head ? std::ranges::lower_bound(dates_, head) : dates_.end();
  const size_t i0 = std::max<size_t>(static_cast<size_t>(at - dates_.begin()), 1);
  const std::vector<misc::Ymd> span = i0 < dates_.size() ? std::vector<misc::Ymd>(dates_.begin() + static_cast<ptrdiff_t>(i0), dates_.end()) : std::vector<misc::Ymd>{};
  foreign_ = foreign_tape(span, i0 < dates_.size() ? dates_[i0 - 1] : 0, raw, fixed, fcache_);
  fclock_ = foreign_clock(head, fv ? fv->days.back().date : misc::today_ymd(), raw, fixed, fnights_);
}

} // namespace GUI::Quote
