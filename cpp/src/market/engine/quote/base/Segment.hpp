// 价格库的落盘段: 个股 / 篮子两类 (market/engine/quote/price/PriceLib.hpp) 与外盘全史 (market/engine/quote/base/Foreign.hpp ForeignStore) 同一套 (只供两处的 .cpp)
//   段 = SegHead + RowAt [rows] + DayRec [recs] + Slot [Σ 各行有日根的日数 × 该行一日的槽数] [+ 附件 + 附件字节数 (u64)]
//     行 = 键 (个股 = 全局 id / 篮子 = 篮子下标 / 外盘 = 品种表下标) 升序; 一行的日根 / 分钟根同自 at 起按日序连续, 分钟根与日根同位 (有日根缺分钟根的占一格空根)
//     段形 Shape = 各行一日的槽数 (个股 / 篮子 = A股轴 kSlots ⇄ 外盘 = 品种所挂轴的槽数) + 有无附件 (外盘 = 各品种各自然日的 24h 收盘序列)
//   写: lib/base/file/TmpFile.hpp 上顺序写, 原子换上 (没 done 即弃; 进程被杀 / 掉电只见旧件或新件)
//   完整: 映射时核头 + 行表 + 附件字节数与件长 (在而不完整 = 坏件, 持有方按布局表处置: 段所在单元整个重建)
//   读: 只读映射 (各份全史的分钟视图随 shared_ptr 共持; 文件被删 / 换掉后映射照旧可读)
#pragma once

#include "lib/base/file/TmpFile.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/disk/Stripes.hpp"
#include "market/engine/quote/base/Quote.hpp" // Slot / Scale / DayFlow / find_key

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <memory>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

namespace market::quote::segment {

inline constexpr uint64_t kSegMagic = 0x5452415052504B53ULL; // "SKPRPART"
inline constexpr size_t kMaxDays = disk::kStripe;
static_assert(kMaxDays == 64);

// 一行一日的日根 (只存有日根的): 存价口径 (个股 = 原价, 篮子 = 比, 外盘 = 报价), ref = 前收 (篮子 = 1); k = 当日分钟紧凑根的价基 / 步长
struct DayRec {
  double f; // 因子 (过链后; 外盘 1)
  float open, high, low, close, ref, amount;
  DayFlow flow;
  Scale k;

  static DayRec of(const Cell &c, float ref, DayFlow flow, Scale scale, double factor) {
    return {factor, c.open, c.high, c.low, c.close, ref, static_cast<float>(c.amount), flow, scale};
  }
  // 个股的因子作用于复权列, 篮子的因子作用于报价, 外盘恒为 1。
  void append(Series &s, Kind kind, base::Ymd date, const Slot *bars, bool minutes, AxisId axis = AxisId::A) const {
    assert(kind != kAccount && (kind == kForeign || axis == AxisId::A));
    const double a = kind == kBasket ? f : 1.0;
    const Cell c{open, high, low, close, amount};
    s.daily.push_back({a == 1 ? c : scaled(c, a), date, static_cast<float>(ref * a), flow});
    if (kind == kStock)
      s.adj.push_back(f);
    if (minutes)
      s.mins.push_back({bars, k, a, axis});
  }
};
// 一行一日, 两列同位. 写段期间由调用方持有.
struct Entry {
  const DayRec *day = nullptr;
  const Slot *min = nullptr;
};
// tag = 篮子类所依的篮子表指纹 (个股 / 外盘 0)
struct SegHead {
  uint64_t magic, tag;
  uint32_t days, rows;
  uint64_t recs;
};
// 段里的一行: 日根 / 分钟根的位图 (位 j = 段内第 j 日; 分钟根 ⊂ 日根), 日根自 at 起按日序连续
struct RowAt {
  uint32_t key, at;
  uint64_t day, min;
};

// 段形: 行一日的槽数 (fixed > 0 = 各行同; 否则按键 of(key)) + 段尾有无附件
struct Shape {
  int fixed = 0;
  int (*of)(uint32_t key) = nullptr;
  bool extra = false;
  int width(uint32_t key) const { return fixed > 0 ? fixed : of(key); }
};
inline constexpr Shape kShapeA{kSlots, nullptr, false}; // 个股 / 篮子

inline uint64_t below(size_t j) { return (uint64_t{1} << j) - 1; }
// 行 r 段内第 j 日 (须有日根) 的日根格
inline size_t slot(const RowAt &r, size_t j) { return r.at + static_cast<size_t>(std::popcount(r.day & below(j))); }
// m 的各位 j 升序: f(j)
template <class F>
void bits(uint64_t m, F &&f) {
  for (; m; m &= m - 1)
    f(static_cast<size_t>(std::countr_zero(m)));
}
// 空根 (占位的格; 各轴同一份, 取前该轴槽数个)
inline const Slot *void_slots() {
  static const std::array<Slot, kMaxSlots> v = [] {
    std::array<Slot, kMaxSlots> x;
    x.fill({0, 0, 0, kNoBar, 0, 0});
    return x;
  }();
  return v.data();
}
// 段核 (头 + 行表 + 日根 + 分钟根) 的字节数: slots = 分钟根的槽总数
inline size_t core_bytes(const SegHead &h, uint64_t slots) { return sizeof(SegHead) + h.rows * sizeof(RowAt) + h.recs * sizeof(DayRec) + slots * sizeof(Slot); }
// A股段形的段长 (个股 / 篮子: 每格 kSlots 槽, 无附件)
inline size_t seg_bytes(const SegHead &h) { return core_bytes(h, h.recs * kSlots); }
static_assert(sizeof(Packed) == kSlots * sizeof(Slot), "A股轴一日的紧凑根 = kSlots 槽 (段里逐槽连续)");
// 一段的只读映射
class Seg {
  Seg() = default;
  bool map(const std::filesystem::path &p, Shape sh) {
    shape_ = sh;
    const int fd = ::open(p.c_str(), O_RDONLY);
    if (fd < 0)
      return false;
    struct stat sb{};
    [[maybe_unused]] const int st = ::fstat(fd, &sb);
    assert(st == 0);
    n_ = static_cast<size_t>(sb.st_size);
    if (n_ < sizeof(SegHead)) {
      ::close(fd);
      return false;
    }
    void *m = ::mmap(nullptr, n_, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    assert(m != MAP_FAILED && "price/: 段映射失败");
    ::madvise(m, n_, MADV_RANDOM);
    base_ = static_cast<const std::byte *>(m);
    return bind(sh);
  }
  bool bind(Shape sh) {
    h_ = reinterpret_cast<const SegHead *>(base_);
    if (h_->magic != kSegMagic || !h_->days || h_->days > kMaxDays || h_->recs > uint64_t{h_->rows} * h_->days || core_bytes(*h_, 0) > n_)
      return false;
    rows_ = {reinterpret_cast<const RowAt *>(h_ + 1), h_->rows};
    recs_ = reinterpret_cast<const DayRec *>(rows_.data() + rows_.size());
    mins_ = reinterpret_cast<const Slot *>(recs_ + h_->recs);
    // 定宽行的分钟偏移就是日根偏移乘行宽, 只有混轴段需要前缀表.
    if (!sh.fixed)
      mo_.resize(rows_.size() + 1);
    [[maybe_unused]] const uint64_t mask = h_->days == kMaxDays ? UINT64_MAX : below(h_->days);
    [[maybe_unused]] size_t records = 0;
    for (size_t i = 0; i < rows_.size(); ++i) {
      const RowAt &r = rows_[i];
      assert((!i || rows_[i - 1].key < r.key) && r.at == records);
      assert(r.day && !(r.day & ~mask) && !(r.min & ~r.day));
      const size_t n = static_cast<size_t>(std::popcount(r.day));
      records += n;
      if (!sh.fixed)
        mo_[i + 1] = mo_[i] + n * width(r);
    }
    assert(records == h_->recs);
    const size_t core = core_bytes(*h_, sh.fixed ? h_->recs * static_cast<size_t>(sh.fixed) : mo_.back());
    if (!sh.extra)
      return n_ == core;
    if (n_ < core + sizeof(uint64_t))
      return false;
    uint64_t extra;
    std::memcpy(&extra, base_ + n_ - sizeof(extra), sizeof(extra));
    if (extra != n_ - core - sizeof(extra))
      return false;
    extra_ = {base_ + core, static_cast<size_t>(extra)};
    return true;
  }

public:
  static std::shared_ptr<const Seg> open(const std::filesystem::path &p, size_t days, Shape sh) {
    auto s = std::shared_ptr<Seg>(new Seg);
    return s->map(p, sh) && s->days() == days ? s : nullptr;
  }
  explicit Seg(const std::filesystem::path &p, Shape sh = kShapeA) {
    [[maybe_unused]] const bool ok = map(p, sh);
    assert(ok && "新写的行情段损坏");
  }
  Seg(std::shared_ptr<const std::byte> data, size_t bytes) : owner_(std::move(data)), base_(owner_.get()), n_(bytes), shape_(kShapeA) {
    assert(n_ >= sizeof(SegHead));
    [[maybe_unused]] const bool ok = bind(shape_);
    assert(ok);
  }
  Seg(const Seg &) = delete;
  Seg &operator=(const Seg &) = delete;
  ~Seg() {
    if (base_ && !owner_)
      ::munmap(const_cast<std::byte *>(base_), n_);
  }

  size_t days() const { return h_->days; }
  uint64_t tag() const { return h_->tag; }
  std::span<const RowAt> rows() const { return rows_; }
  const RowAt *row(uint32_t key) const {
    if (key < rows_.size() && rows_[key].key == key)
      return &rows_[key];
    const size_t r = find_key(rows_, key, &RowAt::key);
    return r < rows_.size() ? &rows_[r] : nullptr;
  }
  // 行 r (本段行表里的) 段内第 j 日 (须有日根) 的日根 / 分钟根 (行宽个槽; 无 → nullptr)
  const DayRec &day(const RowAt &r, size_t j) const {
    assert(r.day >> j & 1);
    return recs_[slot(r, j)];
  }
  const Slot *min(const RowAt &r, size_t j) const {
    if (!(r.min >> j & 1))
      return nullptr;
    return mins_ + offset(r) + static_cast<size_t>(std::popcount(r.day & below(j))) * width(r);
  }
  Entry entry(const RowAt *r, size_t j) const {
    return r && (r->day >> j & 1) ? Entry{&day(*r, j), min(*r, j)} : Entry{};
  }
  // 一行从首个命中日读到段尾: 日位图只定位一次, 两列顺推。
  template <class F>
  void each(const RowAt &r, uint64_t mask, F &&f) const {
    assert(mask && mask == (r.day & ~below(static_cast<size_t>(std::countr_zero(mask)))));
    const size_t skip = static_cast<size_t>(std::popcount(r.day ^ mask)), w = width(r);
    const DayRec *d = recs_ + r.at + skip;
    const Slot *m = mins_ + offset(r) + skip * w;
    bits(mask, [&](size_t j) {
      f(j, *d++, r.min >> j & 1 ? m : nullptr);
      m += w;
    });
  }
  std::span<const std::byte> extra() const { return extra_; } // 附件 (段形无附件 = 空)
  // 按需读一行全史
  void will(const RowAt &r) const {
    const size_t n = static_cast<size_t>(std::popcount(r.day));
    advise(recs_ + r.at, n * sizeof(DayRec));
    if (r.min)
      advise(mins_ + offset(r), n * width(r) * sizeof(Slot));
  }
  // 常驻表横扫全行: 日根连续预读, 分钟只取段尾 n 日 (停牌跨出窗口的按需读)。
  void will_resident(size_t n) const {
    if (n >= days())
      return will();
    advise(recs_, h_->recs * sizeof(DayRec));
    if (!n)
      return;
    const uint64_t skip = below(days() - n);
    for (const RowAt &r : rows_)
      if (r.min & ~skip) {
        const size_t start = static_cast<size_t>(std::popcount(r.day & skip));
        const size_t count = static_cast<size_t>(std::popcount(r.day & ~skip));
        advise(mins_ + offset(r) + start * width(r), count * width(r) * sizeof(Slot));
      }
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
  size_t width(const RowAt &r) const { return static_cast<size_t>(shape_.width(r.key)); }
  size_t offset(const RowAt &r) const {
    return shape_.fixed ? r.at * static_cast<size_t>(shape_.fixed) : mo_[static_cast<size_t>(&r - rows_.data())];
  }
  // 行 [r0, r1) 的日根 / 分钟根 (段内各自连续)
  void will_rows(size_t r0, size_t r1) const {
    if (r0 == r1)
      return;
    const size_t a = rows_[r0].at, z = rows_[r1 - 1].at + static_cast<size_t>(std::popcount(rows_[r1 - 1].day));
    advise(recs_ + a, (z - a) * sizeof(DayRec));
    const size_t m0 = offset(rows_[r0]), m1 = shape_.fixed ? z * static_cast<size_t>(shape_.fixed) : mo_[r1];
    advise(mins_ + m0, (m1 - m0) * sizeof(Slot));
  }
  static void advise(const void *p, size_t n) {
    if (!n)
      return;
    static const uintptr_t pg = static_cast<uintptr_t>(::sysconf(_SC_PAGESIZE));
    const uintptr_t a = reinterpret_cast<uintptr_t>(p) / pg * pg;
    // WILLNEED 单次预读有窗口上限, 大段按页对齐分片 (同 base::file_readahead)。
    constexpr uintptr_t chunk = 128u << 10;
    const uintptr_t end = reinterpret_cast<uintptr_t>(p) + n;
    for (uintptr_t at = a; at < end; at += chunk)
      ::madvise(reinterpret_cast<void *>(at), std::min(chunk, end - at), MADV_WILLNEED);
  }
  std::shared_ptr<const std::byte> owner_;
  const std::byte *base_ = nullptr;
  size_t n_ = 0;
  const SegHead *h_ = nullptr;
  std::span<const RowAt> rows_;
  const DayRec *recs_ = nullptr;
  const Slot *mins_ = nullptr;
  Shape shape_;
  std::vector<size_t> mo_; // 混轴段 [行] 分钟根的起槽
  std::span<const std::byte> extra_;
};

template <class Get>
void put_seg(base::TmpFile &o, uint64_t tag, size_t n, std::span<const uint32_t> keys, const Shape &sh, Get &&get, std::span<const std::byte> extra = {}) {
  assert(n >= 1 && n <= kMaxDays && (sh.extra || extra.empty()));
  std::vector<RowAt> rows;
  std::vector<Entry> entries;
  rows.reserve(keys.size());
  entries.reserve(keys.size() * n);
  for (size_t q = 0; q < keys.size(); ++q) {
    RowAt x{keys[q], static_cast<uint32_t>(entries.size()), 0, 0};
    for (size_t j = 0; j < n; ++j)
      if (const Entry e = get(q, j); e.day) {
        entries.push_back(e);
        x.day |= uint64_t{1} << j;
        if (e.min)
          x.min |= uint64_t{1} << j;
      }
    if (x.day)
      rows.push_back(x);
  }
  o.put(SegHead{kSegMagic, tag, static_cast<uint32_t>(n), static_cast<uint32_t>(rows.size()), entries.size()});
  if (!rows.empty())
    o.put(rows.data(), rows.size() * sizeof(RowAt));
  for (const Entry &e : entries)
    o.put(*e.day);
  for (const RowAt &r : rows) {
    const size_t bytes = static_cast<size_t>(sh.width(r.key)) * sizeof(Slot);
    for (const Entry &e : std::span(entries).subspan(r.at, static_cast<size_t>(std::popcount(r.day))))
      o.put(e.min ? e.min : void_slots(), bytes);
  }
  if (sh.extra) {
    o.put(extra.data(), extra.size());
    o.put(static_cast<uint64_t>(extra.size()));
  }
}

template <class Get>
void write_seg(const std::filesystem::path &p, uint64_t tag, size_t n, std::span<const uint32_t> keys, const Shape &sh, Get &&get, std::span<const std::byte> extra = {}) {
  base::TmpFile o(p);
  put_seg(o, tag, n, keys, sh, std::forward<Get>(get), extra);
  o.done();
}

struct Part {
  size_t day; // 段首在本库日轴的下标
  std::shared_ptr<const Seg> seg;

  // 一行命中的日根顺推, 分钟只接从 first 起的后缀。每个有分钟的段只持一次。
  template <class Date>
  void append(Series &s, Kind kind, const RowAt &r, uint64_t mask, size_t first, Date date, AxisId axis = AxisId::A) const {
    bool used = false;
    seg->each(r, mask, [&](size_t j, const DayRec &x, const Slot *m) {
      const bool minutes = s.daily.size() >= first;
      x.append(s, kind, date(day + j), m, minutes, axis);
      used |= minutes && m;
    });
    if (used)
      s.hold.push_back(seg);
  }
};

// 各库只给日轴、段形和落头动作. 头是唯一提交点: 先写块, 再落头, 最后撤单日段.
struct Files {
  disk::Node block, day;
  Shape shape = kShapeA;

  template <class Date>
  bool open(std::vector<Part> &parts, disk::Key key, size_t days, size_t sealed, Date date) const {
    parts.clear();
    std::array<std::vector<base::Ymd>, 2> grouped;
    disk::stripes(days, sealed, [&](size_t i, size_t n) { grouped[n == 1].push_back(date(i)); });
    size_t i = 0;
    for (const bool full : {true, false}) {
      const auto file = full ? block : day;
      const size_t n = full ? kMaxDays : 1;
      const auto &dates = grouped[!full];
      for (const auto &k : disk::list(file, key))
        if (!std::ranges::binary_search(dates, k.date))
          disk::remove(file, k);
      for (const auto d : dates) {
        key.date = d;
        const auto path = disk::path(file, key);
        auto seg = Seg::open(path, n, shape);
        if (!seg) {
          if (std::filesystem::exists(path))
            disk::bad(file, key, "段不完整");
          return false;
        }
        parts.push_back({i, std::move(seg)});
        i += n;
      }
      key.date = 0;
    }
    return true;
  }

  template <class Date, class Save>
  void seal(std::vector<Part> &parts, disk::Key key, size_t at, Date date, Save save, std::span<const std::byte> extra = {}) const {
    const size_t first = at * kMaxDays;
    assert(at + kMaxDays <= parts.size());
    const auto ds = std::span(parts).subspan(at, kMaxDays);
    const uint64_t tag = ds.front().seg->tag();
    // 各日的行表只扫一次, 按键转置为块内的日序, 写日根 / 分钟根共用.
    std::array<std::span<const RowAt>, kMaxDays> rows;
    size_t count = 0;
    for (size_t j = 0; j < kMaxDays; ++j) {
      assert(ds[j].day == first + j && ds[j].seg->days() == 1 && ds[j].seg->tag() == tag);
      rows[j] = ds[j].seg->rows();
      if (!rows[j].empty())
        count = std::max(count, static_cast<size_t>(rows[j].back().key) + 1);
    }
    std::vector<uint32_t> keys(count);
    std::iota(keys.begin(), keys.end(), 0u);
    key.date = date(first);
    const auto path = disk::path(block, key);
    write_seg(path, tag, kMaxDays, keys, shape, [&](size_t q, size_t j) {
      auto &r = rows[j];
      if (r.empty() || r.front().key != q)
        return Entry{};
      const Entry e = ds[j].seg->entry(r.data(), 0);
      r = r.subspan(1);
      return e; }, extra);
    save();
    parts[at].seg = std::make_shared<const Seg>(path, shape);
    parts.erase(parts.begin() + static_cast<ptrdiff_t>(at + 1), parts.begin() + static_cast<ptrdiff_t>(at + kMaxDays));
    for (size_t j = 0; j < kMaxDays; ++j) {
      key.date = date(first + j);
      disk::remove(day, key);
    }
  }
};

} // namespace market::quote::segment
