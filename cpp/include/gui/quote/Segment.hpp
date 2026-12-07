// 价格库的落盘段: 个股 / 篮子两侧 (gui/quote/PriceLib.hpp) 与外盘全史 (gui/quote/Foreign.hpp ForeignStore) 同一套 (只供两处的 .cpp)
//   段 = SegHead + RowAt [rows] + DayRec [recs] + Slot [Σ 各行有日根的日数 × 该行一日的槽数] [+ 附件 + 附件字节数 (u64)]
//     行 = 键 (个股 = 全局 id / 篮子 = 篮子下标 / 外盘 = 品种表下标) 升序; 一行的日根 / 分钟根同自 at 起按日序连续, 分钟根与日根同位 (有日根缺分钟根的占一格空根)
//     段形 Shape = 各行一日的槽数 (个股 / 篮子 = A股轴 kSlots ⇄ 外盘 = 品种所挂轴的槽数) + 有无附件 (外盘 = 各品种各自然日的 24h 收盘序列)
//   写: tmp 上顺序写 → fsync → rename 换上 (没 done 即弃; 进程被杀 / 掉电只见旧件或新件)
//   完整: 头 + 行表 + 附件字节数与件长对得上 (截断 / 写坏 / 掉电后零页的段当缺)
//   读: 只读映射 (各份全史的分钟视图随 shared_ptr 共持; 文件被删 / 换掉后映射照旧可读)
#pragma once

#include "gui/quote/Quote.hpp" // Slot / Scale / DayFlow / find_key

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
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <span>
#include <system_error>
#include <vector>

namespace GUI::Quote::seg {

inline constexpr uint64_t kSegMagic = 0x5452415052504B53ULL; // "SKPRPART"
inline constexpr size_t kMaxDays = 64;                       // 一段至多几日 (行的日位图); 封块 = 满此数

// 一行一日的日根 (只存有日根的): 存价口径 (个股 = 原价, 篮子 = 比, 外盘 = 报价), ref = 前收 (篮子 = 1); k = 当日分钟紧凑根的价基 / 步长
struct DayRec {
  double f; // 因子 (过链后; 外盘 1)
  float open, high, low, close, ref, amount;
  DayFlow flow;
  Scale k;
};
// tag = 篮子侧所依的篮子表指纹 (个股 / 外盘 0)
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
// 行表 rows 在段形 sh 下的分钟根槽总数
inline uint64_t slot_count(std::span<const RowAt> rows, const Shape &sh) {
  uint64_t n = 0;
  for (const RowAt &r : rows)
    n += static_cast<uint64_t>(std::popcount(r.day)) * static_cast<uint64_t>(sh.width(r.key));
  return n;
}

// 一段的只读映射
class Seg {
public:
  // p 是段形 sh 下 days 日的完整段 (头 + 行表 + 附件字节数与件长对得上)
  static bool whole(const std::filesystem::path &p, size_t days, const Shape &sh = kShapeA) {
    std::error_code ec;
    const uintmax_t n = std::filesystem::file_size(p, ec);
    if (ec || n < sizeof(SegHead))
      return false;
    std::FILE *f = std::fopen(p.c_str(), "rb");
    if (!f)
      return false;
    SegHead h{};
    bool ok = std::fread(&h, sizeof(h), 1, f) == 1 && h.magic == kSegMagic && h.days == days && core_bytes(h, 0) <= n;
    uint64_t slots = ok ? h.recs * kSlots : 0, extra = 0;
    if (ok && sh.fixed == 0) {
      std::vector<RowAt> rows(h.rows);
      ok = h.rows == 0 || std::fread(rows.data(), sizeof(RowAt), h.rows, f) == h.rows;
      slots = ok ? slot_count(rows, sh) : 0;
    } else if (ok) {
      slots = h.recs * static_cast<uint64_t>(sh.fixed);
    }
    const uint64_t core = ok ? core_bytes(h, slots) : 0;
    if (ok && sh.extra)
      ok = n >= core + sizeof(uint64_t) && std::fseek(f, static_cast<long>(n - sizeof(uint64_t)), SEEK_SET) == 0 && std::fread(&extra, sizeof(extra), 1, f) == 1;
    std::fclose(f);
    return ok && n == core + (sh.extra ? extra + sizeof(uint64_t) : 0);
  }
  explicit Seg(const std::filesystem::path &p, const Shape &sh = kShapeA) {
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
    assert(n_ >= sizeof(SegHead) && h_->magic == kSegMagic && core_bytes(*h_, 0) <= n_ && "price/: 段损坏");
    rows_ = {reinterpret_cast<const RowAt *>(h_ + 1), h_->rows};
    recs_ = reinterpret_cast<const DayRec *>(rows_.data() + rows_.size());
    mins_ = reinterpret_cast<const Slot *>(recs_ + h_->recs);
    w_.resize(rows_.size()), mo_.resize(rows_.size());
    uint64_t at = 0;
    for (size_t r = 0; r < rows_.size(); ++r) {
      w_[r] = static_cast<uint32_t>(sh.width(rows_[r].key)), mo_[r] = at;
      at += static_cast<uint64_t>(std::popcount(rows_[r].day)) * w_[r];
    }
    const size_t core = core_bytes(*h_, at);
    uint64_t extra = 0;
    if (sh.extra) {
      assert(n_ >= core + sizeof(uint64_t) && "price/: 段损坏");
      std::memcpy(&extra, base_ + n_ - sizeof(uint64_t), sizeof(extra));
      extra_ = {base_ + core, static_cast<size_t>(extra)};
    }
    assert(n_ == core + (sh.extra ? extra + sizeof(uint64_t) : 0) && "price/: 段损坏");
  }
  Seg(const Seg &) = delete;
  Seg &operator=(const Seg &) = delete;
  ~Seg() { ::munmap(const_cast<std::byte *>(base_), n_); }

  size_t days() const { return h_->days; }
  uint64_t tag() const { return h_->tag; }
  std::span<const RowAt> rows() const { return rows_; }
  const RowAt *row(uint32_t key) const {
    const size_t r = find_key(rows_, key, &RowAt::key);
    return r < rows_.size() ? &rows_[r] : nullptr;
  }
  // 行 r (本段行表里的) 段内第 j 日 (须有日根) 的日根 / 分钟根 (行宽个槽; 无 → nullptr)
  const DayRec &day(const RowAt &r, size_t j) const {
    assert(r.day >> j & 1);
    return recs_[slot(r, j)];
  }
  const Slot *min(const RowAt &r, size_t j) const {
    const size_t i = index(r);
    return r.min >> j & 1 ? mins_ + mo_[i] + static_cast<uint64_t>(std::popcount(r.day & below(j))) * w_[i] : nullptr;
  }
  std::span<const std::byte> extra() const { return extra_; } // 附件 (段形无附件 = 空)
  // 行 r 的记录先一并发出读
  void will(const RowAt &r, bool minute) const {
    const size_t i = index(r), n = static_cast<size_t>(std::popcount(r.day));
    advise(recs_ + r.at, n * sizeof(DayRec));
    if (minute)
      advise(mins_ + mo_[i], n * w_[i] * sizeof(Slot));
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
  size_t index(const RowAt &r) const {
    const size_t i = static_cast<size_t>(&r - rows_.data());
    assert(i < rows_.size() && "price/: 行不在本段行表里");
    return i;
  }
  // 行 [r0, r1) 的日根 / 分钟根 (段内各自连续)
  void will_rows(size_t r0, size_t r1) const {
    if (r0 == r1)
      return;
    const size_t a = rows_[r0].at, z = rows_[r1 - 1].at + static_cast<size_t>(std::popcount(rows_[r1 - 1].day));
    advise(recs_ + a, (z - a) * sizeof(DayRec));
    const uint64_t m1 = mo_[r1 - 1] + static_cast<uint64_t>(std::popcount(rows_[r1 - 1].day)) * w_[r1 - 1];
    advise(mins_ + mo_[r0], (m1 - mo_[r0]) * sizeof(Slot));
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
  const Slot *mins_ = nullptr;
  std::vector<uint32_t> w_;  // [行] 一日的槽数
  std::vector<uint64_t> mo_; // [行] 分钟根的起槽
  std::span<const std::byte> extra_;
};

// 一段的写: tmp 上顺序写, done = fsync 后换上
class SegOut {
public:
  explicit SegOut(std::filesystem::path p) : p_(std::move(p)), tmp_(p_) {
    tmp_ += ".tmp";
    f_ = std::fopen(tmp_.c_str(), "wb");
    assert(f_ && "price/: 段建不出来");
  }
  SegOut(const SegOut &) = delete;
  SegOut &operator=(const SegOut &) = delete;
  ~SegOut() {
    if (!f_)
      return;
    std::fclose(f_);
    std::filesystem::remove(tmp_);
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
    [[maybe_unused]] const int fl = std::fflush(f_);
    [[maybe_unused]] const int sy = ::fsync(::fileno(f_));
    [[maybe_unused]] const int c = std::fclose(f_);
    assert(fl == 0 && sy == 0 && c == 0 && "price/: 段写入失败");
    f_ = nullptr;
    std::filesystem::rename(tmp_, p_);
  }

private:
  std::filesystem::path p_, tmp_;
  std::FILE *f_ = nullptr;
};

// 一段 n 日写到 p (段形 sh): 行 = 键 keys (升序) 里有根的; rec(q, j) / min(q, j) = 第 q 个键段内第 j 日的日根 / 分钟根 (该行宽个槽; nullptr = 无; 分钟根只随日根);
//   extra = 附件 (段形有附件才给)
template <class Rec, class Min>
void write_seg(const std::filesystem::path &p, uint64_t tag, size_t n, std::span<const uint32_t> keys, const Shape &sh, Rec &&rec, Min &&min,
               std::span<const std::byte> extra = {}) {
  assert(n >= 1 && n <= kMaxDays && (sh.extra || extra.empty()));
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
  for (size_t r = 0; r < rows.size(); ++r) {
    const size_t w = static_cast<size_t>(sh.width(rows[r].key));
    bits(rows[r].day, [&](size_t j) {
      const Slot *m = min(qs[r], j);
      o.all(std::span<const Slot>(m ? m : void_slots(), w));
    });
  }
  if (sh.extra) {
    o.all(extra);
    o.put(static_cast<uint64_t>(extra.size()));
  }
  o.done();
}

// 单日段 ds (日序, 同段形) 并成一段 p; extra = 并好的附件 (段形有附件才给)
inline void seal_block(const std::filesystem::path &p, std::span<const Seg *const> ds, const Shape &sh = kShapeA, std::span<const std::byte> extra = {}) {
  std::vector<uint32_t> keys;
  for (const Seg *d : ds)
    for (const RowAt &r : d->rows())
      keys.push_back(r.key);
  std::ranges::sort(keys);
  keys.erase(std::ranges::unique(keys).begin(), keys.end());
  write_seg(
      p, ds[0]->tag(), ds.size(), keys, sh,
      [&](size_t q, size_t j) -> const DayRec * { const RowAt *r = ds[j]->row(keys[q]); return r ? &ds[j]->day(*r, 0) : nullptr; },
      [&](size_t q, size_t j) -> const Slot * { const RowAt *r = ds[j]->row(keys[q]); return r ? ds[j]->min(*r, 0) : nullptr; }, extra);
}

} // namespace GUI::Quote::seg
