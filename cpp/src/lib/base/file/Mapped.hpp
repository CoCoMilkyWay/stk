#pragma once

#include "lib/base/file/TmpFile.hpp"

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <string_view>

// 盘上缓存的定长映射 (新浪当日 live.bin / 外盘 seen.bin), 两种开法:
//   新布局 = 临时文件 (lib/base/file/TmpFile.hpp) 建满 bytes 后整份 MAP_SHARED 映射, 调用方写好初值再 commit
//     (落实后换上正式名, 映射随 inode 留用) ⇒ 换布局中途进程没了, 正式名仍是上一份;
//   布局不变 = 现成的正式名整份映射, 就地续用 (不重写). 析构 = 解映射.
//   就地写只防进程没了 (页在内核里, 回写次序不定), 不防断电; 转作不可变件之前 sync 落到盘上
//   写者独占 DirLock: 一份盘上缓存的目录随写者对象 flock, 另一进程正用着即断言 (两进程就地同写会互踩 / 换布局把对方的映射换成孤儿)
//   条目原子写 store: 整条写入, busy 先置后清 —— 读回 busy 的 = 写到一半进程没了;
//     hold 先置 busy, 到 store 之间写的别处 (该条目名下的格) 一并归它 ⇒ 一个原子单元可跨多处
//   布局 Grid: 头 H + n 行 R + m 格 C, 定长、本机字节序; 写 = 映射上就地取条目, 读 = 映射 / 读进的 blob 逐条拷出 (load: 不对齐; 盘上件的头同用)
namespace base {

template <class H, class R, class C>
struct Grid {
  size_t n = 0, m = 0; // 行数 / 格数
  size_t bytes() const { return sizeof(H) + n * sizeof(R) + m * sizeof(C); }
  size_t row_at(size_t i) const { return sizeof(H) + i * sizeof(R); }
  size_t cell_at(size_t j) const { return sizeof(H) + n * sizeof(R) + j * sizeof(C); }
  static H &head(std::byte *p) { return *reinterpret_cast<H *>(p); }
  R &row(std::byte *p, size_t i) const { return *reinterpret_cast<R *>(p + row_at(i)); }
  C &cell(std::byte *p, size_t j) const { return *reinterpret_cast<C *>(p + cell_at(j)); }
};

template <class T>
T load(std::string_view blob, size_t off) {
  assert(off + sizeof(T) <= blob.size());
  T t;
  std::memcpy(&t, blob.data() + off, sizeof(T));
  return t;
}

class Mapped {
public:
  Mapped() = default;
  Mapped(const std::filesystem::path &path, size_t bytes); // 新布局: 临时文件 (须 commit)
  explicit Mapped(const std::filesystem::path &path);      // 现成的 (须在; 空文件 = 不映射)
  ~Mapped();
  Mapped(Mapped &&o) noexcept;
  Mapped &operator=(Mapped &&o) noexcept;
  Mapped(const Mapped &) = delete;
  Mapped &operator=(const Mapped &) = delete;

  std::byte *data() const { return p_; }
  size_t size() const { return n_; }
  explicit operator bool() const { return p_ != nullptr; }
  void commit();     // 临时文件落实 → 正式名 (一次)
  void sync() const; // 整份落到盘上 (msync)

private:
  std::byte *p_ = nullptr;
  size_t n_ = 0;
  TmpFile tmp_; // 新布局未 commit 的临时文件 (lib/base/file/TmpFile.hpp); 析构未 commit = 弃
};

// 目录 dir 的写者独占 (见文件头; 无则建); 析构 = 放开
class DirLock {
public:
  explicit DirLock(const std::filesystem::path &dir);
  ~DirLock();
  DirLock(const DirLock &) = delete;
  DirLock &operator=(const DirLock &) = delete;

private:
  int fd_ = -1;
};

// 带 busy 字节的条目 dst 置 busy (见文件头)
template <class R>
void hold(R &dst) {
  std::atomic_ref<uint8_t>(dst.busy).store(1, std::memory_order_relaxed);
  std::atomic_signal_fence(std::memory_order_seq_cst);
}

// 带 busy 字节的条目 dst ← src (见文件头)
template <class R>
void store(R &dst, R src) {
  hold(dst);
  src.busy = 1;
  dst = src;
  std::atomic_ref<uint8_t>(dst.busy).store(0, std::memory_order_release);
}

} // namespace base
