#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>

// 盘上缓存的定长映射 (新浪当日 / 外盘近日同一写法): 临时文件 <正式名>.tmp 建满 bytes 后整份 MAP_SHARED 映射, 调用方写好初值再 commit
//   (rename 成正式名, 映射随 inode 留用) ⇒ 换布局中途进程没了, 正式名仍是上一份; 析构 = 解映射.
//   条目原子写 store: 整条写入, busy 先置后清 —— 读回 busy 的 = 写到一半进程没了
namespace misc {

class Mapped {
public:
  Mapped() = default;
  Mapped(std::filesystem::path path, size_t bytes);
  ~Mapped();
  Mapped(Mapped &&o) noexcept;
  Mapped &operator=(Mapped &&o) noexcept;
  Mapped(const Mapped &) = delete;
  Mapped &operator=(const Mapped &) = delete;

  std::byte *data() const { return p_; }
  size_t size() const { return n_; }
  explicit operator bool() const { return p_ != nullptr; }
  void commit(); // 临时文件 → 正式名 (一次)

private:
  std::filesystem::path path_;
  std::byte *p_ = nullptr;
  size_t n_ = 0;
  bool tmp_ = false;
};

// 带 busy 字节的条目 dst ← src (见文件头)
template <class R>
void store(R &dst, R src) {
  std::atomic_ref<uint8_t>(dst.busy).store(1, std::memory_order_relaxed);
  std::atomic_signal_fence(std::memory_order_seq_cst);
  src.busy = 1;
  dst = src;
  std::atomic_ref<uint8_t>(dst.busy).store(0, std::memory_order_release);
}

} // namespace misc
