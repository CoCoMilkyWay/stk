// 快照档 (双向): 类型只写一份成员清单 template <class Ar> void snap(Ar &ar), Save 走一遍即写出, Load 走一遍即读回 —
//   写与读同一份清单, 次序 / 宽度不可能两边写歪. 记录不自描述: 布局变了由持有方的指纹判废 (见 store/write/Snap.hpp).
//   ar(x)       平凡可拷贝 (标量 / 定长数组 / std::array / 环形缓冲): 原样字节. 记录定长, 堆上状态先折成定长再列
//   Ar::kLoad   读向标记: 只在一个方向做的事 (写前归一化 / 读后派生) 按它分支
//   ar.raw(p, n) 整块字节 (变长序列 items 走它)
//   两种载体: 内存 Save ⇄ Load / CheckedLoad (价格库头) / 文件 FileSave ⇄ FileLoad (一件一记录, 带尾标, 经 lib/base/file/TmpFile.hpp 原子换上: 价格库交接 / 外盘头 / 账线缓存 / 成本样本; 见下)
//   出错策略: 自家的记录 (Load) 只 assert; 盘上读回的字节 (CheckedLoad / FileLoad) 记录与清单不符即抛, 由 disk 按布局表处置 (disk::load / lib/disk/Snap.hpp).
#pragma once

#include "lib/base/file/TmpFile.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <memory>
#include <span>
#include <stdexcept>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

#include <sys/mman.h>

namespace base::snap {

class Save {
public:
  static constexpr bool kLoad = false;
  explicit Save(std::vector<std::byte> &out) : out_(out) {}

  template <class T>
  void operator()(const T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(const void *p, size_t n) {
    const auto *b = static_cast<const std::byte *>(p);
    out_.insert(out_.end(), b, b + n);
  }

private:
  std::vector<std::byte> &out_;
};

// 内存读向: kTrust = 自家的记录 (短于清单 → 断言) ⇄ 盘上读回的字节 (短于清单 → 抛, 在 disk::load 的 apply 里用)
template <bool kTrust>
class LoadOf {
public:
  static constexpr bool kLoad = true;
  explicit LoadOf(std::span<const std::byte> in) : p_(in.data()), end_(in.data() + in.size()) {}

  template <class T>
  void operator()(T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(void *dst, size_t n) {
    want(n, 1);
    if (n > 0)
      std::memcpy(dst, p_, n);
    p_ += n;
  }
  // 记录还剩至少 n 个 w 字节的项 (变长序列先核再分配)
  void want(uint64_t n, size_t w) const {
    [[maybe_unused]] const bool ok = n <= static_cast<size_t>(end_ - p_) / w;
    if constexpr (kTrust)
      assert(ok && "快照记录短于成员清单");
    else if (!ok)
      throw std::runtime_error("快照记录短于成员清单");
  }
  // 记录恰好读尽 (清单与记录逐字节对上)
  bool done() const { return p_ == end_; }

private:
  const std::byte *p_, *end_;
};
using Load = LoadOf<true>;
using CheckedLoad = LoadOf<false>;

// 文件档 (一件一个记录; 大块不经内存整份中转; 与 Save / Load 同一组动词). 件 = 记录 + 尾标 Tail (magic + 记录字节数):
//   原子: 记录 → 尾标 → TmpFile::done (没 done 即弃 tmp; 进程被杀 / 掉电只会见到旧件或新件, 不会见到半份)
//   完整: 读先核尾标 (magic 对 ∧ 字节数 = 件长 − 尾标): 截断 / 没落实的件 (掉电后的零页) 一律 ok() 为假 (件在 = 坏)
//   性能: 小块攒缓冲, 大块直落 / 直读, 一件一次顺序读写
struct Tail {
  static constexpr uint64_t kMagic = 0x4B4F50414E534B53ULL; // "SKSNAPOK" 小端
  uint64_t magic = kMagic, bytes = 0;
};

class FileSave {
public:
  static constexpr bool kLoad = false;
  explicit FileSave(std::filesystem::path p) : f_(std::move(p)) {}
  template <class T>
  void operator()(const T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(const void *p, size_t n) { f_.put(p, n); }
  void done() {
    f_.put(Tail{.bytes = f_.size()});
    f_.done();
  }

private:
  TmpFile f_;
};

class FileLoad {
public:
  static constexpr bool kLoad = true;
  // 件不在 (there() 假) / 不完整 → ok() 假 (不读)
  explicit FileLoad(const std::filesystem::path &p) {
    std::error_code ec;
    const uintmax_t n = std::filesystem::file_size(p, ec);
    if (ec)
      return;
    there_ = true;
    if (n < sizeof(Tail) || !(f_ = std::fopen(p.c_str(), "rb")))
      return;
    Tail t;
    const bool got = std::fseek(f_, static_cast<long>(n - sizeof(Tail)), SEEK_SET) == 0 && std::fread(&t, sizeof(t), 1, f_) == 1 && std::fseek(f_, 0, SEEK_SET) == 0;
    if (got && t.magic == Tail::kMagic && t.bytes == n - sizeof(Tail))
      size_ = left_ = t.bytes, ok_ = true;
  }
  FileLoad(const FileLoad &) = delete;
  FileLoad &operator=(const FileLoad &) = delete;
  ~FileLoad() {
    if (f_)
      std::fclose(f_);
  }
  bool there() const { return there_; }
  bool ok() const { return ok_; }
  uint64_t left() const { return left_; } // 记录还剩的字节
  template <class T>
  void operator()(T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(void *dst, size_t n) {
    want(n, 1);
    if (!n)
      return;
    if (map_)
      std::memcpy(dst, map_.get() + (size_ - left_), n);
    else if (std::fread(dst, 1, n, f_) != n)
      throw std::runtime_error("快照文件读取失败");
    left_ -= n;
  }
  // 连续定长列直接借用已核过头尾的同一件。首次取视图后, 余下的标量也走映射游标。
  template <class T>
  std::shared_ptr<const T> view(uint64_t n) {
    static_assert(std::is_trivially_copyable_v<T>);
    want(n, sizeof(T));
    if (!n)
      return {};
    if (!map_) {
      void *p = ::mmap(nullptr, size_, PROT_READ, MAP_PRIVATE, ::fileno(f_), 0);
      assert(p != MAP_FAILED);
      map_ = {static_cast<const std::byte *>(p), [p, bytes = size_](const std::byte *) { ::munmap(p, bytes); }};
    }
    const auto *p = map_.get() + (size_ - left_);
    assert(reinterpret_cast<uintptr_t>(p) % alignof(T) == 0);
    left_ -= n * sizeof(T);
    return {map_, reinterpret_cast<const T *>(p)};
  }
  // 记录还剩至少 n 个 w 字节的项 (变长序列先核再分配)
  void want(uint64_t n, size_t w) const {
    if (!ok_ || n > left_ / w)
      throw std::runtime_error("快照记录短于成员清单");
  }
  // 记录恰好读尽
  bool done() const { return left_ == 0; }

private:
  std::FILE *f_ = nullptr;
  bool there_ = false, ok_ = false;
  uint64_t size_ = 0, left_ = 0;
  std::shared_ptr<const std::byte> map_;
};

// 读一件的结局: 无件 / 头不符 (过期) / 不完整或体与清单不符 (坏; 体可能已读进一半, 调用方整份重置) / 读回
enum class Got : uint8_t { Absent,
                           Stale,
                           Bad,
                           Ok };

// 一件 = 头 + 体 (体 = body(ar), 不合即抛 std::runtime_error). 读: 件完整且头 == want 才读体 ⇄ 写: 原子换上
template <class Head, class Body>
Got read_file(const std::filesystem::path &p, const Head &want, Body &&body) {
  FileLoad ar(p);
  if (!ar.there())
    return Got::Absent;
  if (!ar.ok() || ar.left() < sizeof(Head))
    return Got::Bad;
  try {
    Head h;
    ar(h);
    if (!(h == want))
      return Got::Stale;
    body(ar);
  } catch (const std::runtime_error &) {
    return Got::Bad;
  }
  return ar.done() ? Got::Ok : Got::Bad;
}
template <class Head, class Body>
void write_file(const std::filesystem::path &p, const Head &head, Body &&body) {
  FileSave ar(p);
  ar(head);
  body(ar);
  ar.done();
}

// 变长序列 (元素平凡可拷贝): 长度 + 整块
template <class Ar, class T>
void items(Ar &ar, std::vector<T> &v) {
  static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
  uint64_t n = v.size();
  ar(n);
  if constexpr (Ar::kLoad) {
    ar.want(n, sizeof(T));
    v.resize(n);
  }
  ar.raw(v.data(), n * sizeof(T));
}

} // namespace base::snap
