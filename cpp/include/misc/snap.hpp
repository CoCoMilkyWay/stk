#pragma once

// =============================================================================
// 快照档 (双向): 类型只写一份成员清单 template <class Ar> void snap(Ar &ar), Save 走一遍即写出, Load 走一遍即读回 —
//   写与读同一份清单, 次序 / 宽度不可能两边写歪. 记录不自描述: 布局变了由持有方的指纹判废 (见 FeatureSnap.hpp).
//   ar(x)       平凡可拷贝 (标量 / 定长数组 / std::array / 环形缓冲): 原样字节. 记录定长, 堆上状态先折成定长再列
//   Ar::kLoad   读向标记: 只在一个方向做的事 (写前归一化 / 读后派生) 按它分支
//   ar.raw(p, n) 整块字节 (变长序列 items 走它)
//   两种载体: 内存 Save ⇄ Load (价格库头) / 文件 FileSave ⇄ FileLoad (一件一记录, 带尾标 + fsync + rename: 价格库交接 / 账线缓存; 见下)
//   出错策略: 只 assert (读越界 = 记录与清单不符).
// =============================================================================

#include <unistd.h> // fsync

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <span>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

namespace misc::snap {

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

class Load {
public:
  static constexpr bool kLoad = true;
  explicit Load(std::span<const std::byte> in) : p_(in.data()), end_(in.data() + in.size()) {}

  template <class T>
  void operator()(T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(void *dst, size_t n) {
    assert(static_cast<size_t>(end_ - p_) >= n && "快照记录短于成员清单");
    if (n > 0)
      std::memcpy(dst, p_, n);
    p_ += n;
  }
  // 记录恰好读尽 (清单与记录逐字节对上)
  bool done() const { return p_ == end_; }

private:
  const std::byte *p_, *end_;
};

// 文件档 (一件一个记录; 大块不经内存整份中转; 与 Save / Load 同一组动词). 件 = 记录 + 尾标 Tail (magic + 记录字节数):
//   原子: 写 <path>.tmp → 尾标 → fsync → rename 换上 (没 done 即弃 tmp; 进程被杀 / 掉电只会见到旧件或新件, 不会见到半份)
//   完整: 读先核尾标 (magic 对 ∧ 字节数 = 件长 − 尾标): 截断 / 没落实的件 (掉电后的零页) 一律 ok() 为假, 调用方当缺
//   性能: 大块直接 fwrite / fread (不过 stdio 缓冲), 一件一次顺序读写
struct Tail {
  static constexpr uint64_t kMagic = 0x4B4F50414E534B53ULL; // "SKSNAPOK" 小端
  uint64_t magic = kMagic, bytes = 0;
};

class FileSave {
public:
  static constexpr bool kLoad = false;
  explicit FileSave(std::filesystem::path p) : p_(std::move(p)), tmp_(p_) {
    tmp_ += ".tmp";
    std::filesystem::create_directories(p_.parent_path());
    f_ = std::fopen(tmp_.c_str(), "wb");
    assert(f_ && "快照文件建不出来");
  }
  FileSave(const FileSave &) = delete;
  FileSave &operator=(const FileSave &) = delete;
  ~FileSave() {
    if (!f_)
      return;
    std::fclose(f_);
    std::filesystem::remove(tmp_);
  }
  template <class T>
  void operator()(const T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(const void *p, size_t n) {
    [[maybe_unused]] const size_t w = std::fwrite(p, 1, n, f_);
    assert(w == n && "快照文件写入失败");
    bytes_ += n;
  }
  void done() {
    const Tail t{.bytes = bytes_};
    [[maybe_unused]] const size_t w = std::fwrite(&t, sizeof(t), 1, f_);
    [[maybe_unused]] const int fl = std::fflush(f_);
    [[maybe_unused]] const int sy = ::fsync(::fileno(f_));
    [[maybe_unused]] const int c = std::fclose(f_);
    assert(w == 1 && fl == 0 && sy == 0 && c == 0 && "快照文件写入失败");
    f_ = nullptr;
    std::filesystem::rename(tmp_, p_);
  }

private:
  std::filesystem::path p_, tmp_;
  std::FILE *f_ = nullptr;
  uint64_t bytes_ = 0;
};

class FileLoad {
public:
  static constexpr bool kLoad = true;
  // 件不在 / 不完整 → ok() 假 (不读)
  explicit FileLoad(const std::filesystem::path &p) {
    std::error_code ec;
    const uintmax_t n = std::filesystem::file_size(p, ec);
    if (ec || n < sizeof(Tail) || !(f_ = std::fopen(p.c_str(), "rb")))
      return;
    Tail t;
    const bool got = std::fseek(f_, static_cast<long>(n - sizeof(Tail)), SEEK_SET) == 0 && std::fread(&t, sizeof(t), 1, f_) == 1 && std::fseek(f_, 0, SEEK_SET) == 0;
    if (got && t.magic == Tail::kMagic && t.bytes == n - sizeof(Tail))
      left_ = t.bytes, ok_ = true;
  }
  FileLoad(const FileLoad &) = delete;
  FileLoad &operator=(const FileLoad &) = delete;
  ~FileLoad() {
    if (f_)
      std::fclose(f_);
  }
  bool ok() const { return ok_; }
  uint64_t left() const { return left_; } // 记录还剩的字节
  template <class T>
  void operator()(T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "快照成员须平凡可拷贝");
    raw(&x, sizeof(T));
  }
  void raw(void *dst, size_t n) {
    assert(ok_ && n <= left_ && "快照记录短于成员清单");
    [[maybe_unused]] const size_t r = std::fread(dst, 1, n, f_);
    assert(r == n && "快照文件读取失败");
    left_ -= n;
  }
  // 记录恰好读尽
  bool done() const { return left_ == 0; }

private:
  std::FILE *f_ = nullptr;
  bool ok_ = false;
  uint64_t left_ = 0;
};

// 一件 = 头 + 体 (体 = body(ar)). 读: 件完整且头 == want 才读体, 返回 = 读了体 (不在 / 不完整 / 头不符 = false, 调用方当缺) ⇄ 写: 原子换上
template <class Head, class Body>
bool read_file(const std::filesystem::path &p, const Head &want, Body &&body) {
  FileLoad ar(p);
  if (!ar.ok() || ar.left() < sizeof(Head))
    return false;
  Head h;
  ar(h);
  if (!(h == want))
    return false;
  body(ar);
  assert(ar.done() && "快照文件: 记录尾有多余字节");
  return true;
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
  if constexpr (Ar::kLoad)
    v.resize(n);
  ar.raw(v.data(), n * sizeof(T));
}

} // namespace misc::snap
