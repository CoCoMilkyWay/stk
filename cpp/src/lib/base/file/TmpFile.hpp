#pragma once

// 原子落盘件 TmpFile (全仓唯一一处 tmp → 落实 → rename): 写 <path>.tmp, done = 数据落盘 (fdatasync) 后 rename 换上;
//   没 done 即析构 = 弃 tmp (取消 / 中途失败: 最终路径上只见旧件或新件, 不见半份; 进程被杀留下的 .tmp 由 lib/disk/Tidy.hpp 清)
//   两种写法, 一件只用一种: put 顺序追加 (小块攒进缓冲, 满 kBuf 或大块直落) ⇄ pwrite 定位写 (多线程并发各写各段; 映射写同属此类)
//   direct: O_DIRECT 直写, 只配 pwrite (偏移 / 长度 / 内存皆 4K 对齐, 绕过页缓存; 文件系统不支持 (tmpfs 等) 退回缓冲写, 照样对)
//   done(bytes): 先截到 bytes (定长预分配 / 直写对齐的尾巴) 再落实换上
//   出错策略: 只 assert
#include "lib/base/os/Sys.hpp"

#include <cassert>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <type_traits>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

namespace base {

class TmpFile {
public:
  static constexpr size_t kBuf = size_t{1} << 20; // put 的缓冲

  TmpFile() = default;
  explicit TmpFile(std::filesystem::path path, bool direct = false) : p_(std::move(path)), tmp_(p_) {
    tmp_ += ".tmp";
    std::filesystem::create_directories(p_.parent_path());
    constexpr int kFlags = O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC;
    fd_ = direct ? ::open(tmp_.c_str(), kFlags | O_DIRECT, 0644) : -1;
    if (fd_ < 0) {
      assert((!direct || errno == EINVAL) && "落盘件: 直写打不开");
      fd_ = ::open(tmp_.c_str(), kFlags, 0644);
    }
    assert(fd_ >= 0 && "落盘件: .tmp 建不出来");
  }
  ~TmpFile() {
    if (fd_ < 0)
      return;
    ::close(fd_);
    std::filesystem::remove(tmp_);
  }
  TmpFile(TmpFile &&o) noexcept : p_(std::move(o.p_)), tmp_(std::move(o.tmp_)), fd_(std::exchange(o.fd_, -1)), buf_(std::move(o.buf_)), end_(o.end_) {}
  TmpFile &operator=(TmpFile &&o) noexcept { // 互换: 原有的 (若未 done) 随 o 析构弃掉
    std::swap(p_, o.p_), std::swap(tmp_, o.tmp_), std::swap(fd_, o.fd_), std::swap(buf_, o.buf_), std::swap(end_, o.end_);
    return *this;
  }
  TmpFile(const TmpFile &) = delete;
  TmpFile &operator=(const TmpFile &) = delete;

  explicit operator bool() const { return fd_ >= 0; }
  int fd() const { return fd_; }
  const std::filesystem::path &tmp() const { return tmp_; }
  uint64_t size() const { return end_ + buf_.size(); } // put 已写字节

  void put(const void *p, size_t n) {
    assert(fd_ >= 0 && "落盘件: 已 done");
    if (buf_.size() + n > kBuf)
      flush();
    if (n >= kBuf) {
      at(p, n, end_);
      end_ += n;
      return;
    }
    const auto *b = static_cast<const char *>(p);
    buf_.insert(buf_.end(), b, b + n);
  }
  template <class T>
  void put(const T &x) {
    static_assert(std::is_trivially_copyable_v<T>, "落盘件: 平凡可拷贝才能原样落");
    put(&x, sizeof(T));
  }

  void pwrite(const void *p, size_t n, uint64_t off) const {
    assert(fd_ >= 0 && buf_.empty() && end_ == 0 && "落盘件: 定位写不与顺序追加混用");
    at(p, n, off);
  }

  void done() { finish(UINT64_MAX); }
  void done(uint64_t bytes) { finish(bytes); }

private:
  void at(const void *p, size_t n, uint64_t off) const {
    [[maybe_unused]] const size_t w = file_pwrite(fd_, p, n, off);
    assert(w == n && "落盘件: 写入失败 (磁盘满?)");
  }
  void flush() {
    if (buf_.empty())
      return;
    at(buf_.data(), buf_.size(), end_);
    end_ += buf_.size();
    buf_.clear();
  }
  void finish(uint64_t bytes) {
    assert(fd_ >= 0 && "落盘件: done 两次");
    flush();
    [[maybe_unused]] const int t = bytes == UINT64_MAX ? 0 : ::ftruncate(fd_, static_cast<off_t>(bytes));
    [[maybe_unused]] const int s = ::fdatasync(fd_);
    [[maybe_unused]] const int c = ::close(fd_);
    assert(t == 0 && s == 0 && c == 0 && "落盘件: 落实失败");
    fd_ = -1;
    std::filesystem::rename(tmp_, p_);
  }

  std::filesystem::path p_, tmp_;
  int fd_ = -1;
  std::vector<char> buf_;
  uint64_t end_ = 0;
};

} // namespace base
