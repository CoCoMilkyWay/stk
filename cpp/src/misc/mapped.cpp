#include "misc/mapped.hpp"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cassert>
#include <utility>

namespace misc {

namespace {
std::filesystem::path tmp_of(const std::filesystem::path &p) {
  std::filesystem::path t = p;
  t += ".tmp";
  return t;
}
} // namespace

Mapped::Mapped(std::filesystem::path path, size_t bytes) : path_(std::move(path)), n_(bytes), tmp_(true) {
  assert(bytes > 0);
  const std::filesystem::path tmp = tmp_of(path_);
  std::filesystem::create_directories(path_.parent_path());
  const int fd = ::open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
  assert(fd >= 0 && "映射缓存: 临时文件建不出来");
  [[maybe_unused]] const int sized = ftruncate(fd, static_cast<off_t>(n_));
  assert(sized == 0 && "映射缓存: 定长扩不出来");
  void *m = mmap(nullptr, n_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  assert(m != MAP_FAILED && "映射缓存: 映射失败");
  ::close(fd);
  p_ = static_cast<std::byte *>(m);
}

Mapped::Mapped(std::filesystem::path path) : path_(std::move(path)) {
  const int fd = ::open(path_.c_str(), O_RDWR);
  assert(fd >= 0 && "映射缓存: 文件打不开");
  struct stat st{};
  [[maybe_unused]] const int got = fstat(fd, &st);
  assert(got == 0 && "映射缓存: 取不到文件长度");
  n_ = static_cast<size_t>(st.st_size);
  if (n_) {
    void *m = mmap(nullptr, n_, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    assert(m != MAP_FAILED && "映射缓存: 映射失败");
    p_ = static_cast<std::byte *>(m);
  }
  ::close(fd);
}

Mapped::~Mapped() {
  if (p_)
    munmap(p_, n_);
}

Mapped::Mapped(Mapped &&o) noexcept : path_(std::move(o.path_)), p_(std::exchange(o.p_, nullptr)), n_(std::exchange(o.n_, 0)), tmp_(std::exchange(o.tmp_, false)) {}

Mapped &Mapped::operator=(Mapped &&o) noexcept {
  if (this != &o) {
    if (p_)
      munmap(p_, n_);
    path_ = std::move(o.path_);
    p_ = std::exchange(o.p_, nullptr);
    n_ = std::exchange(o.n_, 0);
    tmp_ = std::exchange(o.tmp_, false);
  }
  return *this;
}

void Mapped::commit() {
  assert(p_ && tmp_ && "映射缓存: 只 commit 一次");
  std::filesystem::rename(tmp_of(path_), path_);
  tmp_ = false;
}

void Mapped::sync() const {
  assert(p_ && "映射缓存: 未映射");
  [[maybe_unused]] const int done = msync(p_, n_, MS_SYNC);
  assert(done == 0 && "映射缓存: msync 失败");
}

DirLock::DirLock(const std::filesystem::path &dir) {
  std::filesystem::create_directories(dir);
  fd_ = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  assert(fd_ >= 0 && "缓存目录: 打不开");
  [[maybe_unused]] const int got = flock(fd_, LOCK_EX | LOCK_NB);
  assert(got == 0 && "缓存目录: 另一进程正用着 (双开?)");
}

DirLock::~DirLock() { ::close(fd_); }

} // namespace misc
