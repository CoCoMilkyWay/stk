#include "lib/base/os/Sys.hpp"

#include <cstdio>
#include <cstring>
#include <utility>

#include <fcntl.h>
#include <malloc.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace base {

std::size_t read_file_head(const char *path, void *buf, std::size_t n) {
  const int fd = ::open(path, O_RDONLY);
  if (fd < 0)
    return 0;
  const ssize_t got = ::pread(fd, buf, n, 0);
  ::close(fd);
  return got > 0 ? static_cast<std::size_t>(got) : 0;
}

std::optional<std::string> file_read_all(const char *path) {
  const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0)
    return std::nullopt;
  std::string s;
  char buf[1 << 16];
  for (ssize_t got; (got = ::read(fd, buf, sizeof(buf))) > 0;)
    s.append(buf, static_cast<std::size_t>(got));
  ::close(fd);
  return s;
}

std::string file_text(const char *path) {
  std::optional<std::string> s = file_read_all(path);
  assert(s && "文件读不开");
  return std::move(*s);
}

int file_open_read(const char *path) { return ::open(path, O_RDONLY | O_CLOEXEC); }

int file_open_trunc(const char *path) { return ::open(path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644); }

void file_close(int fd) { ::close(fd); }

std::size_t file_pread(int fd, void *buf, std::size_t n, std::uint64_t off) {
  std::size_t done = 0;
  while (done < n) {
    const ssize_t got = ::pread(fd, static_cast<char *>(buf) + done, n - done, static_cast<off_t>(off + done));
    if (got <= 0)
      break;
    done += static_cast<std::size_t>(got);
  }
  return done;
}

void file_readahead(int fd, std::uint64_t off, std::uint64_t n) {
  constexpr std::uint64_t kChunk = std::uint64_t(128) << 10;
  for (std::uint64_t done = 0; done < n; done += kChunk) {
    const std::uint64_t at = off + done;
    const std::uint64_t len = n - done < kChunk ? n - done : kChunk;
    const int rc = ::posix_fadvise(fd, static_cast<off_t>(at), static_cast<off_t>(len), POSIX_FADV_WILLNEED);
    assert(rc == 0 && "posix_fadvise(WILLNEED) 失败");
    (void)rc;
  }
}

std::size_t file_pwrite(int fd, const void *buf, std::size_t n, std::uint64_t off) {
  std::size_t done = 0;
  while (done < n) {
    const ssize_t got = ::pwrite(fd, static_cast<const char *>(buf) + done, n - done, static_cast<off_t>(off + done));
    if (got <= 0)
      break;
    done += static_cast<std::size_t>(got);
  }
  return done;
}

std::uint64_t file_size(int fd) {
  struct stat st{};
  const int rc = ::fstat(fd, &st);
  assert(rc == 0 && "fstat 失败");
  (void)rc;
  return static_cast<std::uint64_t>(st.st_size);
}

void file_sync(int fd) { ::fdatasync(fd); }

std::tm local_tm(std::time_t t) {
  std::tm res{};
  localtime_r(&t, &res);
  return res;
}

int terminal_rows() {
  winsize ws{};
  if (!isatty(STDOUT_FILENO) || ::ioctl(STDOUT_FILENO, TIOCGWINSZ, &ws) != 0)
    return 0;
  return ws.ws_row;
}

void stdout_write(const char *s, std::size_t n) { [[maybe_unused]] const ssize_t w = ::write(STDOUT_FILENO, s, n); }

std::size_t physical_ram_bytes() { return static_cast<std::size_t>(sysconf(_SC_PHYS_PAGES)) * static_cast<std::size_t>(sysconf(_SC_PAGE_SIZE)); }

MemUsage mem_usage() {
  // MemTotal / MemFree / MemAvailable 固定是 /proc/meminfo 的前三行, 512B 足够.
  // 走 read_file_head 而不是 fopen: stdio 每次打开都要 malloc 一个 4KB 缓冲区,
  // 而这个函数在 GUI 里是每秒都要调的.
  char buf[512];
  const std::size_t got = read_file_head("/proc/meminfo", buf, sizeof(buf) - 1);
  assert(got > 0 && "/proc/meminfo 读不到");
  buf[got] = '\0';

  const auto field_kb = [&buf](const char *key) -> std::size_t {
    const char *p = std::strstr(buf, key);
    assert(p && "/proc/meminfo 缺字段 (MemAvailable 需要 Linux 3.14+)");
    unsigned long long value = 0;
    const int matched = std::sscanf(p + std::strlen(key), " %llu", &value);
    assert(matched == 1);
    (void)matched;
    return static_cast<std::size_t>(value);
  };

  const std::size_t total_kb = field_kb("MemTotal:");
  const std::size_t available_kb = field_kb("MemAvailable:");
  assert(total_kb > 0 && available_kb <= total_kb);
  return {(total_kb - available_kb) * 1024, total_kb * 1024};
}

void trim_heap() { ::malloc_trim(0); }

} // namespace base
