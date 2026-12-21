#include "base/net/NetRx.hpp"

#if defined(__linux__)
#include <arpa/inet.h>
#include <dirent.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#endif

namespace base::netrx {

#if defined(__linux__)

namespace {

using Ip = std::array<std::uint8_t, 16>; // IPv6 形; IPv4 存为 ::ffff:a.b.c.d

Ip ip_of(const sockaddr *sa) {
  Ip ip{};
  if (sa->sa_family == AF_INET6) {
    std::memcpy(ip.data(), &reinterpret_cast<const sockaddr_in6 *>(sa)->sin6_addr, 16);
  } else {
    ip[10] = ip[11] = 0xff;
    std::memcpy(ip.data() + 12, &reinterpret_cast<const sockaddr_in *>(sa)->sin_addr, 4);
  }
  return ip;
}

int port_of(const sockaddr *sa) {
  return ntohs(sa->sa_family == AF_INET6 ? reinterpret_cast<const sockaddr_in6 *>(sa)->sin6_port
                                         : reinterpret_cast<const sockaddr_in *>(sa)->sin_port);
}

// host 的全部地址; 解析失败 (断网) 不缓存, 下次再解析
std::vector<Ip> resolve(const std::string &host) {
  static std::mutex mu;
  static std::map<std::string, std::vector<Ip>, std::less<>> cache;
  std::lock_guard lk(mu);
  if (const auto it = cache.find(host); it != cache.end())
    return it->second;
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo *res = nullptr;
  if (::getaddrinfo(host.c_str(), nullptr, &hints, &res) != 0)
    return {};
  std::vector<Ip> ips;
  for (const addrinfo *a = res; a; a = a->ai_next)
    ips.push_back(ip_of(a->ai_addr));
  ::freeaddrinfo(res);
  return cache.emplace(host, std::move(ips)).first->second;
}

// 本进程每条已连上的 TCP 连接: f(socket inode, 对端, 已收字节); 扫描途中别的线程关掉的 fd 自然跳过
template <class F>
void each_tcp(F &&f) {
  DIR *d = ::opendir("/proc/self/fd");
  assert(d && "opendir(/proc/self/fd) 失败");
  const int self = ::dirfd(d);
  while (const dirent *e = ::readdir(d)) {
    if (e->d_name[0] == '.')
      continue;
    const int fd = std::atoi(e->d_name);
    struct stat st{};
    if (fd == self || ::fstat(fd, &st) != 0 || !S_ISSOCK(st.st_mode))
      continue;
    sockaddr_storage peer{};
    socklen_t len = sizeof(peer);
    if (::getpeername(fd, reinterpret_cast<sockaddr *>(&peer), &len) != 0 ||
        (peer.ss_family != AF_INET && peer.ss_family != AF_INET6))
      continue;
    tcp_info ti{};
    socklen_t tl = sizeof(ti);
    if (::getsockopt(fd, IPPROTO_TCP, TCP_INFO, &ti, &tl) != 0) // UDP 等非 TCP
      continue;
    assert(tl >= offsetof(tcp_info, tcpi_bytes_received) + sizeof(ti.tcpi_bytes_received) &&
           "TCP_INFO 缺 tcpi_bytes_received (需 Linux 4.1+)");
    f(static_cast<std::uint64_t>(st.st_ino), reinterpret_cast<const sockaddr *>(&peer),
      static_cast<std::uint64_t>(ti.tcpi_bytes_received));
  }
  ::closedir(d);
}

} // namespace

Meter::Meter(Peer peer) : host_(peer.host), port_(peer.port) {
  each_tcp([&](std::uint64_t ino, const sockaddr *, std::uint64_t rx) { since_.emplace_back(ino, rx); });
  std::ranges::sort(since_);
}

std::uint64_t Meter::received() const {
  const std::vector<Ip> ips = resolve(host_);
  std::uint64_t n = 0;
  each_tcp([&](std::uint64_t ino, const sockaddr *sa, std::uint64_t rx) {
    if (port_of(sa) != port_ || std::ranges::find(ips, ip_of(sa)) == ips.end())
      return;
    const auto it = std::ranges::lower_bound(since_, ino, {}, [](const auto &p) { return p.first; });
    const std::uint64_t base = it != since_.end() && it->first == ino ? it->second : 0;
    assert(rx >= base);
    n += rx - base;
  });
  return n;
}

#else

Meter::Meter(Peer peer) : host_(peer.host), port_(peer.port) {}

std::uint64_t Meter::received() const { return 0; }

#endif

} // namespace base::netrx
