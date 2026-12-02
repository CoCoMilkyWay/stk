#pragma once

// 本进程 TCP 连接的内核收字节计数, 按对端 host:port 归属.
// 应用层看不到进度的整包回包 (gRPC 单消息 / HTTP 整包读) 也能实时看到已收多少, 判断是否卡在网络;
// 三方库 (gRPC / beast) 自建的连接一并可见, 同端口的别家对端 (如新浪与 tushare 同走 80) 互不混.
//   对端 IP = 本机解析 host 的全部地址 (首用时解析, 成功后缓存); IPv4 映射的 IPv6 地址按 IPv4 比
//   只计仍打开的连接: 起点之后新开的连接全额计入, 期间关掉的连接其字节随之移出
// Linux 实现 (/proc/self/fd + TCP_INFO.tcpi_bytes_received); 其它平台 kSupported = false, 恒 0
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace misc::netrx {

#if defined(__linux__)
inline constexpr bool kSupported = true;
#else
inline constexpr bool kSupported = false;
#endif

struct Peer {
  std::string_view host;
  int port = 0;
};

// 自构造起, 本进程与对端 peer 的 TCP 连接共收了多少字节; received() 每调一次扫一遍本进程 fd
class Meter {
public:
  explicit Meter(Peer peer);
  std::uint64_t received() const;

private:
  std::string host_;
  int port_;
  std::vector<std::pair<std::uint64_t, std::uint64_t>> since_; // 起点各连接 (socket inode, 已收字节), 按 inode 升序
};

} // namespace misc::netrx
