#pragma once

// 程序记的二进制快照件 (全仓唯一一处; 与 lib/disk/Json.hpp 对仗): 载体 = lib/base/file/Snap.hpp 文件档 (头 + 体, 带尾标, 原子换上)
//   load_snap  件完整 ∧ 头 == want ∧ 体恰好读尽 → true; 无件 / 头不符 (过期: 不删) → false; 不完整 / 体与清单不符 (坏) → disk::bad, false
//              体是边读边写进调用方的: 返回 false 时调用方整份重置 (body 里读不回的判据抛 std::runtime_error, 如 disk::need)
//   save_snap  原子替换
#include "lib/base/file/Snap.hpp"
#include "lib/disk/Disk.hpp"

#include <utility>

namespace disk {

template <class Head, class Body>
bool load_snap(Node n, const Key &k, const Head &want, Body &&body) {
  switch (base::snap::read_file(path(n, k), want, std::forward<Body>(body))) {
  case base::snap::Got::Ok:
    return true;
  case base::snap::Got::Bad:
    bad(n, k, "快照件不完整 / 体与清单不符");
    return false;
  default:
    return false;
  }
}

template <class Head, class Body>
void save_snap(Node n, const Key &k, const Head &head, Body &&body) {
  base::snap::write_file(path(n, k), head, std::forward<Body>(body));
}

} // namespace disk
