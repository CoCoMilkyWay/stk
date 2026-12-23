// 单文件的进程内镜像: 有无 / 写时刻变了才重读, 已取走的快照不随换代失效。
#pragma once

#include "lib/disk/Disk.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

namespace disk {

template <class T>
class Mirror {
public:
  using Load = std::optional<T> (*)();

  Mirror(Node node, Load load) : node_(node), load_(load) {}

  std::shared_ptr<const T> get() {
    std::lock_guard lock(mutex_);
    refresh();
    return value_;
  }

  uint64_t generation() {
    std::lock_guard lock(mutex_);
    refresh();
    return gen_;
  }

private:
  void refresh() {
    std::optional<std::filesystem::file_time_type> stamp;
    if (disk::exists(node_))
      stamp = std::filesystem::last_write_time(disk::path(node_));
    if (gen_ && stamp == stamp_)
      return;

    std::optional<T> next = stamp ? load_() : std::nullopt;
    value_ = next ? std::make_shared<const T>(std::move(*next)) : nullptr;
    if (stamp && !disk::exists(node_))
      stamp.reset(); // load 可能已清掉不合规格的缓存件
    stamp_ = stamp;
    ++gen_;
  }

  const Node node_;
  const Load load_;
  std::mutex mutex_;
  std::optional<std::filesystem::file_time_type> stamp_;
  std::shared_ptr<const T> value_;
  uint64_t gen_ = 0;
};

} // namespace disk
