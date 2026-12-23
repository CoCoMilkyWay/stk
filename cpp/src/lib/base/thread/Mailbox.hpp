#pragma once

#include <mutex>
#include <optional>
#include <utility>

namespace base {

// Mailbox — 单件交接 (单写 worker / 单读 GUI): worker 一轮收尾 post 一件, 未取走的旧件被覆盖 (最新覆盖旧的, 与 Service 请求同义);
// GUI 帧首 take 拿走所有权, 在 GUI 线程换进共享状态 (asset::Info / 扫描产物只许在 GUI 线程替换). 锁每轮各碰一次, 不在热路径
template <class T>
class Mailbox {
public:
  void post(T v) {
    std::lock_guard<std::mutex> lock(mutex_);
    slot_ = std::move(v);
  }
  std::optional<T> take() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::optional<T> out = std::move(slot_);
    slot_.reset();
    return out;
  }

private:
  std::mutex mutex_;
  std::optional<T> slot_;
};

} // namespace base
