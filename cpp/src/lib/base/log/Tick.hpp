#pragma once

// 终端底行计时: 本轮总时长 + 在飞各步 (各自已等多久; 带对端的步另附已收字节与近 1s 速率), 后台每 100ms 重画.
// 底行由滚动区 (DECSTBM) 让出, 任何来源的输出 (cout / printf / stderr / 三方库) 都在其上滚动, 压不到它
//   Bar  : 一轮常驻底行 (RAII); stdout 不是终端则不画; 致命信号先还原滚动区
//   Step : 一步在飞 (RAII); peer = 这一步收数据的对端; to = 换说明并重新计时
//   timed: 一步在飞期间跑 f
#include "lib/base/net/NetRx.hpp"

#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <iterator>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>

namespace base::tick {

class Step {
public:
  explicit Step(std::string what, std::optional<netrx::Peer> peer = std::nullopt);
  ~Step();
  Step(const Step &) = delete;
  Step &operator=(const Step &) = delete;
  void to(std::string what);

private:
  std::uint64_t id_;
};

template <class F>
decltype(auto) timed(std::string what, std::optional<netrx::Peer> peer, F &&f) {
  const Step st(std::move(what), peer);
  return f();
}

class Bar {
public:
  explicit Bar(std::string title);
  ~Bar();
  Bar(const Bar &) = delete;
  Bar &operator=(const Bar &) = delete;

private:
  static constexpr int kFatal[] = {SIGABRT, SIGINT, SIGTERM, SIGSEGV};
  void draw(int &rows) const;

  std::string title_;
  std::chrono::steady_clock::time_point t0_ = std::chrono::steady_clock::now();
  void (*prev_[std::size(kFatal)])(int) = {};
  std::mutex stop_mu_;
  std::condition_variable stop_cv_;
  bool stop_ = false;
  std::thread thread_;
};

} // namespace base::tick
