#pragma once

// =============================================================================
// Async — 单件异步管道: Chat (问大模型) 与 Lab (问数据 / 引擎) 共用同一份 (线程骨架 = base/thread/Service.hpp, 无进度面)
// =============================================================================
//   GUI 线程: send(Req) 投一件活 (值传递, 无共享可变态; 忙时不许投) → poll() 逐个取走 Tick (末个 Step::End 带 Out) → busy() / cancel()
//   worker:   取走 Req → fn(req, Pipe) 直通跑完 → 同一把锁内落 busy=false 并入队 Step::End
//   活面 Face: 在跑那件此刻的样子 (Chat 的流 ⇄ Lab 的进度), worker 经 Pipe::face 写, 各翼 live(…) 经 face() 读; 同步归 Face 自己
// =============================================================================

#include "base/thread/Service.hpp"

#include <atomic>
#include <cassert>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <utility>

namespace agent::app {

template <class Req, class Step, class Out, class Face>
class Async : public base::Service<Async<Req, Step, Out, Face>, Req> {
  using Base = base::Service<Async, Req>;
  friend Base;

public:
  static constexpr const char *kName = "AgentAsync";
  struct Tick {
    Step step;
    Out out{};
  };
  struct Pipe {
    Async &host;
    const std::atomic<bool> &cancel;
    Face &face;
    void step(Step s) const {
      std::lock_guard<std::mutex> lock(host.tick_mu_);
      host.ticks_.push_back({s, {}});
    }
  };
  using RunFn = std::function<Out(Req &, const Pipe &)>;

  explicit Async(RunFn fn) : fn_(std::move(fn)) { this->start(); }
  ~Async() { this->stop(); }

  void send(Req req) {
    assert(!busy() && "worker 正忙, 先等收尾");
    busy_.store(true, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lock(tick_mu_);
      ticks_.clear(); // 上一件已被放下的残留作废
    }
    this->request(std::move(req));
  }

  void cancel() { this->request_cancel(); }
  bool busy() const { return busy_.load(std::memory_order_acquire); }

  std::optional<Tick> poll() {
    std::lock_guard<std::mutex> lock(tick_mu_);
    if (ticks_.empty())
      return std::nullopt;
    Tick t = std::move(ticks_.front());
    ticks_.pop_front();
    return t;
  }

protected:
  const Face &face() const { return face_; }

private:
  void run(Req &req) {
    Out out = fn_(req, Pipe{*this, this->cancel_, face_});
    // 先落 busy 再交 End (同一把锁内): 取走 End 后随即 send 不撞忙
    std::lock_guard<std::mutex> lock(tick_mu_);
    busy_.store(false, std::memory_order_release);
    ticks_.push_back({Step::End, std::move(out)});
  }

  RunFn fn_;
  Face face_;
  mutable std::mutex tick_mu_;
  std::deque<Tick> ticks_;
  std::atomic<bool> busy_{false};
};

} // namespace agent::app
