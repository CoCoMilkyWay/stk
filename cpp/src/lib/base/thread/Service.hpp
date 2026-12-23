#pragma once

#include "lib/base/log/Profiler.hpp"
#include "lib/base/thread/Progress.hpp"

#include <atomic>
#include <cassert>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

namespace base {

// ============================================================================
// Service — GUI 后台单线程的骨架: 一个槽, 新件覆盖未摘的旧件 (全部 GUI 服务 / Agent 两翼 Async / 会话落盘同一份)
// ============================================================================
//   GUI 线程:  request(r)       覆盖挂起件 + 取消在跑 (不起线程)
//              request_cancel() 只中断在跑, 不丢挂起
//              drain()          等到槽空且不在跑 (挂起的跑完)
//              start() / stop() 起 / 停线程 (幂等); 挂起件跨 stop 存活, 下次 start 续跑
//   worker:    摘最新件 → run(件); 有进度面的由骨架报 board().begin(kStart) …… board().end(完成?)
//
// Derived 提供:
//   static constexpr const char *kName;   线程名 (profiler)
//   run(Req &req)                         有进度面: bool (false = 取消: 在抢任务处查 cancel_ 放弃) ⇄ 无进度面: void
//   Progress &board();                    继承 Progress 即用自身; 持有外部进度面才另写 (流式分析 / K 线 / 订单流)
//   static constexpr Phase kStart;        起始阶段 (随进度面)
//   ~Derived() { stop(); }                先停线程再拆成员 (worker 正用着它们)
// 生命周期二选一: 随对象 (ctor start / dtor stop) 或随任务 (UI 输入就绪 start(), 流式分析)
// worker 私有常驻件 (reader / 缓冲 / 线程池) 是 Derived 的成员, 只 worker 线程碰.
// ============================================================================
template <class Derived, class Req>
class Service {
public:
  Service() = default;
  ~Service() { assert(!thread_.joinable() && "Derived 析构须先 stop: worker 还在用派生类成员"); }
  Service(const Service &) = delete;
  Service &operator=(const Service &) = delete;

  void start() {
    if (thread_.joinable())
      return;
    stop_ = false;
    thread_ = std::thread(&Service::loop, this);
  }
  void stop() {
    if (!thread_.joinable())
      return;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      stop_ = true;
      cancel_.store(true, std::memory_order_relaxed);
    }
    cv_.notify_all();
    thread_.join();
  }

  void request(Req req) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      pending_ = std::move(req);
      cancel_.store(true, std::memory_order_relaxed);
    }
    cv_.notify_all();
  }
  void request_cancel() { cancel_.store(true, std::memory_order_relaxed); }
  void drain() {
    assert(thread_.joinable() && "drain 须在线程起着时");
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait(lock, [&] { return !pending_ && !running_; });
  }

  bool is_running() const { return thread_.joinable(); }

protected:
  Progress &board()
    requires std::is_base_of_v<Progress, Derived>
  { return static_cast<Derived &>(*this); }

  std::atomic<bool> cancel_{false};

private:
  void loop() {
    TRACE_THREAD(Derived::kName);
    Derived &d = static_cast<Derived &>(*this);
    while (true) {
      std::optional<Req> req;
      {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [&] { return stop_ || pending_.has_value(); });
        if (stop_)
          return;
        req.swap(pending_);
        running_ = true;
        cancel_.store(false, std::memory_order_relaxed); // 与摘取同临界区: 摘后到的新件必能取消本轮
      }
      if constexpr (requires { d.board(); }) {
        Progress &p = d.board();
        p.begin(Derived::kStart);
        p.end(d.run(*req));
      } else {
        static_assert(std::is_void_v<decltype(d.run(*req))>, "run 返回 bool 的须有进度面 board()");
        d.run(*req);
      }
      {
        std::lock_guard<std::mutex> lock(mutex_);
        running_ = false;
      }
      cv_.notify_all();
    }
  }

  std::thread thread_;
  std::mutex mutex_;
  std::condition_variable cv_; // worker: 有件 / 停 ⇄ drain: 槽空且不在跑
  std::optional<Req> pending_;
  bool running_ = false, stop_ = false;
};

// ---- 整件发布 = Published + shared_ptr res (服务自身, 或一服务多路时各路一份 Latest<T>) ----
template <class T>
struct Latest : Published {
  std::shared_ptr<const T> res; // 空 = 未发布; 新的到了整体换, 在途时旧的照留
  void post(std::shared_ptr<const T> r) {
    edit([&] { res = std::move(r); });
  }
};

// ---- 算不了也发一件: 结果带回原请求 (身份 = gen + 键) + 原因 lack (空 = 有结果); run 里 reply(*this, req, 原因) ⇄ reply(*this, req, {}, 结果) 收尾 ----
template <class Req>
struct Reply {
  Req req;
  std::string lack;
};
template <class T, class Req>
bool reply(Latest<T> &to, const Req &req, std::string lack, std::shared_ptr<T> out = nullptr) {
  if (!out)
    out = std::make_shared<T>();
  out->req = req, out->lack = std::move(lack);
  to.post(std::move(out));
  return true;
}

// ---- GUI 侧两件 ----
// 最新发布: 持锁拷 shared_ptr 即放锁 (不拷内容)
template <class Service>
auto latest(Service &service) {
  std::lock_guard<std::mutex> lock(service.mutex);
  return service.res;
}
// 上次发出的请求: 内容 (除 gen) 变或从未发过才发, gen +1 (结果的 gen 对上 = 是它的)
template <class Req>
struct Sent {
  Req req{};
  template <class Service>
  void send(Service &service, Req r) {
    r.gen = req.gen;
    if (req.gen && r == req)
      return;
    r.gen = req.gen + 1;
    req = r;
    service.request(std::move(r));
  }
};

} // namespace base
