// 当日一路的骨架 Route<Derived, Pub> (A 股 StockService ⇄ 外盘 ForeignService 同一份; 两路见 Quote.hpp RouteId):
//   取数线程持 mu_ 只并入、记脏 (dirty_)、唤醒发布线程 (wake_), 从不等合成;
//   发布线程 (随对象, start 起) 有变 (Derived::stale) 即调 Derived::publish: 持 mu_ 只拷出变了的, 合成不持 mu_, 末了 put 换上末份; 两次之间至少 kPubGap;
//   状态随改动持 mu_ 调 post: 副本 (Derived::state) 写进 pub_mu_, GUI 取状态 / 末份都不碰 mu_; 各线程的节拍间歇一律 nap (停即醒)
// Derived 提供 (缺一编译错):
//   static constexpr const char *kPubName;  发布线程名 (profiler)
//   bool stale() const;                      有变待发布 (持 mu_)
//   FeedStatus state() const;                状态 (持 mu_; post 的副本)
//   void publish();                          不持 mu_ 调: 有变 → 一份 Pub (put)
//   ~Derived() { halt(派生的条件变量…); 再收派生的线程 }   先停发布线程再拆成员 (它正用着)
#pragma once

#include "gui/quote/Quote.hpp" // FeedStatus
#include "misc/profiler.hpp"

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

namespace GUI::Quote {

template <class Derived, class Pub>
class Route {
public:
  static constexpr int kPubGap = 1; // 两次发布的最小间隔 [s]
  static constexpr int kStall = 15; // 快照距今超 节拍 + 此 [s] 即算停滞 (FeedStatus::stall; 界面告警)

  Route(const Route &) = delete;
  Route &operator=(const Route &) = delete;

  FeedStatus status() const {
    std::lock_guard<std::mutex> lock(pub_mu_);
    return status_;
  }
  // 末份; 空 = 尚未发布
  std::shared_ptr<const Pub> latest() const {
    std::lock_guard<std::mutex> lock(pub_mu_);
    return pub_;
  }

protected:
  Route() = default;
  ~Route() { assert(!thread_.joinable() && "Derived 析构须先 halt: 发布线程还在用派生类成员"); }

  void start() { thread_ = std::thread(&Route::publisher, this); }
  // 停: 置 stop_, 唤醒发布 / 节拍间歇 / 派生的各条件变量 cv, 收发布线程 (派生的线程由派生随后收)
  template <class... Cv>
  void halt(Cv &...cv) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      stop_ = true;
    }
    wake_.notify_all(), rest_.notify_all(), (cv.notify_all(), ...);
    thread_.join();
  }
  // 节拍间歇: 睡到 until (停即醒); 返回 = 停了. 不持 mu_ 调
  bool nap(std::chrono::steady_clock::time_point until) {
    std::unique_lock<std::mutex> lock(mu_);
    return rest_.wait_until(lock, until, [&] { return stop_; });
  }
  // 状态副本 → status (持 mu_ 调)
  void post() {
    FeedStatus s = static_cast<const Derived &>(*this).state();
    std::lock_guard<std::mutex> lock(pub_mu_);
    status_ = std::move(s);
  }
  // 换上末份
  void put(std::shared_ptr<const Pub> p) {
    std::lock_guard<std::mutex> lock(pub_mu_);
    pub_ = std::move(p);
  }

  mutable std::mutex mu_;
  std::condition_variable wake_; // 发布线程: 有变待发布 / 停
  std::condition_variable rest_; // 各线程的节拍间歇: 停
  bool stop_ = false;
  bool dirty_ = false; // 上次发布后有变

private:
  void publisher() {
    TraceThread(Derived::kPubName);
    Derived &d = static_cast<Derived &>(*this);
    while (true) {
      {
        std::unique_lock<std::mutex> lock(mu_);
        wake_.wait(lock, [&] { return stop_ || d.stale(); });
        if (stop_)
          return;
      }
      const auto t0 = std::chrono::steady_clock::now();
      d.publish();
      if (nap(t0 + std::chrono::seconds(kPubGap)))
        return;
    }
  }

  mutable std::mutex pub_mu_; // 以下: GUI 取
  FeedStatus status_;
  std::shared_ptr<const Pub> pub_;
  std::thread thread_;
};

} // namespace GUI::Quote
