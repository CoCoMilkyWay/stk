// 当日一路的骨架 Route<Derived, Pub> (A 股 StockRoute ⇄ 外盘 ForeignRoute 同一份; 两路见 Quote.hpp RouteId):
//   快照: 各批一线程同一节拍 snapping (取一批 → 并入 → 睡到下一拍); 盘口快照一律经代理池 (IpPool.hpp, 两路同一出口):
//     没取到不退避, 隔 timing::kAgain 再问 (坏出口由池换); kick = 界面手动 / 池换了出口 (start 即登记, halt 即撤): 立即再取;
//     各批末次取到的时刻在骨架 (状态的 oldest / stall 与逐批的停滞 stalled 由此出, 同一判据);
//   取数线程只经 edit 改: 持 mu_ 并入、记脏 (dirty_), 随即 post 状态、唤醒发布线程, 从不等合成;
//   发布线程 (start 起) 有变 (Derived::stale) 即调 Derived::publish: 持 mu_ 只拷出变了的, 合成不持 mu_, 末了 put 换上末份;
//     两次之间至少 kPubGap, 催发 (rush_) 不等; publish 只在发布线程 (或 start 之前) 调 ⇒ 跨轮合成状态归它独占;
//   状态 = 骨架段 (停滞判据 / 快照末次取到 / 盘上缓存 disk_) + 本路段 (Derived::state), 副本写进 pub_mu_, GUI 取状态 / 末份都不碰 mu_;
//   各线程的节拍间歇一律 nap (停即醒)
// Derived 提供 (缺一编译错):
//   static constexpr const char *kPubName;     发布线程名 (profiler)
//   std::chrono::seconds tick() const;          此刻的快照节拍 (持 mu_; 可看本路状态: 盘外收完即睡到下一段开)
//   bool stale() const;                         有变待发布 (持 mu_)
//   void state(RouteStatus &s) const;           填状态的本路段 (持 mu_)
//   void publish();                             不持 mu_ 调: 有变 → 一份 Pub (put)
//   ~Derived() { halt(); 再收派生的线程 }   先停发布线程再拆成员 (它正用着)
#pragma once

#include "lib/base/log/Profiler.hpp"
#include "market/engine/quote/base/Quote.hpp" // RouteStatus
#include "market/engine/quote/base/Timing.hpp"
#include "market/engine/quote/route/IpPool.hpp"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace market::quote {

template <class Derived, class Pub>
class Route {
public:
  static constexpr int kPubGap = 1; // 两次发布的最小间隔 [s]

  Route(const Route &) = delete;
  Route &operator=(const Route &) = delete;

  std::shared_ptr<const Pub> read(RouteStatus &status) const {
    std::lock_guard<std::mutex> lock(pub_mu_);
    status = status_;
    return pub_;
  }
  // 立即再取 (界面的刷新 / 池换了出口; 任意线程): 各批快照即刻再取一拍
  void kick() {
    {
      std::lock_guard<std::mutex> lock(mu_);
      ++kicks_;
    }
    rest_.notify_all();
  }

protected:
  using Clock = std::chrono::steady_clock;

  Route() = default;
  ~Route() { assert(!thread_.joinable() && "Derived 析构须先 halt: 发布线程还在用派生类成员"); }

  // 快照 snaps 批 (各批末次取到 = 此刻起), 发首份状态, 在代理池登记 (换了出口即 kick), 起发布线程; 快照线程之前调
  void start(size_t snaps) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      seen_.assign(snaps, Clock::now());
      post();
    }
    ear_ = ip_pool().listen([this] { kick(); });
    thread_ = std::thread(&Route::publisher, this);
  }
  void halt() {
    ip_pool().unlisten(ear_);
    {
      std::lock_guard<std::mutex> lock(mu_);
      stop_ = true;
    }
    wake_.notify_all(), rest_.notify_all(), cv_.notify_all();
    thread_.join();
  }
  // 补根线程共用一个扫描时刻。持锁取任务, 出锁才联网。
  template <class Scan, class Ready>
  bool wait_fill(std::unique_lock<std::mutex> &lock, int poll, Scan scan, Ready ready) {
    while (!stop_) {
      if (const auto now = Clock::now(); now >= scan_) {
        scan_ = now + std::chrono::seconds(poll);
        scan();
        post();
      }
      if (ready())
        return true;
      cv_.wait_until(lock, scan_);
    }
    return false;
  }
  // 改: 持 mu_ 调 f (并入 / 记脏 / 催发), 再 post 状态、唤醒发布线程; 返回 = 未停 (停了不调 f). 不持 mu_ 调
  template <class F>
  bool edit(F &&f) {
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (stop_)
        return false;
      f();
      post();
    }
    wake_.notify_one();
    return true;
  }
  // 节拍间歇: 睡到 until (停 / woke() 即醒; woke 持 mu_ 调, 醒它的一方 rest_.notify_all); 返回 = 停了. 不持 mu_ 调
  template <class W = bool (*)()>
  bool nap(Clock::time_point until, W woke = [] { return false; }) {
    std::unique_lock<std::mutex> lock(mu_);
    rest_.wait_until(lock, until, [&] { return stop_ || woke(); });
    return stop_;
  }
  // 快照第 k 批的线程体: 一拍 = fetch() 不持锁取一批 (nullopt = 这一拍没有) → edit: 取到即 take(批) 并记本批取到 →
  //   睡到拍起 + tick() (并入之后定); 没取到 = 隔 timing::kAgain; kick 即醒 (woke 同 nap)
  template <class Fetch, class Take, class W = bool (*)()>
  void snapping(size_t k, Fetch &&fetch, Take &&take, W woke = [] { return false; }) {
    uint64_t kicks = 0; // 本批已应过的 kick
    while (true) {
      const Clock::time_point t0 = Clock::now();
      auto got = fetch();
      std::chrono::seconds gap{};
      if (!edit([&] {
            if (got) {
              take(*got);
              seen_[k] = Clock::now();
            }
            kicks = kicks_;
            gap = got ? self().tick() : std::chrono::seconds(timing::kAgain);
          }) ||
          nap(t0 + gap, [&] { return kicks != kicks_ || woke(); }))
        return;
    }
  }
  // 停滞判据: 快照末次取到距今超 节拍 + timing::kStall (持 mu_ 调); 第 k 批停滞 stalled ⇄ 状态的停滞 (= 有一批停滞) 同一判据
  std::chrono::seconds stall() const { return std::chrono::seconds(timing::kStall) + self().tick(); }
  bool stalled(size_t k) const { return Clock::now() - seen_[k] > stall(); }
  // 状态副本 → status (持 mu_ 调)
  void post() {
    RouteStatus s{.stall = static_cast<int>(stall().count()), .oldest = *std::ranges::min_element(seen_), .disk = disk_};
    self().state(s);
    std::lock_guard<std::mutex> lock(pub_mu_);
    status_ = std::move(s);
  }
  // 只有发布线程写 pub_, 读上一份不必再锁。
  const std::shared_ptr<const Pub> &previous() const { return pub_; }
  void put(std::shared_ptr<const Pub> p) {
    std::lock_guard<std::mutex> lock(pub_mu_);
    pub_.swap(p);
  }

  mutable std::mutex mu_;
  std::condition_variable rest_; // 各线程的节拍间歇: 停 / 提前醒
  std::condition_variable cv_;   // 补根线程: 到点 / 可取 / 停
  bool stop_ = false;
  bool dirty_ = false; // 上次发布后有变
  bool rush_ = false;  // 催发: 有变即发, 不等 kPubGap
  RouteDisk disk_;     // 盘上缓存 (派生落盘时记)

private:
  const Derived &self() const { return static_cast<const Derived &>(*this); }
  void publisher() {
    TRACE_THREAD(Derived::kPubName);
    Derived &d = static_cast<Derived &>(*this);
    Clock::time_point next = Clock::now(); // 下一次可发布的最早时刻
    while (true) {
      {
        std::unique_lock<std::mutex> lock(mu_);
        wake_.wait(lock, [&] { return stop_ || d.stale(); });
        wake_.wait_until(lock, next, [&] { return stop_ || rush_; });
        if (stop_)
          return;
        rush_ = false;
      }
      next = Clock::now() + std::chrono::seconds(kPubGap);
      d.publish();
    }
  }

  std::condition_variable wake_; // 发布线程: 有变待发布 / 催发 / 停 (mu_)
  Clock::time_point scan_{};
  std::vector<Clock::time_point> seen_; // [快照批] 末次取到的本机时刻 (mu_)
  uint64_t kicks_ = 0;                  // 累计 kick 次数 (mu_; 各批快照线程比对自己应过的)
  int ear_ = -1;                        // 在代理池的登记
  mutable std::mutex pub_mu_;           // 以下: GUI 取
  RouteStatus status_;
  std::shared_ptr<const Pub> pub_;
  std::thread thread_;
};

} // namespace market::quote
