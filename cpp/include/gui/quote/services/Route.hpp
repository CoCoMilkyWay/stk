// 当日一路的骨架 Route<Derived, Pub> (A 股 StockService ⇄ 外盘 ForeignService 同一份; 两路见 Quote.hpp RouteId):
//   快照: 各批一线程同一节拍 snapping (取一批 → 并入 → 睡到下一拍); 盘口快照一律经代理池 (IpPool.hpp, 两路同一出口):
//     没取到 = 开了池即隔 kRetryMin 再问 (坏出口由池换), 未开池 (直连) = 连败逐次翻倍退避, 至多 kRetryCap;
//     kick = 界面手动 / 池换了出口 (start 即登记, halt 即撤): 立即重试并清连败;
//     各批末次取到的时刻在骨架 (状态的 oldest / stall 由此出);
//   取数线程只经 edit 改: 持 mu_ 并入、记脏 (dirty_), 随即 post 状态、唤醒发布线程, 从不等合成;
//   发布线程 (start 起) 有变 (Derived::stale) 即调 Derived::publish: 持 mu_ 只拷出变了的, 合成不持 mu_, 末了 put 换上末份;
//     两次之间至少 kPubGap, 催发 (rush_) 不等; publish 只在发布线程 (或 start 之前) 调 ⇒ 跨轮合成状态归它独占;
//   状态 = 骨架段 (停滞判据 / 快照末次取到 / 盘上缓存 disk_) + 本路段 (Derived::state), 副本写进 pub_mu_, GUI 取状态 / 末份都不碰 mu_;
//   各线程的节拍间歇一律 nap (停即醒)
// Derived 提供 (缺一编译错):
//   static constexpr const char *kPubName;     发布线程名 (profiler)
//   static constexpr int kTick;                 盘中的快照节拍 [s] (直连时退避的起点)
//   std::chrono::seconds tick() const;          此刻的快照节拍 (持 mu_; 可看本路状态: 盘外收完即睡到下一段开)
//   bool stale() const;                         有变待发布 (持 mu_)
//   void state(RouteStatus &s) const;           填状态的本路段 (持 mu_)
//   void publish();                             不持 mu_ 调: 有变 → 一份 Pub (put)
//   ~Derived() { halt(派生的条件变量…); 再收派生的线程 }   先停发布线程再拆成员 (它正用着)
#pragma once

#include "gui/quote/Quote.hpp" // RouteStatus
#include "gui/quote/services/IpPool.hpp"
#include "misc/profiler.hpp"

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

namespace GUI::Quote {

template <class Derived, class Pub>
class Route {
public:
  static constexpr int kPubGap = 1;    // 两次发布的最小间隔 [s]
  static constexpr int kStall = 15;    // 快照距今超 节拍 + 此 [s] 即算停滞 (RouteStatus::stall; 界面告警)
  static constexpr int kRetryCap = 60; // 直连时一批连败的退避上限 [s] (新浪封 IP 时超时 / 403 / RST 都有; 封着还 3s 一打会续上封期)
  static constexpr int kRetryMin = 1;  // 开了代理池时没取到再问的间隔 [s] (无出口时请求即刻返回, 不空转)

  Route(const Route &) = delete;
  Route &operator=(const Route &) = delete;

  RouteStatus status() const {
    std::lock_guard<std::mutex> lock(pub_mu_);
    return status_;
  }
  // 手动重试 (界面的刷新; 任意线程): 各批快照即刻再取一拍, 连败退避清零
  void kick() {
    {
      std::lock_guard<std::mutex> lock(mu_);
      ++kicks_;
      std::ranges::fill(fails_, 0);
      post();
    }
    rest_.notify_all();
  }
  // 末份; 空 = 尚未发布
  std::shared_ptr<const Pub> latest() const {
    std::lock_guard<std::mutex> lock(pub_mu_);
    return pub_;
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
      fails_.assign(snaps, 0);
      post();
    }
    ear_ = ip_pool().listen([this] { kick(); });
    thread_ = std::thread(&Route::publisher, this);
  }
  // 停: 撤代理池的登记, 置 stop_, 唤醒发布 / 节拍间歇 / 派生的各条件变量 cv, 收发布线程 (派生的线程由派生随后收)
  template <class... Cv>
  void halt(Cv &...cv) {
    ip_pool().unlisten(ear_);
    {
      std::lock_guard<std::mutex> lock(mu_);
      stop_ = true;
    }
    wake_.notify_all(), rest_.notify_all(), (cv.notify_all(), ...);
    thread_.join();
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
  //   睡到拍起 + tick() (并入之后定); 没取到 = retry(连败); kick 即醒, 连败清零 (woke 同 nap)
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
            fails_[k] = got ? 0 : fails_[k] + 1;
            gap = got ? self().tick() : retry(fails_[k]);
          }) ||
          nap(t0 + gap, [&] { return kicks != kicks_ || woke(); }))
        return;
    }
  }
  // 状态副本 → status (持 mu_ 调)
  void post() {
    int back = 0; // 直连的退避 (开了池不退避: 恒 0)
    if (!ip_pool().on())
      for (const int f : fails_)
        if (f)
          back = std::max(back, static_cast<int>(retry(f).count()));
    RouteStatus s{.stall = kStall + static_cast<int>(self().tick().count()), .oldest = *std::ranges::min_element(seen_), .retry = back, .disk = disk_};
    self().state(s);
    std::lock_guard<std::mutex> lock(pub_mu_);
    status_ = std::move(s);
  }
  // 换上末份
  void put(std::shared_ptr<const Pub> p) {
    std::lock_guard<std::mutex> lock(pub_mu_);
    pub_ = std::move(p);
  }

  mutable std::mutex mu_;
  std::condition_variable rest_; // 各线程的节拍间歇: 停 / 提前醒
  bool stop_ = false;
  bool dirty_ = false; // 上次发布后有变
  bool rush_ = false;  // 催发: 有变即发, 不等 kPubGap
  RouteDisk disk_;     // 盘上缓存 (派生落盘时记)

private:
  const Derived &self() const { return static_cast<const Derived &>(*this); }
  // 一批连败 fails (> 0) 次后再取的间隔: 开了代理池 = kRetryMin; 直连 = kTick · 2^(fails − 1), 至多 kRetryCap
  static std::chrono::seconds retry(int fails) {
    return std::chrono::seconds(ip_pool().on() ? kRetryMin : std::min(Derived::kTick << std::min(fails - 1, 5), kRetryCap));
  }
  void publisher() {
    TraceThread(Derived::kPubName);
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

  std::condition_variable wake_;        // 发布线程: 有变待发布 / 催发 / 停 (mu_)
  std::vector<Clock::time_point> seen_; // [快照批] 末次取到的本机时刻 (mu_)
  std::vector<int> fails_;              // [快照批] 连败次数 (mu_; 退避 / 状态的 retry)
  uint64_t kicks_ = 0;                  // 累计 kick 次数 (mu_; 各批快照线程比对自己应过的)
  int ear_ = -1;                        // 在代理池的登记
  mutable std::mutex pub_mu_;           // 以下: GUI 取
  RouteStatus status_;
  std::shared_ptr<const Pub> pub_;
  std::thread thread_;
};

} // namespace GUI::Quote
