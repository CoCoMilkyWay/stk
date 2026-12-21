#pragma once

// 脱离线程的核 Detached (券商刷新 live::Broker / 下单盘口流 live::app::QuoteFeed / 客户端画面与透传 live::gui::TabClientState 同一份):
//   核派生自它, 线程经 detach 持核的 shared_ptr (主对象先没了也不悬空); 主对象析构只 halt = 置停 + 唤醒,
//   在途的一问做完即退, 不 join (券商客户端 / 新浪的一问可能卡到超时, 不拖住界面)
//   mu / cv / stop 归它: 各线程的等待谓词一律先看 stop; 核另有自己的条件变量的, halt 后由主对象一并唤醒
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

namespace base {

struct Detached {
  mutable std::mutex mu;
  std::condition_variable cv;
  bool stop = false;

  void halt() {
    {
      std::lock_guard lk(mu);
      stop = true;
    }
    cv.notify_all();
  }
  bool stopped() const {
    std::lock_guard lk(mu);
    return stop;
  }
};

// 起一条脱离线程跑 fn(核); 核不必派生 Detached (跑完一件即退的线程不必停: 实盘事务 live::app::LiveHub)
template <class C, class Fn>
void detach(const std::shared_ptr<C> &c, Fn fn) {
  std::thread([c, fn = std::move(fn)]() mutable { fn(*c); }).detach();
}

} // namespace base
