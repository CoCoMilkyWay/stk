// FactorWorker — 因子服务异步线程骨架 FactorWorker (Factors / Inspect / Portfolio 共用):
//   计算请求 flow() (本服务的取消 / 进度 / 优先级; 作业逐核自取句柄) / 计算句柄 lease() (按优先级排计算权; 取消即不成) + 统一中断收尾 settle(Rc).
#pragma once

#include "alpha/factors/Load.hpp"
#include "lib/base/thread/Service.hpp"

#include <mutex>
#include <string>

namespace alpha::app {

template <class D, class Req, class Pub = base::Published> // Pub = 发布面: 各自持锁改的 Published ⇄ 整件发布 Latest<T>
class FactorWorker : public base::Service<D, Req>, public Pub {
public:
  std::string msg; // 本轮说明 (UI 持 mutex 读)

protected:
  explicit FactorWorker(factors::Prio prio) : prio_(prio) {}
  base::Progress &board() { return *this; }
  factors::FactorFlow flow() { return factors::FactorFlow(this->cancel_, board(), prio_); }
  factors::Lease lease() { return factors::Lease(flow()); }
  bool settle(factors::Rc rc) {
    if (!factors::aborted(rc))
      return true;
    if (rc == factors::Rc::Stale) {
      std::lock_guard<std::mutex> lock(this->mutex);
      msg = factors::kStaleMsg;
    }
    return false;
  }

private:
  const factors::Prio prio_;
};

} // namespace alpha::app
