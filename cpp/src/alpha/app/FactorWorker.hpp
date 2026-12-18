// Worker — 因子服务异步线程骨架 FactorWorker (Factors / Inspect / Portfolio 共用):
//   计算请求 flow() (本服务的取消 / 进度 / 优先级; 作业逐核自取句柄) / 计算句柄 lease() (按优先级排计算权; 取消即不成) + 统一中断收尾 settle(Rc).
#pragma once

#include "alpha/engine/Load.hpp"
#include "base/Service.hpp"

#include <mutex>
#include <string>

namespace alpha::app {

template <class D, class Req, class Pub = base::Published> // Pub = 发布面: 各自持锁改的 Published ⇄ 整件发布 Latest<T>
class FactorWorker : public base::Service<D, Req>, public Pub {
public:
  std::string message; // 本轮说明 (UI 持 mutex 读)

protected:
  explicit FactorWorker(engine::Prio prio) : prio_(prio) {}
  base::Progress &board() { return *this; }
  engine::FactorFlow flow() { return engine::FactorFlow(this->cancel_, board(), prio_); }
  engine::Lease lease() { return engine::Lease(flow()); }
  bool settle(engine::Rc rc) {
    if (!engine::aborted(rc))
      return true;
    if (rc == engine::Rc::Stale) {
      std::lock_guard<std::mutex> lock(this->mutex);
      message = engine::kStaleMsg;
    }
    return false;
  }

private:
  const engine::Prio prio_;
};

} // namespace alpha::app
