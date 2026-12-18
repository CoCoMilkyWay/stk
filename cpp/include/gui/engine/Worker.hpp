// Worker — 因子服务异步线程骨架 FactorWorker (Factors / Inspect / Portfolio 共用):
//   计算请求 flow() (本服务的取消 / 进度 / 优先级; 作业逐核自取句柄) / 计算句柄 lease() (按优先级排计算权; 取消即不成) + 统一中断收尾 settle(Rc).
#pragma once

#include "gui/engine/Load.hpp"
#include "gui/util/Service.hpp"

#include <mutex>
#include <string>

namespace GUI::Engine {

template <class D, class Req, class Pub = Published> // Pub = 发布面: 各自持锁改的 Published ⇄ 整件发布 Latest<T>
class FactorWorker : public Service<D, Req>, public Pub {
public:
  std::string message; // 本轮说明 (UI 持 mutex 读)

protected:
  explicit FactorWorker(Prio prio) : prio_(prio) {}
  Progress &board() { return *this; }
  FactorFlow flow() { return FactorFlow(this->cancel_, board(), prio_); }
  Lease lease() { return Lease(flow()); }
  bool settle(Rc rc) {
    if (!aborted(rc))
      return true;
    if (rc == Rc::Stale) {
      std::lock_guard<std::mutex> lock(this->mutex);
      message = kStaleMsg;
    }
    return false;
  }

private:
  const Prio prio_;
};

} // namespace GUI::Engine
