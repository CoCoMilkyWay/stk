// CostService — Alpha→Cost 的单 worker: 训练成本模型 (alpha/cost/Fit.hpp: 本地逐笔日抽样 → 拟合) → 落盘 output/alpha/cost.json → 整件发布.
// 构造即载入盘上模型 (有则发布) 并起线程; 训练只经 request 手动触发, 新请求覆盖旧的 (lib/base/thread/Service.hpp).
#pragma once

#include "alpha/cost/Model.hpp"
#include "lib/base/thread/Service.hpp"

namespace alpha::app {

struct CostRequest {};

class CostService : public base::Service<CostService, CostRequest>, public base::Latest<cost::Model> {
  friend base::Service<CostService, CostRequest>;

public:
  static constexpr const char *kName = "CostWorker";
  CostService();
  ~CostService() { stop(); }

private:
  static constexpr base::Phase kStart = base::Phase::Loading;
  Progress &board() { return *this; }
  bool run(CostRequest &req);
};

} // namespace alpha::app
