// CostService — Alpha→Cost 的单 worker: 训练成本模型 (cost/Fit.hpp: 本地逐笔日抽样 → 拟合) → 落盘 output/cost/model.json → 整件发布.
// 构造即载入盘上模型 (有则发布) 并起线程; 训练只经 Request 手动触发, 新请求覆盖旧的 (gui/util/Service.hpp).
#pragma once

#include "cost/Model.hpp"
#include "gui/util/Service.hpp"

namespace GUI::Alpha {

struct CostRequest {};

class CostService : public Service<CostService, CostRequest>, public Latest<cost::Model> {
  friend Service<CostService, CostRequest>;

public:
  static constexpr const char *kName = "CostWorker";
  CostService();
  ~CostService() { Stop(); }

private:
  static constexpr Phase kStart = Phase::Loading;
  Progress &board() { return *this; }
  bool run(CostRequest &req);
};

} // namespace GUI::Alpha
