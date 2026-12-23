#pragma once

#include "data/engine/asset/Asset.hpp"
#include "data/engine/asset/Info.hpp"
#include "features/engine/schema/Feature.hpp"
#include "shared/app/Config.hpp"
#include "shared/app/Reinit.hpp"
#include "shared/app/TaskState.hpp"

#include <atomic>

namespace state {

struct SharedData {
  Config cfg;
  TaskState task_state;
  data::asset::Asset asset;
  data::asset::Info asset_info;
  features::Feature feature;

  Reinit reinit;
  std::atomic<bool> high_performance_mode{false}; // 编码 / 特征计算在飞 (各服务 run 首尾写), 渲染循环读以降帧率
};

} // namespace state
