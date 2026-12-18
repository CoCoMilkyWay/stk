// Tab Compute - 特征计算面板: 库表 (一行一池, 每池各档一库) + 核布局 + Rebuild / Append / 删除 + 进度 (Prefetch + TS + CS + IO workers)
#pragma once

#include "app/compute/ComputeHub.hpp"

namespace state {
struct SharedData;
}

namespace compute::gui {

void RenderTabCompute(app::ComputeHub &hub, state::SharedData &data, app::LibSide side);

} // namespace compute::gui
