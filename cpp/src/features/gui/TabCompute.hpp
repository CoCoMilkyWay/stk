// TabCompute — 特征计算面板: 库表 (一行一池, 每池各档一库) + 核布局 + 重建 / 续算 / 删库 + 进度 (Prefetch + TS + CS + IO workers)
#pragma once

#include "features/app/compute/FeaturesHub.hpp"

namespace state {
struct SharedData;
}

namespace features::gui {

void render_tab_compute(app::FeaturesHub &hub, state::SharedData &data, app::LibSide side);

} // namespace features::gui
