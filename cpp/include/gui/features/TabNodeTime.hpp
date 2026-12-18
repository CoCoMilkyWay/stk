// TabNodeTime — 节点用时 (NodeTime 页): 当前库 output/run/features/<池>/<档>/node_time.json 按节点文件归并成堆叠条
//   作用域条与 Table 页同一份 (Common.hpp RenderScope)
#pragma once

namespace state {
struct SharedData;
}

namespace features::gui {

void RenderTabNodeTime(state::SharedData &data);

} // namespace features::gui
