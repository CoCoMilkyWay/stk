// TabNodeTime — 节点用时 (NodeTime 页): 当前库 output/run/features/<池>/<档>/node_time.json 按节点文件归并成堆叠条
//   作用域条与 Table 页同一份 (Selection.hpp render_scope)
#pragma once

namespace state {
struct SharedData;
}

namespace features::gui {

struct Selection;

void render_tab_node_time(state::SharedData &data, Selection &sel);

} // namespace features::gui
