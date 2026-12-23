// Alpha→Operators: OpTable 全部算子一张表. 静态列 = 表属性, 动态列 = worker 逐行发布的三后端耗时
// (stream 为 golden; cpu / gpu 没过对拍就以红色 error + Δ 顶替时间, 过了但比上游慢则 ms 标红).
// 顶部一行参数 + Run / Cancel. 表的快照 (operators.json) 归服务: 构造即载入, 每轮结束落盘.
#pragma once

#include "alpha/app/service/OperatorsService.hpp"

#include <cstdint>

namespace alpha::gui {

struct TabOperatorsState {
  app::OperatorsRequest req; // 页面正在编辑的参数 (Run 时快照给 service)
  // 表列宽贴合: 发布代变了 (限速) → 连发几帧 TableSetColumnWidthAutoAll (对仗 TabTable)
  uint64_t fit_epoch = ~0ull;
  double fit_last_time = 0.0;
  int fit_frames = 0;
};

// 运行 / 停止就地转成 service 调用
void render_tab_operators(app::OperatorsService &service, TabOperatorsState &ui);

} // namespace alpha::gui