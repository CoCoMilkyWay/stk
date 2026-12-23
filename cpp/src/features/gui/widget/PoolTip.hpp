#pragma once

// 池列表公共件 (Beta Style / Risk / Compute, Alpha Factors / Inspect, Features, Agent, Market, 各页池下拉同一份):
//   悬停: 子池 = 首行 head, 其下逐维一行 维 | 取值 | 说明 (pool::detail; 不起作用的维灰)
//     列位与窗尺寸都按本帧内容现算 (不用表格 / 不等自适应): 切换悬停的池时窗当帧就是终尺寸, 不跳
//   调序: 各池列表按待生效序 (shared/app/PoolOrder.hpp pool_order) 画, 拖动 (shared/gui/widget/Reorder.hpp) 落定 → move_pool 改池表序
//   池下拉 (pool_items, 各页唯一一份): 有因子的池在前 (两组内各按待生效序); 行 = [两档库状态] + 池名 (Bar 库已建 = 绿, 可评估) + 对齐的因子数 (有 = 绿 / 无 = 灰) + [规范池名];
//     拖动的下标 = 待生效序的位置 (显示序分组不影响移动的语义); 行标 PoolMarks 在下拉打开时现数 (因子数的口径页面可换)

#include "features/engine/schema/Identity.hpp"
#include "features/engine/schema/Pool.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace features::gui {

void pool_tip(const pool::Spec &s, const std::string &head);

// 池表的池 p: all = 一句话, 子池 = 显示名 + 池名 + 逐维拆解
void pool_tip(PoolId p);

// 池下拉的行标: 因子数 (缺省 = 该池正式权重文件数, 各因子层之和; 页面可换成自己的口径, 如 Agent 的本层因子数) · 两档库已建 (Bar = 标签库在, 可评估)
//   现数只列目录 / 查清单在不在 (不解析清单): 下拉打开当帧现数也不卡
struct PoolMarks {
  std::vector<size_t> factors; // [PoolId]
  std::vector<uint8_t> bar;    // [PoolId]
  std::vector<uint8_t> lob;    // [PoolId]
};
PoolMarks pool_marks();
// 显示序: 有因子的池在前, 两组内各按待生效序
std::vector<PoolId> pool_shown(const PoolMarks &m);
// 行的列 (缺省 = 因子面板的版式: 池名 (Bar 库已建 = 绿) + 因子数)
struct PoolItems {
  bool tiers = false; // 行首两档库状态 bar lob (已建 = 绿; 此时池名不着色)
  bool code = false;  // 行末池名 (规范串, 灰)
};
// 打开的池下拉里的全部行 (m = 下拉打开时现数的行标); 返回点选的池 (无 = 空); 拖动落定 → move_pool
std::optional<PoolId> pool_items(state::SharedData &data, PoolId sel, const PoolMarks &m, const char *order_id, const PoolItems &how = {});
// 持久化作用域用池名, 不保存只在本次进程内有效的下标。
void pool_items(state::SharedData &data, std::string &name, const PoolMarks &marks, const char *order_id, const PoolItems &how = {});

} // namespace features::gui
