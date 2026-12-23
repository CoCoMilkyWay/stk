// 池表的待生效序 (进程态): 各页池列表按它画, 调序即写 pools.json, 新序到换页的进程内重启才生效
#pragma once

#include "features/engine/schema/Identity.hpp"
#include "lib/base/container/Reorder.hpp"

#include <vector>

namespace state {

struct SharedData;

const std::vector<features::PoolId> &pool_order();
int pool_rank(features::PoolId p);

// 待生效序按 m 移一池 (下标 = pool_order 的位置; 钉住的池在表首不动) → 写 pools.json; 进程内重启推迟到换页 (排回原序则不重启)
void move_pool(state::SharedData &data, const base::Move &m);

} // namespace state
