#include "shared/app/PoolOrder.hpp"
#include "features/engine/schema/Pool.hpp"
#include "features/engine/store/file/Lib.hpp" // pool_ids / pool_def / kPinnedPools
#include "lib/base/container/Reorder.hpp"
#include "lib/base/thread/Epoch.hpp"
#include "shared/app/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <vector>

namespace state {

namespace {
// 池表的待生效序 (PoolId 列, [0, kPinnedPools) = all / 全A 两池恒在首): 调序即写 pools.json, 新序到换页的进程内重启才生效 (PoolId / 库号 / 篮子线随之重排);
// 本代内各池列表按它画, 拖动下标 = 它的位置
struct PoolOrder {
  std::vector<features::PoolId> ids;
  PoolOrder() {
    for (const features::PoolId p : features::pool_ids())
      ids.push_back(p);
  }
};
std::vector<features::PoolId> &pending_order() {
  static base::Epochal<PoolOrder> o;
  return o.get().ids;
}
} // namespace

const std::vector<features::PoolId> &pool_order() { return pending_order(); }

int pool_rank(features::PoolId p) {
  const std::vector<features::PoolId> &o = pool_order();
  return static_cast<int>(std::ranges::find(o, p) - o.begin());
}

// 待生效序按 m 移一池 (下标 = pool_order 的位置; 钉住的池在表首不动) → 写 pools.json; 进程内重启推迟到换页 (排回原序则不重启)
void move_pool(state::SharedData &data, const base::Move &m) {
  assert(m.from >= features::store::kPinnedPools && m.to >= features::store::kPinnedPools && "all / 全A 钉在池表首");
  std::vector<features::PoolId> &o = pending_order();
  base::apply_move(o, m);
  std::vector<features::pool::Spec> v;
  for (const features::PoolId p : o)
    if (p != features::kAllPool)
      v.push_back(features::store::pool_def(p).spec);
  features::pool::save_pools(v);
  data.reinit.on_leave = !std::ranges::is_sorted(o);
  data.reinit.online = false;
}

} // namespace state
