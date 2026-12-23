#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace data::fund {

// ============================================================================
// PoolAxis — 特征库的 A 轴 (池轴)
//
// ids = 池内资产在全局轴上的下标 (升序去重), hash = 按池轴顺序对码表做同一条码表链 (axis_chain).
// 写端规划 (池的自然轴 / 冻结轴, 见 features/engine/pool/Panel.hpp; all 全轴的 hash == asset_axis().hash_at(size), 同一条链的前缀值)
// 后码表落库清单 (见 store/file/Lib.hpp), 读端从清单重建同一池轴. 特征文件头存 (A_sub, hash), 不符 = 库内文件与清单
// 不一致 → 读端删库判废, 等重算 (见 store::Reader).
//
// 整条特征管线 (日环 / 落盘 / 读端 / Distribution / Transform / OrderFlow 特征读)
// 一律用池轴下标 (sub); 需要查 items/码表/行业等全局资源时经 global() 映射.
// ============================================================================
struct PoolAxis {
  std::vector<uint32_t> ids; // sub → global (升序去重, 非空)
  std::uint64_t hash = 0;    // 池轴码表累积 hash (特征文件头校验值)

  std::size_t size() const { return ids.size(); }
  uint32_t global(std::size_t sub) const {
    assert(sub < ids.size() && "PoolAxis::global: 池轴下标越界");
    return ids[sub];
  }
  // global → sub (二分); 不在池轴内返回 size()
  std::size_t sub_of(uint32_t global_id) const {
    const auto it = std::lower_bound(ids.begin(), ids.end(), global_id);
    return (it != ids.end() && *it == global_id) ? static_cast<std::size_t>(it - ids.begin()) : ids.size();
  }
};
// sub 的资产全在 sup 上 (两轴升序)
inline bool axis_within(const PoolAxis &sub, const PoolAxis &sup) { return std::ranges::includes(sup.ids, sub.ids); }

// 池轴: ids 须升序去重且在全局轴内 (assert), hash 按池轴序走码表链
PoolAxis pool_axis(std::vector<uint32_t> ids);

} // namespace data::fund
