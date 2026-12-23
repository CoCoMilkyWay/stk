#pragma once

#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/read/Catalog.hpp"
#include <cstdint>
#include <vector>

namespace features::store {

class Reader;
struct Readers;

// ---- 读取范围: 库集 = 主库 + 各列所在库 (多池 / 跨档一视同仁; 资产不在列所在库 / 该库这天没落盘 = 无源), 余库空 ----
inline constexpr LibId kAutoMain = UINT8_MAX; // 主库 = 列所在库里池轴最短者 (子池优先: all 的列旁读, 池外格不算)
// 日轴: 段序 / 承接日取哪些库的落盘日
enum class DayAxis : uint8_t { Main,    // 主库日期轴首尾 × 主库 (流式分析: 主库日 = 样本日, 余库只旁读)
                               Union }; // 各库日期轴首尾 × 库集并集 (OrderFlow: 各库自画自的, 叠加)
struct ReadScope {
  std::vector<base::Ym> months; // 升序 (日轴区间覆盖的月); 库集任一未建 → 空
  LibId main = kAllBar;         // 主库: A 轴 (池轴) / K 线等主库列
  LibMask days = 0;             // 日轴库集 (DayAxis 定): 这些库落盘日的并集
  data::fund::PoolAxis axis;    // A 轴 (平面资产维, 槽位 → 全局 id): 主库轴, 或指定资产 (OrderFlow 单资产)
  Catalog libs;
  PerLib<std::vector<uint32_t>> to; // A 轴 a → 该库轴下标 (kAbsent = 不在该库轴); 与 A 轴同轴的库空

  bool has(LibId l) const { return !libs[l].dir.empty(); } // 在库集内
  const Lib &lib() const { return libs[main]; }
  PerLib<size_t> sizes() const;                            // 各库的池轴长 (源暂存按源库开)
  Readers readers(const PerLib<const Reader *> &fr) const; // fr: 库集各库 reader (LibReaders::ptr)
};

} // namespace features::store
