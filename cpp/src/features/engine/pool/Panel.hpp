#pragma once
// pool — 池日频面板: 本库 A 轴 + 逐日成员 (PIT) + 轴外; 两档库 Meta 的 cs_valid 数据源, 每池同一形状. 与 fund::Panel (基本面日频面板) 对仗.
//
//   每库一份, 成员沿库树自上游来 (features/engine/store/file/Lib.hpp lib_parent):
//   逐日成员 (第 D 日, 只是 (资产, 日) 的 bool; 各层同一成员, 整日常量, 含 L_1day):
//     all 定轴库   = 当日活跃 (fund::Panel::live, D 日盘前态; 与 Fund live 口同一份)
//     子池定轴库   = 上游 all Bar 库的选股表 (features/engine/pool/Select.hpp Picks): 池参数 (features/engine/schema/Pool.hpp) 在 D 之前的
//                    调仓行 (日频 = D−1, 周频 = 上周末个交易日) 收盘选出的成员; D 收盘行不读: 切片按次日 (D+1) 停牌 / ST 判, D 收盘建仓时尚不可知 (前视)
//     随轴库 (Lob) = 上游同池定轴库 D 的 L_1day 行 cs_valid (即上游那份面板写下的成员位), 经读端 Source 同一投影读 (level_asof)
//     上游轴外 = 不在池
//   自然轴 = 本库本该有的 A 轴 (全局 id 升序): all 定轴库 = 全部标的 (asset_axis 全轴); 其余 = dates 内进过池的
//     (随轴库只看自己的日期段 ⇒ 轴 ⊆ 同池定轴库轴)
//   axis() = 旧清单轴 (续算冻结) 或自然轴 (全量). 张量列 / 落盘 / 读端都按它; 轴上资产在区间内全程算 TS, 区间内日后进池不用补历史
//   outside() = 旧清单轴外 ∪ 自然轴 \ axis() (UI 提示; 何时改轴由用户定: 全量重算本库即并入)
//   in_pool(sub, D) → core::Cs 成员行 → MetaTracker → cs_valid
#include "data/engine/fund/Axis.hpp"         // PoolAxis
#include "features/engine/schema/Schema.hpp" // LibId
#include "lib/base/time/Date.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <vector>

namespace features::store {

struct Lib;

} // namespace features::store

namespace features::fund {

class Panel;

} // namespace features::fund

namespace features::pool {

// all.bar 的临时日 (实盘日内特征库: 库末日之后已收整日、不入库的交易日, 接在其已落盘日之后; features/engine/compute/intraday/Bar.hpp):
//   row(日, 列) = 该日 L_1day 行 (唯一有效行) 列 col 的全轴 [A]; 选股 (pool/Select.hpp picks_at) 读源行时与盘上日一视同仁
struct Tmp {
  std::vector<base::Ymd> dates; // 升序
  std::function<const FeatureFloat *(base::Ymd, size_t)> row;
  bool has(base::Ymd d) const { return std::binary_search(dates.begin(), dates.end(), d); }
};

class Panel {
public:
  // 库 lib 在 dates (管线日期轴; 实盘 = 临时整日 + 今天) 上的面板; old = 旧清单 (续算 / 实盘) 或未建库 (全量). fund 须已 build 覆盖 dates (all 定轴库的成员)
  //   tmp = 实盘 (子池定轴库): 上游 all.bar 的临时日 (逐日只读源行, 不建全史选股表; 可无临时日)
  // 上游未就绪 / 随轴库: D 不在上游日期轴或未落盘 / 子池定轴库: D−1 未落盘 (也不是临时日) / 上游判废 → assert; 自然轴为空 → assert; 随轴库的轴不在上游清单轴内 → assert
  //   (D 在上游日期轴上是回测规划的不变式, 见 lib_run; 实盘的临时日在其外, 由 intraday::Bar::why 核)
  static Panel build(LibId lib, const fund::Panel &fund, std::span<const base::Ymd> dates, const store::Lib &old, const Tmp *tmp = nullptr);

  const data::fund::PoolAxis &axis() const { return axis_; }
  const std::vector<uint32_t> &outside() const { return outside_; } // 轴外 (全局 id 升序)
  const std::vector<base::Ymd> &dates() const { return dates_; }    // = build 的 dates
  // 第 D 日成员位 [axis().size()] / 单格. D 不在 dates() → assert
  const uint8_t *row(base::Ymd d) const;
  bool in_pool(size_t sub, base::Ymd d) const;
  bool in_pool_at(size_t sub, size_t date_idx) const {
    assert(date_idx < dates_.size() && sub < axis_.size());
    return member_[date_idx * axis_.size() + sub] != 0;
  }

private:
  std::vector<base::Ymd> dates_;
  data::fund::PoolAxis axis_;
  std::vector<uint8_t> member_; // [date_i * axis_.size() + sub]
  std::vector<uint32_t> outside_;
};

} // namespace features::pool
