// Axis — A 轴 append-only 注册表 (列序 = asset_id 的唯一真理)
//
// 背景: 特征库文件头只存 T/F/A 三个维度, 不存资产名单 — 列 → 资产的映射
//   完全靠 A 轴顺序. 一旦轴被重排 (例: 从有序名单重新生成), 全体列下标位移,
//   历史特征文件静默作废. 因此轴必须 append-only: 新上市只追加尾部.
//
// 一致性方案 (前缀累积 hash, O(1) 校验, 热路径零开销):
//   h[0]   = kAxisChain0
//   h[n]   = axis_chain(h[n-1], codes[n-1])
//   注册表落盘 count + assets + h[count]; load 时重算全量比对 → 注册表自身
//   损坏立刻暴露 (O(A) 一次, 微秒级).
//   特征文件头存 (A_file, h[A_file]) — hash 只依赖前 A_file 条, 所以追加新
//   资产不改变历史文件的校验值; 读文件时 O(1) 比对即可确认"这个文件的列序与
//   当前轴的前缀一致". asset_id 仍是纯数组下标, 计算路径不受任何影响.
//
// 注: orders 库 (日文件) 的目录同样按 A 轴下标寻址 (见
//   data/engine/orders/Day.hpp), 与特征库一起依赖 append-only.
#pragma once

#include "lib/base/hash/Hash.hpp"

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace data::fund {

// 码表链 (见文件头): 起点 kAxisChain0 (落进注册表 / 特征文件头 / 盘上缓存的指纹, 不可改), 逐条码接进 (段间分隔 base::hash::sep);
//   池轴 / 概念成分表同一条链
inline constexpr std::uint64_t kAxisChain0 = 1469598103934665603ULL;
inline std::uint64_t axis_chain(std::uint64_t h, std::string_view s) { return base::hash::sep(base::hash::fnv(h, s)); }

// ============================================================================
// AssetAxis
// ============================================================================
class AssetAxis {
public:
  // 落盘 output/data/fund/asset_axis.json — 与基本面同域, 因为轴由股票全量
  // 派生, 且必须活过特征库的任何清库 (轴丢了 append-only 保证就没了).
  static constexpr int kVersion = 1;

  // 注册表 → 内存. 文件不存在 → 空轴 (首次建库; 逐笔日文件已在则停下);
  // 存在 → 解析 + 重算累积 hash 与文件记录比对 (读不回 = 注册表损坏, 停下: 布局表属 State).
  void load();

  // 首见即追加尾部, 返回列下标; 已存在直接返回原下标 (永不重排/删除).
  std::size_t intern(const std::string &code_ex);

  // dirty 时原子写 (tmp + rename); 无变更则 no-op.
  void save() const;

  std::size_t size() const { return codes_.size(); }
  bool empty() const { return codes_.empty(); }

  // "000001.SZ"
  const std::string &code(std::size_t i) const;

  // 前 n 条的累积 hash (n ∈ [0, size()]); 特征文件头用 hash_at(A) 锁定列序.
  std::uint64_t hash_at(std::size_t n) const;

  // 查下标; 不存在返回 size() (= 无效)
  std::size_t find(const std::string &code_ex) const;

private:
  std::vector<std::string> codes_;
  std::unordered_map<std::string, std::size_t> index_;
  std::vector<std::uint64_t> prefix_hash_; // size == codes_.size() + 1
  bool loaded_ = false;
  mutable bool dirty_ = false;
};

// 进程内唯一 A 轴实例, 每进程代首次访问自动 load + 自校验 (base::Epochal; 改动随 intern 方 save 落盘).
//
// 不放进 SharedData: 轴是跨模块的全局真理 — encode 按它过滤资产, 特征
// 计算按它定列序, store::Reader 按它验文件指纹. 两份实例就是两套列序, 所以
// 语言层面只给一份. 读侧只调 hash_at (O(1) 数组取值), 热路径无成本.
AssetAxis &asset_axis();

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
