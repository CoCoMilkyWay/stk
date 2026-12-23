#pragma once

#include "alpha/engine/factors/model/Level.hpp"
#include "features/engine/store/read/Catalog.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/disk/Key.hpp"
#include "lib/rule/Fee.hpp"
#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace alpha::factors {

struct FeatureTable;

// 因子目录 = 两层: 因子基 <名>.json (file 节点: 模板 / 名字 / 收益口径) × 本池权重 <名>.json (weight 节点, 同名: 搜出的权重 / 搜索结局 / 评估派生)
//   + 各自的 Search 日志 <名>.log (log 节点, 同键, 在 run/ 下同构位置). 键定到 (池, 层); 基的路径不含池段 = 各池共享.
//   正式 = 基 output/alpha/factors/<层>/ (全局) × 权重 output/alpha/weights/<池>/<层>/; Agent 候选 = 会话作用域的 factors/ × weights/ (agent/engine/lab/Desk.cpp)
struct FactorDir {
  disk::Node file, weight, log;
  disk::Key key;
  FactorDir();
  FactorDir(disk::Node file, disk::Node weight, disk::Node log, disk::Key key);
  disk::Key of(std::string_view name) const; // 文件名 (含 .json) → 该文件的键 (基 / 权重 / 日志同一个); 不合布局 → assert
  std::filesystem::path path(std::string_view name) const;
  std::filesystem::path log_path(std::string_view name) const;
  size_t weight_count() const;
  std::vector<disk::Key> weights_of(std::string_view name) const; // 基 name 在各池的权重 (基跨池共享 → 全部池; 否则只本池), 盘上有的
  std::string dir() const;                                        // 基目录 | 权重目录 (显示 / 换作用域判据)
  std::vector<std::string> files() const;                         // 盘上的因子基文件名, 名序
  bool operator==(const FactorDir &) const = default;
};
FactorDir factor_dir_of(const std::string &pool, FactorLevelId lv);

// ---- 请求 (GUI 线程解析 config, worker 不碰) = 作用域 + 服务自己的 Spec (与 store::Request<Spec> 对仗) ----
// 作用域: 各服务同一份; 评估期 / A 轴按因子在 worker 解析 (Scope domain_of)
inline constexpr int kEvalYears = 1; // 评估期默认只留最近几年 (Alpha 页顶 / Agent Mine 页各自可改)
struct FactorScope {
  FactorLevelId lv = 0;                   // 因子层 (= ft->lv)
  std::string pool;                       // 因子池
  FactorDir dir;                          // factor_dir_of(pool, lv)
  std::shared_ptr<const FeatureTable> ft; // 该层字段表 (每层建一次, 各请求共享; worker 只读)
  features::store::Catalog libs;
  int years = 0;       // 评估期只留最近几年 (0 = 全期: Market 组合)
  rule::CostSpec cost; // Config::cost (成本金额段 + 冲击封顶)
  bool gpu = false;
  base::Ymd clip0 = 0, clip1 = 99999999; // 评估期再截取 [clip0, clip1] (含两端; 预热仍在截下的一段之前; 缺省 = 不截)
  bool clip_fit = false;                 // 截下的一段整期一块装不下: 真 = 起点逐年后移到装得下 (留紧挨 clip1 的一段), 假 = 报错
  bool clipped() const { return clip0 > 0 || clip1 < 99999999; }
};
// 层 / 池 / 目录 / 字段表 / 年数 / 封顶 / 成本口径 (cost) / 后端恒填; 资产轴未就绪 (axis_ready 假: 数据库未扫) / 标签库未建 → false (libs 不可用)
bool make_factor_scope(bool axis_ready, const rule::CostSpec &cost, std::shared_ptr<const FeatureTable> ft, const std::string &pool, int years, bool gpu, FactorScope &sc,
                       features::store::Catalog *shared = nullptr);
// 评估年数上限 (池 × 层; 本次运行内只降不升, 线程安全): 整期一块的作业装不下时记下装得下的最多年数, UI 年数随之封顶 (0 = 未触顶)
void cap_years(const std::string &pool, FactorLevelId lv, int years);
int year_cap(const std::string &pool, FactorLevelId lv);
template <class Spec>
struct Request {
  FactorScope scope;
  Spec spec;
  bool reload = false; // 弃作用域缓存整体重读 (特征库重算过 / 手动 Recompute; 每轮本就重读的服务不看)
};

} // namespace alpha::factors
