#pragma once

#include "features/method/Cs.hpp"     // CS 行 Tf / Method
#include "features/method/Ts.hpp"     // TS 行 Tf / Method
#include "features/schema/Levels.hpp" // TierId / kLevelCount
#include "features/schema/Schema.hpp" // FeatureDataType / data::orders::ValidType
#include <array>
#include <cassert>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace features {

// ============================================================================
// 特征元数据 (界面显示 + 来源)
// ============================================================================

// 箱聚合节点 (本层节拍, 输出 = 箱内分钟 K 线的纯函数) 的输出口在任意分钟窗上的合成; 别的节点 None
enum class Merge : uint8_t { None,
                             First,  // 有成交分钟的首开 (无成交 = 末收)
                             High,   // 有成交分钟的最高 (同上)
                             Low,    // 有成交分钟的最低 (同上)
                             Last,   // 末收
                             Volume, // 量和
                             Amount, // 额和
                             Vwap }; // 额和 / 量和 (无成交 = 末收)

struct ColMeta {
  const char *code;                   // tick_ret_z
  data::orders::ValidType valid_type; // ALL/DATA/DEPTH (由 SRC / 节点 flush 域推出)
  FeatureDataType data_type;          // TS/CS/LB/META (由 SRC 列推出)
  const char *cat_l1;                 // ts/<dir> or cs/<dir>
  const char *file;                   // 定义该列的节点文件 (src/ 下相对路径, 如 features/bar/node/ts/basic/Kline.hpp)
  const char *cat_l2;                 // FIELDS row token (AUTO = GUI 值域自动探测; 其他 = 人工覆盖), generated into kFeatureCategoryL2s
  ts::TfId ts_tf;                     // 由 SRC 推出: TS(node, port, Tf) → 时序归一化 (Tf 已落盘套用); 非 TS 行 None
  cs::TfId cs_tf;                     // 由 SRC 推出: CS(ns, lvl, src, Tf, Method) → 截面归一化; 非 CS 行 None
  cs::MethodId cs_method;
  const char *formula; // "(r-μ)/σ, W=50"
  const char *name_en; // "Tick Return Z-score"
  const char *name_cn; // "微小对数收益"
  const char *desc;    // "滚动窗口标准化..."
  uint8_t level;       // FeatureLevel (L_sec .. L_1day)
  // 来源 (由 SRC 推出; 提频按它定一列怎么逐分钟取值, alpha/factors/Table.hpp【提频】):
  //   TS = 节点 node 的口 port, 节点的计算节拍 beat, 箱聚合口的分钟窗合成 merge (adj = 再 × 复权比) ⇄ CS = 源列 (src_tier, src_level, src_col); 别的字段 TS / CS 之外不读
  const char *node;
  const char *port;
  Trigger beat;
  Merge merge;
  bool adj;
  TierId src_tier;
  uint8_t src_level;
  uint16_t src_col;
};

// 节点文件 → 节点族 <tier>/{ts,cs}/<分类>/<名> ("features/bar/node/ts/basic/Kline.hpp" → "bar/ts/basic/Kline"): Agent 族卡 ⇄ NodeTime 行名同一份
inline std::string node_family(std::string_view f) {
  constexpr std::string_view pre = "features/", mid = "/node/", ext = ".hpp";
  const size_t m = f.find(mid);
  assert(f.starts_with(pre) && m != std::string_view::npos && f.ends_with(ext) && "节点文件在 features/<tier>/node/ 下");
  return std::string(f.substr(pre.size(), m - pre.size())) + "/" + std::string(f.substr(m + mid.size(), f.size() - m - mid.size() - ext.size()));
}

// ============================================================================
// 字段表元数据的运行时入口 (定义在 features/schema/Meta.cpp — 唯一依赖生成字段表
// 的元数据 TU; 本头保持稳定, 增删改特征不重编消费者, 只重编 features/schema/Meta.cpp)
// ============================================================================
namespace meta {
std::span<const ColMeta> features(TierId tier, size_t level); // 该档该层字段表 (行序 = 列序; 档缺的层为空)
std::span<const char *const> cats_l1(TierId tier);            // <tier>/node/{ts,cs}/<分类> 目录名 (排序)
std::span<const char *const> cats_l2(TierId tier);            // 字段表二级分类 token (排序)
// 每层每字段的直接依赖 (字段 code, 分号分隔), 与 features(tier, level) 平行
//   TS 字段 = 上游节点产出的字段 (单口引用只取该口); CS 字段 = 源字段
std::array<std::vector<std::string>, kLevelCount> deps(TierId tier);
} // namespace meta

} // namespace features
