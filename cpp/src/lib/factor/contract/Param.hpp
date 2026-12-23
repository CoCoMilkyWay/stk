#pragma once

#include "lib/rule/Label.hpp"
#include <cstdint>

namespace factor {

inline constexpr int kMaxIn = 8;        // 算子输入上限 (N 元回归: 至多 kLrN 个特征元 + 末元回归目标)
inline constexpr int kNary = -1;        // OpTable 元数列的 N 元 (元数由表达式定)
inline constexpr int kLrN = kMaxIn - 1; // N 元的特征元上限

// ---- 运行期参数 (每个算子只读 OpTable 里声明的字段) ----
struct Param {
  int d = 0;                      // 窗长 / 滞后 (期 = 本层的行)
  float k = 0.f;                  // 阈值 / 桶数 / EMA 系数 / 分位 / 岭强度
  float k2 = 0.f;                 // 第二阈值 (TodMask 上界)
  rule::HoldId h = rule::kHoldT1; // 回归目标的持有期 (只 N 元回归)
  float w[kLrN] = {};             // 各特征元的权 (前 N 个有效; 只 N 元定权)
};

// ---- 常量 ----
inline constexpr float kRelEps = 1e-6f;               // 相消退化阈值 (den_ok; LogRatio 的饱和比值 ε)
inline constexpr float kLogCap = 13.815510557964274f; // −ln kRelEps: LogRatio 的饱和上界 (比值夹到 [ε, 1/ε])
inline constexpr int kNoGroup = -2;                   // 组 id: 有效但为负 (未知行业) = 无组, 以全池为组 (三后端同义)
inline constexpr int kMaxGroup = 1024;                // 分组列 id 上限 (三后端同一上限; GPU 用作片上槽数)
inline constexpr int kTileA = 128;                    // CPU 资产列块宽: TS 有状态算子的状态容量 / evaluator 的 TS 任务宽上限 / 融合块宽 (⇄ GPU 块宽 kCB, Contract.cuh)

// ---- 层几何 (见文件头【层几何 Geo】; 定义在 lib/rule/Geo.hpp) ----
using rule::Geo;
using rule::geo_of;
using rule::is_seg;
using rule::kGeoCount;
using rule::kGeos;
using rule::kSegMax;
inline constexpr int kMaxD = 255;  // 窗长 / 滞后 d 的上限 (行, 各层同一个): 长窗口应降到更粗的层上做, 不在细层上拉长
inline constexpr int kMaxOps = 40; // 一个表达式的算子节点数上限 (复用的子式只计一次, = expr::Expr::n_ops)

} // namespace factor
