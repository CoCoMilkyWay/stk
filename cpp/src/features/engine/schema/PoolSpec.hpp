#pragma once

#include <array>
#include <compare>
#include <cstdint>

namespace features::pool {

enum Style : uint8_t;
enum End : uint8_t { kEndLow,
                     kEndHigh };
inline constexpr int kEnds = 2;
// 只数 (取值下标): 风格池在端头取前 N
enum Count : uint8_t { kCount100,
                       kCount200,
                       kCount400,
                       kCount800 };
inline constexpr int kNCounts = 4;
inline constexpr int kCounts[kNCounts] = {100, 200, 400, 800};
// 周期: 成员源行的日历 (pool/Select.hpp src_of); 两次调仓之间成员不变, 篮子权随价漂移
enum Rebal : uint8_t { kRebalDay,
                       kRebalWeek };
inline constexpr int kRebals = 2;
// 权重: 成分各自的权 (等权 = 1, 加权 = 总市值)
enum Weight : uint8_t { kWeightEq,
                        kWeightCap };
inline constexpr int kWeights = 2;
// 权重后缀 (简称 / 篮子名的尾)
constexpr const char *weight_suffix(Weight w) { return w == kWeightEq ? ".等" : ".加"; }
// 持仓权 (选股表 / 篮子账 / 行情篮子 / 回测池篮子同一式): 源行的目标权 (等权 1 / 加权 源行收盘总市值 cap) × 源行至今的价格路径比 path
constexpr double omega(Weight w, double cap, double path) { return (w == kWeightEq ? 1.0 : cap) * path; }

// 维 (维序 = 池名段序); 切片维 = 集合维 = [kDimSt, kDims), 第 k 个切片维 = kDimSt + k
enum Dim : uint8_t { kDimStyle,
                     kDimEnd,
                     kDimN,
                     kDimRebal,
                     kDimWeight,
                     kDimSt,
                     kDimBoard,
                     kDimMargin,
                     kDimFilter };
inline constexpr int kDims = kDimFilter + 1;
inline constexpr int kSlices = kDims - kDimSt;

struct Spec {
  std::array<uint8_t, kDims> v{}; // [维] 单选维 = 取值下标, 集合维 = 位集
  Style style() const { return static_cast<Style>(v[kDimStyle]); }
  End end() const { return static_cast<End>(v[kDimEnd]); }
  int n() const { return kCounts[v[kDimN]]; }
  Rebal rebal() const { return static_cast<Rebal>(v[kDimRebal]); }
  Weight weight() const { return static_cast<Weight>(v[kDimWeight]); }
  auto operator<=>(const Spec &) const = default;
};

} // namespace features::pool
