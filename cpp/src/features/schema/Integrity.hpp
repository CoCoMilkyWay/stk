#pragma once

// =============================================================================
// 特征值体检 (Features 看板 Table / Distribution / Transform ⇄ Agent view 同一份): 值账目 Integrity → 二级分类探测 cat2
// =============================================================================
//   账目: 格数 n_total 由调用方按格记 (门控不过 / 无值的格只记数, 门控不过 = n_total − 已分账, 推导得出);
//     入账返回 true = 有限值 (调用方收样本):
//       add(_Float16) f16 平面格: 哨兵 (门控不过, 见 features/store/Plane.hpp) 不分账 / NaN / ±inf / 有限 按位分账
//       add(float)    值: NaN / ±inf / 有限
//     有限值另记 零 / 极值 / 全整数 int_only; 价格笼 cage(x, 跌停, 涨停) 由调用方按当日涨跌停另记 (受检 / 笼外; 只在 precise TU 调)
//     可合并 (merge_from / clear, 与 Features 累加器同一组动词)
//     本头会被 fast-math TU 包含: 非有限一律按位判, 不碰 isnan / isinf / numeric_limits::infinity()
//   cat2: 字段表 cat_l2 写了 token = 人工赋值, 写 AUTO = 按账目探测 (表序即判定优先级):
//     price      受检格全落当日笼 [跌停 · (1 − ε), 涨停 · (1 + ε)] (ε 容 f16 量化)
//     flag       有效值全整数且 |min|, |max| < 1024 (f16 格距 < 1 才分得出小数, 再往上什么都是整数); 先于 rank (0/1 的 CS 列不是 rank)
//     rank       CS 且值域 ⊆ [0, 1]
//     ratio_*    |min|, |max| ≤ 100: ≥ 0 → ratio_pos, ≤ 0 → ratio_neg, 跨零 → ratio
//     raw        其余
// =============================================================================

#include "features/schema/Meta.hpp"    // ColMeta
#include "features/schema/MetaCol.hpp" // metacol::kNaNBits

#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <string_view>

namespace features {

struct Integrity {
  size_t n_total = 0;
  size_t n_valid = 0;
  size_t n_zero = 0;
  size_t n_nan = 0;
  size_t n_pos_inf = 0;
  size_t n_neg_inf = 0;
  // 无有效样本时恒为 ±inf: 空账目可与任意账目无条件合并 (UI 层 n_valid == 0 时显示 "--")
  float val_min = std::bit_cast<float>(0x7F800000u);
  float val_max = std::bit_cast<float>(0xFF800000u);
  bool int_only = true;
  size_t cage_n = 0, cage_miss = 0;

  bool add(_Float16 x) {
    const uint16_t u = std::bit_cast<uint16_t>(x);
    if ((u & 0x7C00u) != 0x7C00u)
      return add_finite(static_cast<float>(x));
    if ((u & 0x03FFu) == 0)
      ++((u >> 15) ? n_neg_inf : n_pos_inf);
    else
      n_nan += (u == metacol::kNaNBits);
    return false;
  }
  bool add(float v) {
    const uint32_t u = std::bit_cast<uint32_t>(v);
    if ((u & 0x7F800000u) != 0x7F800000u)
      return add_finite(v);
    ++((u & 0x007FFFFFu) ? n_nan : (u >> 31) ? n_neg_inf
                                             : n_pos_inf);
    return false;
  }
  void cage(float x, float dn, float up) {
    constexpr float kTol = 0.005f;
    if (!(dn > 0.0f && up > 0.0f))
      return;
    ++cage_n;
    cage_miss += x < dn * (1.0f - kTol) || x > up * (1.0f + kTol);
  }
  void merge_from(const Integrity &o) {
    n_total += o.n_total;
    n_valid += o.n_valid;
    n_zero += o.n_zero;
    n_nan += o.n_nan;
    n_pos_inf += o.n_pos_inf;
    n_neg_inf += o.n_neg_inf;
    val_min = std::min(val_min, o.val_min);
    val_max = std::max(val_max, o.val_max);
    int_only = int_only && o.int_only;
    cage_n += o.cage_n;
    cage_miss += o.cage_miss;
  }
  void clear() { *this = Integrity{}; }

  size_t n_invalid() const {
    assert(n_total >= n_valid + n_nan + n_pos_inf + n_neg_inf);
    return n_total - n_valid - n_nan - n_pos_inf - n_neg_inf;
  }
  bool caged() const { return cage_n > 0 && cage_miss == 0; }
  float valid_pct() const { return n_total > 0 ? 100.0f * n_valid / n_total : 0.0f; }
  float invalid_pct() const { return n_total > 0 ? 100.0f * n_invalid() / n_total : 0.0f; }
  float zero_pct() const { return n_valid > 0 ? 100.0f * n_zero / n_valid : 0.0f; }
  float nan_pct() const { return n_total > 0 ? 100.0f * n_nan / n_total : 0.0f; }
  float inf_pct() const { return n_total > 0 ? 100.0f * (n_pos_inf + n_neg_inf) / n_total : 0.0f; }

private:
  bool add_finite(float v) {
    ++n_valid;
    n_zero += (v == 0.0f);
    val_min = std::min(val_min, v);
    val_max = std::max(val_max, v);
    int_only = int_only && v == std::trunc(v);
    return true;
  }
};

enum class Cat2 : uint8_t { Price,
                            Flag,
                            Rank,
                            RatioPos,
                            RatioNeg,
                            Ratio,
                            Raw,
                            Count };
inline constexpr const char *kCat2Names[] = {"price", "flag", "rank", "ratio_pos", "ratio_neg", "ratio", "raw"};
static_assert(std::size(kCat2Names) == static_cast<size_t>(Cat2::Count));
inline constexpr const char *kCat2Auto = "AUTO";

// 按账目探测 (须有有效值)
inline Cat2 cat2_detect(const Integrity &it, bool cs) {
  assert(it.n_valid > 0);
  if (it.caged())
    return Cat2::Price;
  const float mx = std::max(std::fabs(it.val_min), std::fabs(it.val_max));
  if (it.int_only && mx < 1024.0f)
    return Cat2::Flag;
  if (cs && it.val_min >= 0.0f && it.val_max <= 1.0f)
    return Cat2::Rank;
  if (mx <= 100.0f)
    return it.val_min >= 0.0f ? Cat2::RatioPos : it.val_max <= 0.0f ? Cat2::RatioNeg
                                                                    : Cat2::Ratio;
  return Cat2::Raw;
}
inline bool cat2_manual(const ColMeta &f) { return std::string_view(f.cat_l2) != kCat2Auto; }
// 一列的 cat2: 人工赋值优先, 否则探测; 无有效值 → nullptr
inline const char *cat2_of(const ColMeta &f, const Integrity &it) {
  if (cat2_manual(f))
    return f.cat_l2;
  return it.n_valid ? kCat2Names[static_cast<size_t>(cat2_detect(it, f.data_type == FeatureDataType::CS))] : nullptr;
}

} // namespace features
