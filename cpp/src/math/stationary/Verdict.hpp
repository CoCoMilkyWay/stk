#pragma once

// =============================================================================
// 一段的平稳判定: ADF + KPSS 双检 (5% 水平; Features → Transform 逐段 ⇄ Agent view 平稳段占比同一份)
// =============================================================================
//   两检都有效才算一段; ADF 拒单位根 (p < 0.05) ⇄ KPSS 不拒平稳 (p > 0.05), 两者都过 = 平稳
// =============================================================================

#include "math/stationary/Adf.hpp"
#include "math/stationary/Kpss.hpp"

#include <span>

namespace math::stationary {

struct Verdict {
  bool valid = false, adf = false, kpss = false;
  float adf_stat = 0.0f, kpss_stat = 0.0f;
  bool both() const { return adf && kpss; }
};

inline Verdict verdict(std::span<const float> y) {
  constexpr float kAlpha = 0.05f;
  const AdfResult a = adf_test(y);
  const KpssResult k = kpss_test(y);
  if (!a.valid || !k.valid)
    return {};
  return {.valid = true, .adf = (a.pvalue < kAlpha), .kpss = (k.pvalue > kAlpha), .adf_stat = a.statistic, .kpss_stat = k.statistic};
}

} // namespace math::stationary
