#pragma once

// =============================================================================
// 一段的平稳判定: ADF + KPSS 双检 (5% 水平; Features → Transform 逐段 ⇄ Agent view 平稳段占比同一份)
// =============================================================================
//   两检都有效才算一段; ADF 拒单位根 (p < 0.05) ⇄ KPSS 不拒平稳 (p > 0.05), 两者都过 = 平稳; KPSS 带宽按 Newey–West 自动
// =============================================================================

#include "math/stationary/ADF.hpp"
#include "math/stationary/KPSS.hpp"

#include <span>

namespace math::stationary {

struct Verdict {
  bool valid = false, adf = false, kpss = false;
  float adf_stat = 0.0f, kpss_stat = 0.0f;
  bool both() const { return adf && kpss; }
};
struct VerdictWorkspace {
  ADFWorkspace adf;
  KPSSWorkspace kpss;
};

inline Verdict verdict(std::span<const float> y, VerdictWorkspace &ws) {
  constexpr float kAlpha = 0.05f;
  const ADFResult a = adf_test(y, ws.adf);
  const KPSSResult k = kpss_test(y, -1, ws.kpss);
  if (!a.valid || !k.valid)
    return {};
  return {.valid = true, .adf = a.pvalue<kAlpha, .kpss = k.pvalue> kAlpha, .adf_stat = a.statistic, .kpss_stat = k.statistic};
}

} // namespace math::stationary
