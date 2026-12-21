#pragma once

// =============================================================================
// TodT<Bar, SLOTS> - 同时段历史基准 z 值 (feature_list.md 1.8, 前 D 日版, D ∈ {5, 10}; 20 / 60 跨周版不做)
// =============================================================================
//   槽 = 本层行 (Bar::index): Tod = 分钟版 (compute=onMinute, 255 槽; Lob); Bar 档用 5 分钟箱版 (compute=on5Min, 49 槽, 读 min5_data).
//   下文"分钟"对箱版即"箱".
//   x_t = 本分钟成交额 / 成交量 (bar 买 + 卖; Bar 档: bar1m 总量, 与 Trade 同源; Lob 档: 主动买 + 卖, 与 Flow 同源),
//   μ_t / σ_t = 前 D 个交易日 同一分钟槽 的均值 / 样本标准差 (不含今天; 因果):
//     amt_todz_{D}d = (amt_t − μ_t) / σ_t      vol_todz_{D}d = (vol_t − μ_t) / σ_t
//   槽内有效样本 < 3 或 σ = 0 → 0 (z 的中性值 = 与历史均值一致; 不产 NaN, 下游多日序列无缺口).
//   无成交的分钟 x = 0 照常入样 (每分钟都 flush): 基准含"没成交"这一事实, 竞价空窗槽历史全 0 → σ = 0 → 中性 0.
//   状态: [SLOTS 槽][kDMax] 环 + 有效位图 (位 = 该日有数据, 无数据日 / 上市前为缺), 每日 reset 清掉被覆盖的一列; D=5 取环上最近 5 列 (位掩码).
//   智臾 调整后成交量相关性 / 日内持续异常交易量; 开源 029 TGD 基准.
//   两档共用类; 节点实例 / 落盘列见 {lob,bar}/node/ts/basic/Tod.hpp (Lob 列名 lob_*).
// =============================================================================

#include "features/schema/Input.hpp"
#include "features/schema/TimeIndex.hpp"
#include <algorithm>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstdint>

namespace features::node {

template <class Bar, size_t SLOTS>
class TodT {
  static constexpr size_t kDMax = 10;
  static constexpr size_t kDShort = 5;
  static constexpr uint32_t kMinN = 3;
  static_assert(kDMax <= 16, "valid_ 位图 uint16_t");

public:
  enum Out : size_t { amt_todz_5d,
                      vol_todz_5d,
                      amt_todz_10d,
                      vol_todz_10d,
                      kCount };
  float y[kCount] = {};

  explicit TodT(const Bar &md) : md_(md) { update_short_mask(); }

  inline void compute() {
    const size_t slot = md_.index;
    assert(slot < SLOTS && "Tod: 本层行超出槽数");
    const float xa = static_cast<float>(md_.bid_amount + md_.ask_amount);
    const float xv = static_cast<float>(md_.bid_volume + md_.ask_volume);
    const uint16_t v_all = valid_[slot];
    const uint16_t v_short = static_cast<uint16_t>(v_all & short_mask_);
    zscores(ring_a_[slot], ring_v_[slot], v_short, v_all, xa, xv, y);
    ring_a_[slot][col_] = xa;
    ring_v_[slot][col_] = xv;
    valid_[slot] |= static_cast<uint16_t>(1u << col_);
  }

  // 跨日: 推进列游标, 清掉即将被覆盖的一列 (kDMax 日前的样本), 更新最近 kDShort 列掩码
  void reset() {
    col_ = (col_ + 1) % kDMax;
    const uint16_t mask = static_cast<uint16_t>(~(1u << col_));
    for (size_t s = 0; s < SLOTS; ++s)
      valid_[s] &= mask;
    update_short_mask();
  }

  template <class Ar>
  void snap(Ar &ar) {
    ar(ring_a_);
    ar(ring_v_);
    ar(valid_);
    ar(short_mask_);
    ar(col_);
  }

private:
  // 最近 kDShort 个已写列 = col_-1 .. col_-kDShort (mod kDMax); 今天的 col_ 在 compute 前尚未写入, 不在掩码内
  void update_short_mask() {
    short_mask_ = 0;
    for (size_t k = 1; k <= kDShort; ++k)
      short_mask_ |= static_cast<uint16_t>(1u << ((col_ + kDMax - k) % kDMax));
  }

  // 四个 z 一并算: 下标 k = 2·窗 + 序列 (窗 0 = 近 kDShort 日 / 1 = 近 kDMax 日; 序列 0 = 额 / 1 = 量; 即 Out 序).
  // 四条累加链逐列交错: 链间并行, 每条链仍按列序累加 (与逐个算同值).
  // 两遍算方差: 成交额 ~1e6..1e7, 单遍 Σx²−nμ² 在 fp32 下抵消到只剩舍入噪声, σ 假小 → z 上万.
  // 缺位按选择取 +0 (非乘掩码: 被清位的列仍留旧值), 累加序不变; 有效位随日轮换, 分支预测不住
  static inline void zscores(const float (&ra)[kDMax], const float (&rv)[kDMax], uint16_t v_short, uint16_t v_all, float xa, float xv, float (&z)[kCount]) {
    static_assert(amt_todz_5d == 0 && vol_todz_5d == 1 && amt_todz_10d == 2 && vol_todz_10d == 3 && kCount == 4);
    const float *ring[2] = {ra, rv};
    const float x[2] = {xa, xv};
    const uint16_t valid[2] = {v_short, v_all};
    uint32_t n[2];
    float nf[2];
    for (size_t w = 0; w < 2; ++w) {
      n[w] = static_cast<uint32_t>(std::popcount(valid[w]));
      nf[w] = static_cast<float>(std::max(n[w], kMinN)); // 样本不足的窗下面出 0, 钳到 kMinN 只为不算 0 / 0
    }
    float s[kCount] = {};
    for (size_t i = 0; i < kDMax; ++i)
      for (size_t k = 0; k < kCount; ++k)
        s[k] += (valid[k / 2] >> i & 1u) ? ring[k % 2][i] : 0.0f;
    float mean[kCount];
    for (size_t k = 0; k < kCount; ++k)
      mean[k] = s[k] / nf[k / 2];
    float ss[kCount] = {};
    for (size_t i = 0; i < kDMax; ++i)
      for (size_t k = 0; k < kCount; ++k) {
        const float d = ring[k % 2][i] - mean[k];
        ss[k] += (valid[k / 2] >> i & 1u) ? d * d : 0.0f;
      }
    for (size_t k = 0; k < kCount; ++k) {
      const float var = ss[k] / (nf[k / 2] - 1.0f);
      // 槽内样本不足 (上市初期 / 稀疏槽): z 的中性值 = 0 (与历史均值一致), 不产 NaN;
      // σ = 0 (历史全同值): 无离散度可归一, 同样落中性 0
      z[k] = n[k / 2] < kMinN ? 0.0f : var > 0.0f ? (x[k % 2] - mean[k]) / std::sqrt(var)
                                                  : 0.0f;
    }
  }

  const Bar &md_;
  float ring_a_[SLOTS][kDMax] = {};
  float ring_v_[SLOTS][kDMax] = {};
  uint16_t valid_[SLOTS] = {};
  uint16_t short_mask_ = 0;
  size_t col_ = 0;
};
using Tod = TodT<MinuteData, kTradeMinutesPerDay>;

} // namespace features::node
