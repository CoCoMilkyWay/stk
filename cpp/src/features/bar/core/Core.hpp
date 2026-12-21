#pragma once

#include "features/bar/core/Graph.hpp"
#include "features/bar/minute/Bar1mDay.hpp"
#include "features/core/Resample.hpp"
#include "features/core/Ts.hpp"

#include <cassert>
#include <new>
#include <span>

namespace features::bar {

// ----------------------------------------------------------------------------
// BAR1M -> MINUTE (与 lob::ResamplerTick2Min 同构: 源 = bar1m 分钟 K; 两档共用的累加 / 分钟 → 本层在 core/Resample.hpp)
// ----------------------------------------------------------------------------
class ResamplerBar2Min {
public:
  explicit ResamplerBar2Min(MinuteData &output) : output_(output) {}

  bool roll(size_t min_end) noexcept {
    if (next_min_ >= min_end) [[likely]]
      return false;
    acc_.emit(output_, next_min_++, last_price_);
    acc_.clear();
    return true;
  }

  void reset() noexcept {
    next_min_ = 0;
    acc_.clear();
    last_price_ = 0.0f;
  }

  // 本分钟 bar1m 收进当前分钟 (roll 之后调); 无成交 (volume 0 / 无价) 不收 → 出携带价 bar
  void accumulate(const Bar1m &bar) noexcept {
    if (bar.volume == 0 || bar.close <= 0.0f)
      return;
    acc_.add(bar.open, bar.high, bar.low, bar.close, bar.volume, 0u, bar.amount, 0.0f);
    last_price_ = bar.close;
  }

private:
  MinuteData &output_;
  core::BarAcc<uint32_t, float> acc_;
  size_t next_min_{0};
  float last_price_{0.0f};
};

// ============================================================================
// bar::Core: Bar 档单资产时序计算 (源 = bar1m 分钟 K; L_1min / 分钟箱层 / L_1day). 日 / 分钟 / 分钟箱 / 标签骨架见 core/Ts.hpp
//   与 lob::Core 对仗: compute_and_store = 本源单位 (分钟 m 的 bar1m) 先 advance 到分钟 m, 再收进重采样器
//   L_1min 稠密: 255 行每行都跑 onMinute 并写; 无成交分钟 (volume 0 / 无 bar) 由 ResamplerBar2Min 出携带价 bar, 各节点按自身约定兜底.
//   缺数据日 (无 bar1m) = 零事件日 (begin_day → end_day 之间无 bar), 同一路径. 本类不读任何特征值, 不特判任何节点.
//   推进核 feed (回测 / 实盘同一份, 只差分钟段): 回测整日 [0, 255) → end_day ⇄ 实盘 [已推进, 此刻) → advance(此刻) 收行
//
//   一致性红线: TS 是资产局部纯函数 —— 输入只有本资产的 bar1m + 日频 PIT (fund::Panel),
//   不读其他资产 / 全局状态 / CS 结果. 实盘按分钟收 bar1m 推流, 写出同一行.
// ============================================================================
class Core : public core::Ts<Core, Tier, DAG> {
  using Base = core::Ts<Core, Tier, DAG>;
  friend Base;

public:
  // 组宽上限 = 张量一条缓存行上的资产数 ([T][F][A] 的一个 (t, f) 里相邻 kGroup 个 a): 组内逐分钟轮流推进, 每条缓存行在 L1 里被组内连续写满.
  //   一个 asset-day 写上万条互不相邻的缓存行 (每条 2 字节), 逐资产推进则每条行要被组内各资产各从 L3 / 内存搬一次, TS 卡在存储缓冲区满
  static constexpr size_t kGroup = std::hardware_constructive_interference_size / sizeof(FeatureFloat);

  Core(const fund::Panel &fund, const data::fund::PoolAxis &axis, size_t sub) : Base(fund, axis, sub), bar2min_(dag_.minute_data) {}

  // 每分钟一调 (L_1min 节拍): 先把时钟推进到分钟 m (逐根结算之前的分钟), 再把本分钟 bar1m 收进重采样器
  void compute_and_store(size_t m, const Bar1m &bar) noexcept {
    advance(m);
    bar2min_.accumulate(bar);
  }

  // 组内各资产分钟 [m0, m1) 逐分钟轮流推进: bars[i] = 资产 i 当日 255 根的首根 (nullptr = 无 bar, 只把时钟推进到同一分钟); 各资产的值与次序无关
  static void feed(std::span<Core *const> cores, std::span<const Bar1m *const> bars, size_t m0, size_t m1) noexcept {
    assert(cores.size() == bars.size() && cores.size() <= kGroup && m0 <= m1 && m1 <= kTradeMinutesPerDay);
    for (size_t m = m0; m < m1; ++m)
      for (size_t i = 0; i < cores.size(); ++i) {
        if (bars[i])
          cores[i]->compute_and_store(m, bars[i][m]);
        else
          cores[i]->advance(m);
      }
  }

private:
  // ---- 档钩子 (core::Ts) ----
  ResamplerBar2Min &resampler() { return bar2min_; }

  ResamplerBar2Min bar2min_;
};

} // namespace features::bar
