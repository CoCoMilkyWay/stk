#pragma once

#include "features/core/Resample.hpp"
#include "features/core/Ts.hpp"
#include "features/lob/book/Order.hpp"
#include "features/lob/core/Graph.hpp"
#include "lib/base/log/Profiler.hpp"

namespace features::lob {

// ----------------------------------------------------------------------------
// TICK -> MINUTE (与 bar::ResamplerBar2Min 同构: 源 = 逐笔; 两档共用的累加 / 分钟 → 本层在 core/Resample.hpp)
// ----------------------------------------------------------------------------
class ResamplerTick2Min {
public:
  ResamplerTick2Min(book::TickData &input, MinuteData &output) : input_(input), output_(output) {}

  // 分钟翻转: min_end 之前仍有未出 bar 的分钟 → emit 其中最早的一根, 返回 true (调用方循环至 false)
  // min_end = 本笔所在分钟 (本笔尚未 accumulate) / kTradeMinutesPerDay (收盘补齐到末分钟含)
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

  // 本笔累积到当前分钟 bar (roll 之后调); 零价成交沿用日内最近成交价 (尚无 → 0, 只贡献量额)
  void accumulate() noexcept {
    if (input_.lob.order_type != data::orders::kTaker)
      return;
    const float price = input_.lob.price > 0.0f ? input_.lob.price : last_price_;
    const uint32_t volume = input_.lob.volume;
    const float amount = price * static_cast<float>(volume);
    if (input_.lob.order_dir == data::orders::kBid)
      acc_.add(price, price, price, price, volume, 0, amount, 0.0f);
    else
      acc_.add(price, price, price, price, 0, volume, 0.0f, amount);
    last_price_ = price;
  }

private:
  book::TickData &input_;
  MinuteData &output_;
  core::BarAcc<uint32_t, float> acc_;
  size_t next_min_{0};     // 下一根待出 bar 的 L_1min 分钟 (= 当前累积中的分钟)
  float last_price_{0.0f}; // 日内最近成交价 (盘前 0): 零价成交回退 / 无成交分钟携带价
};

// ============================================================================
// lob::Core: Lob 档单资产时序计算. 订单簿 → L_sec (tick, 秒索引) → resample → L_1min (minute). 日 / 分钟 / 标签骨架见 core/Ts.hpp
//   与 bar::Core 对仗: compute_and_store = 本源单位 (逐笔) 先 advance 到所在分钟, 再进 DAG + 重采样器
//   每笔: run<L_sec>(t) 按触发域 (onTaker|onMaker|onCancel → onTick → onDepth) 调 DAG, 写 L_sec 行
//   分钟: close_minute(m) 调 onMinute 域, 写 L_1min 行; 只经 core::Ts::advance (时钟推进) 触发
//   顺序: 本笔先 advance 到本笔所在分钟 (逐分钟结算之前尚未结算的分钟), 再进 DAG (run<L_sec> → accumulate).
//   所以 L_1min 行 m 的一切 (bar / 累计型 / 盘口采样型) 都只含分钟 m 内的事件 = "分钟 m 末的状态";
//   onMinute 域只读 MinuteData / 分钟边界 (md.index), 不读本笔 —— 结算时刻 (下一笔 / 收盘 / 墙钟) 不影响值.
//   L_1min 稠密: 255 行每行都跑 onMinute 并写 (无成交分钟 bar 为日内携带价 / 0, 各节点按自身约定兜底, 见 ResamplerTick2Min);
//   缺数据日 = 零事件日 (begin_day → end_day 之间无逐笔), 同一路径. 本类不读任何特征值, 不特判任何节点.
//   ts_valid 只标"本分钟有成交".
//   Lob 档 (逐笔 → 订单簿源). 节点调度全部由 Lob_NODES 表展开 (行序 = 执行序), TS 列由 store::RowWriter 按字段表 SRC 展开; 手写的只有 META 列 (不落标签)
//
//   一致性红线: TS 是资产局部纯函数 —— 输入只有本资产的逐笔流 + 日频 PIT
//   (fund::Panel), 不读其他资产 / 全局状态 / CS 结果. 张量行 (t, f, a) 因此只由
//   资产 a 截止秒 t 的事件决定, 对重放调度是不变量: 逐资产串行回测、并行回测、
//   实盘全市场推流, 写出的值相同. 回测结果可迁移到实盘全系于此条, 破了它一切
//   重排立即失效. (节点输入面契约见 features/schema/Input.hpp)
// ============================================================================
class Core : public core::Ts<Core, Tier, DAG> {
  using Base = core::Ts<Core, Tier, DAG>;
  friend Base;

public:
  Core(const fund::Panel &fund, const data::fund::PoolAxis &axis, size_t sub)
      : Base(fund, axis, sub), tick2min_(dag_.tick_data, dag_.minute_data) {
    dag_.tick_data.asset_id = static_cast<uint32_t>(sub);
  }

  // 本资产的 L_sec 工作区 (DAG_Root 自持, 见 lob/core/Graph.hpp): 订单簿经 bind() 把写出口换到这里
  book::TickData &tick_data() { return dag_.tick_data; }

  // 每笔一调 (L_sec 节拍): 先把时钟推进到本笔所在分钟 (本笔尚未进任何节点 / meta_), 再让本笔进 DAG
  void compute_and_store() noexcept {
    TRACE_N("TS");
    TRACE_COLOR(base::kTraceCyan);

    const size_t t = clock_to_L_sec(rule::aclock::at(dag_.tick_data.lob.hour, dag_.tick_data.lob.minute, dag_.tick_data.lob.second));
    dag_.tick_data.sec_index = static_cast<uint32_t>(t);
    advance(L_sec_to_L_1min(t));
    run<L_sec>(t);
    tick2min_.accumulate();
  }

private:
  // ---- 档钩子 (core::Ts) ----
  ResamplerTick2Min &resampler() { return tick2min_; }

  // ---- L_sec 每笔 ----
  // 与 core::Cs::run<LVL> 对仗: 本笔按触发域 onTaker|onMaker|onCancel → onTick → onDepth 进 DAG → 写 L_sec 行 + ts_valid.
  // L_1min 行走 core::Ts::close_minute (advance 内 roll 出 bar 后)
  template <size_t LVL>
  inline void run(size_t t) {
    static_assert(LVL == L_sec);
    TRACE_N("TS_Tick");
    const auto &lob = dag_.tick_data.lob;

    switch (lob.order_type) {
    case data::orders::kTaker:
      dag_.run<Trigger::onTaker>();
      break;
    case data::orders::kMaker:
      dag_.run<Trigger::onMaker>();
      break;
    case data::orders::kCancel:
      dag_.run<Trigger::onCancel>();
      break;
    default:
      break;
    }
    dag_.run<Trigger::onTick>();

    const bool depth_updated = lob.depth_updated;
    if (depth_updated)
      dag_.run<Trigger::onDepth>();

    core::clocked(&core::NodeClock::write, [&] {
      // 逐笔写行, 同秒后一笔覆盖前一笔, 行终值 = 该秒最后一笔后的状态 (事件驱动: 实盘就是边到边写).
      // 不要攒到秒末 / 日末再批量提交 —— 那是回测专属的形态, 会让回测与实盘走两条路.
      store::ts_write_row<L_sec>(day_, t, asset_id_, dag_);

      // ts_valid (编码/累积语义见 Meta.hpp): 逐笔覆盖写, 行终值 = 秒内累积值. (cs_valid 整日常量, core::Cs::begin_day 已写)
      // 盘口价只在 depth_updated 时取 (Depth 每日置 NaN, 首次更新前无簿)
      meta_.on_tick(t, depth_updated, dag_.MicroPrice.out(),
                    depth_updated ? dag_.Depth.bid_price[0] : 0.0f,
                    depth_updated ? dag_.Depth.ask_price[0] : 0.0f, lob.price);
      store::ts_write<L_sec>(day_, t, L_sec_Field::ts_valid, asset_id_, meta_.flag<L_sec>());
    });
  }

  ResamplerTick2Min tick2min_;
};

} // namespace features::lob
