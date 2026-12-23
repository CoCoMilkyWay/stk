#pragma once

#include "data/engine/fund/PoolAxis.hpp"   // PoolAxis
#include "features/engine/fund/Panel.hpp"  // fund::Panel
#include "features/engine/graph/Graph.hpp" // core::kBinData (分钟箱层 + L_1day 输入)
#include "features/engine/graph/Resample.hpp"
#include "features/engine/node/label/LabelRows.hpp" // LabelRows (标签列落盘行)
#include "features/engine/node/meta/Meta.hpp"       // MetaTracker (ts_valid)
#include "features/engine/schema/Close.hpp"
#include "features/engine/schema/Input.hpp"
#include "features/engine/store/write/Store.hpp"
#include "lib/base/file/Snap.hpp"
#include "lib/base/log/Profiler.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/rule/Label.hpp" // kPendDays (悬挂日环)

#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

namespace features::core {

// ============================================================================
// 标签列定址 (core::Ts 的 LB 块偏移 → 落盘列): 档 T 的 LVL 层字段表里每个 LB(port) 行 → map[Label::port] = 列下标
// (本层没有的 LB 偏移 = kNoCol). port = 标签类 enum Out 成员名 = 列 code, 直连编译期枚举, 无字符串反查.
// ============================================================================
inline constexpr size_t kNoCol = SIZE_MAX;
template <class T, size_t LVL>
struct LabCols {
  template <class Label>
  static constexpr auto get() { // 档缺的层: 全 kNoCol
    std::array<size_t, Label::kMinLabelCount> m{};
    m.fill(kNoCol);
    return m;
  }
};
#define CORE_LAB_LB(code, port)                            \
  assert(m[Label::port] == kNoCol && "LB 口重复: " #port); \
  m[Label::port] = FO::code;
#define CORE_LAB_TS(...)
#define CORE_LAB_CS(...)
#define CORE_LAB_META(code, port)
#define CORE_LAB_ONE(code, c1, c2, en, cn, desc, formula, src) SRC_DISPATCH(CORE_LAB, code, src)
#define CORE_LAB_COLS(T, ns, LVL)                    \
  template <>                                        \
  struct LabCols<ns::Tier, LVL> {                    \
    template <class Label>                           \
    static constexpr auto get() {                    \
      namespace FO = ns::LVL##_Field;                \
      std::array<size_t, Label::kMinLabelCount> m{}; \
      m.fill(kNoCol);                                \
      TIER_FIELDS(T, LVL)(CORE_LAB_ONE) return m;    \
    }                                                \
  };
TIER_LEVELS(CORE_LAB_COLS)
#undef CORE_LAB_COLS
#undef CORE_LAB_ONE
#undef CORE_LAB_TS
#undef CORE_LAB_CS
#undef CORE_LAB_LB
#undef CORE_LAB_META

// ============================================================================
// core::Ts<Derived, T, Dag>: 单资产时序计算的档无关骨架 (CRTP). lob::Core / bar::Core 只写"源单位怎么进 DAG / 重采样器".
//   本类不认识"池": 截面成员列 cs_valid 由 core::Cs 写 (见 core/Cs.hpp), 这里只持 A 轴列下标 (asset_id_) 与全局 id.
//   日:   begin_day  句柄进日环 → 日内节点 reset / 日频节点承接 → 元数据 / 重采样器归零 → 标签日历
//         end_day    advance 到收盘 (末分钟级联收 L_1day 行: onClose → onSettle → 写行) → 标签收盘结算 → 各层末 bar 归零
//         无数据日 (缺源) = begin_day → end_day 之间不喂源单位 = 零事件日, 同一路径
//   分钟: advance(m)  重采样器逐根出 m 之前未出的 bar, 每根 close_minute: 分钟 bar + 成交位并入 L_1min 以上各层当前行
//                     → 按收行判据 (for_each_close) 级联 close_row<LVL>, 细 → 粗: 出该层 bar (L_1min 已出) → 该层节拍域 (beat_of; L_1day 另跟 onSettle) → 写该层行 + ts_valid
//                     → 有成交则标签 minute_closed. L_1min / 分钟箱层 / L_1day 同一路径, 两档同一路径
//   源:   档的 compute_and_store (Lob 每笔 / Bar 每分钟 bar1m) 先 advance 到本单位所在分钟, 再把本单位收进重采样器
//   标签: writer.put<col, n>(t_min, values, days_ago) 写 days_ago 天前那日 LB 块内偏移 col 起的 n 列, 落到以 t_min 为行末分钟的各层行
//         (哪层有哪些标签列由字段表定, 层内直连标签类 enum Out 定址: Bar 收益标签 L_1min 及以上, 每层只留本层及以上的持有期组; Lob 不落标签 = core::NoLabel);
//         writer.rows<col>() = 该列落盘的行 (编译期 kLabRows), LabelHold 只结算这些行; 列号进模板参数, 层 × 列的定址编译期折叠;
//         releaser(days_ago) = 该日标签全部结清, 本资产对该日 ts_close (计数攒齐全轴后 CS 放行).
//   日句柄环与标签悬挂日环同步前进 (lib/rule/Label.hpp kPendDays): Bar 日级型 / 平仓顺延回填旧日张量, 旧日句柄持到结清才 ts_close; Lob 收盘即 ts_close.
//   续算: snap = 区间末日的跨天态 (节点 + 标签), resume = 下一轮读回快照记录 + 把尾窗日 (≤ kPendDays, 张量已从盘读回) 的句柄接回环, 之后同一路径;
//         回测另经 close_settled 把快照时已结清的尾窗日交日流控. 实盘 (features/engine/compute/intraday/Bar.hpp) 只 resume: 临时整日照走 end_day (结清不计),
//         今日逐分钟推进, 不 end_day (盘中不收 L_1day 行).
//   档钩子 (Derived 实现):
//     auto &resampler()        源 → MinuteData 的重采样器 (Lob tick2min / Bar bar2min: reset / roll / accumulate)
// ============================================================================
template <class Derived, class T, class Dag>
class Ts {
public:
  using Store = store::Store<T>;
  using Day = typename Store::Day;
  using Graph = Dag;
  using Label = decltype(Dag::label);
  // 悬挂日数 (同时未结清的日上限 = 续算尾窗上限): 落标签的档 (Bar) = kPendDays (日级型 / 平仓顺延回填旧日), 不落 (Lob) = 1 (收盘即归还)
  static constexpr size_t kHeldDays = Label::kMinLabelCount > 0 ? static_cast<size_t>(rule::kPendDays) : 1;
  // store::Store 日环下限: 悬挂日全 BUSY 时同日的 TS 还要 1 个 slot 才能推进; 再 +1: IO(d) 等 CS(d+1) close (截面跨日读 d−1 槽位,
  //   见 store::Store::io_try_open), d 的 slot 要多持到 d+1 结清 (其余 CS / IO 阶段的 slot 另算, 只影响吞吐不致死锁)
  static constexpr size_t kMinRingSlots = kHeldDays + 2;

  void begin_day(base::Ymd date, const Day &day) {
    push_day(day);
    dag_.at_day_start(date);
    meta_.reset();
    self().resampler().reset();
    for (core::ResamplerMin2Bin &r : min2bin_)
      r.reset();
    core::clocked(&core::NodeClock::label, [&] { dag_.label.day_begin(); });
  }

  // 收盘: 末分钟 (收盘集合竞价 → L_1min 254) 没有后续源单位触发结算, 这里 advance 到收盘 (补齐到 254 含),
  // 末分钟级联写 L_1day 收盘行; 须在标签收盘结算之前 (day_end 可能 ts_close 本日).
  // 无数据日照走 (255 根空 bar 逐分钟级联收行 / 标签日历), 各节点按自身的无成交约定给值 —— 本类不认识"缺数据", 不特判任何特征
  void end_day(Store &store) { close_day(releaser(store)); }
  // 实盘临时整日 (features/engine/compute/intraday/Bar.hpp): 同一收盘路径, 结清不计 (临时日不进日流控)
  void end_day() {
    close_day([](size_t) {});
  }

  base::Ymd date() const { return dag_.date_; } // 当日 (begin_day 之后)

  // 时钟推进到 L_1min 分钟 m 起点: 逐分钟结算 m 之前尚未结算的分钟 (事件空窗的分钟一并补齐), 每分钟 close_minute.
  //   回测: 由本资产下一个源单位 (compute_and_store) / 档组内逐分钟推进 (Bar 缺源资产) / 收盘 (end_day) 调.
  //   实盘: 推进到此刻已走完的分钟 n 后对全部资产调 advance(n) (收行 n − 1), 再逐拍调 core::Cs::compute_and_store(t):
  //         CS 在分钟末级联读 L_1min 行 m (该分钟收行的更粗层另读其行), 不能等本资产下一个源单位才结算 (冷门股可能几分钟无事件 → 读到空行, 回测 ≠ 实盘).
  //   结算时刻不影响值 (onMinute 域只读 MinuteData / 分钟边界), 两种触发写出同一行.
  void advance(size_t m) noexcept {
    while (self().resampler().roll(m)) {
      TRACE_N("TS_Minute");
      close_minute(dag_.minute_data.index);
    }
  }

  // 回测区间末 (最后一日 end_day 之后): 悬挂日全部按最近收盘价结算并归还句柄
  void finish_all(Store &store) { dag_.label.finish_all(writer(), releaser(store)); }

  // 续算点 (区间末日 end_day 之后 / finish_all 之前): 日句柄环游标 + DAG (节点跨天态 + 标签悬挂环).
  // 句柄不存 (槽位随轮而变), 续算时由 resume 按尾窗日重给; 元数据 / 重采样器 / 分钟箱都是日内态 (begin_day 归零)
  template <class Ar>
  void snap(Ar &ar) {
    ar(cur_);
    dag_.snap(ar);
  }

  // 续算接回 (首个新日 begin_day 之前): rec = 续算点里本资产的记录 (读回跨天态), tail = 尾窗日句柄 (老 → 新, 末个 = 快照日) 依次进日句柄环
  void resume(std::span<const std::byte> rec, std::span<const Day> tail) {
    base::snap::Load in(rec);
    snap(in);
    assert(in.done() && "续算点记录长于核的 snap 清单");
    assert(!tail.empty() && tail.size() <= rule::kPendDays);
    for (size_t age = 0; age < rule::kPendDays; ++age)
      days_[(cur_ + rule::kPendDays - age) % rule::kPendDays] = age < tail.size() ? tail[tail.size() - 1 - age] : Day{};
    day_ = days_[cur_];
  }
  // 回测日流控 (resume 之后): 快照时已归还的尾窗日在本轮计数里即刻 ts_close (老日先, 与 release_settled 同序); 仍持的随标签结清归还
  void close_settled(std::span<const Day> tail, Store &store) {
    for (size_t age = rule::kPendDays; age-- > 0;) {
      if (age >= tail.size()) {
        assert(!dag_.label.held(age) && "续算: 尾窗之外仍有悬挂日 (尾窗须覆盖悬挂日环)");
        continue;
      }
      if (!dag_.label.held(age))
        store.ts_close(day_at(age));
    }
  }

protected:
  // sub = 本库 A 轴下标 (张量列); axis 给全局 id (dag 的 fund_panel 行)
  Ts(const fund::Panel &fund, const data::fund::PoolAxis &axis, size_t sub)
      : asset_id_(sub), dag_(fund, axis.global(sub)), min2bin_(make_min2bin(dag_, std::make_index_sequence<std::size(core::kBinData)>{})) {}

  // 标签落盘口 (标签类的 writer): put<col, n> = write_label; rows<col> = LB 块偏移 col 的落盘行 (kLabRows)
  struct LabelWriter {
    Ts *core;
    template <size_t COL, size_t N>
    void put(size_t label_min, const float *values, size_t days_ago) const {
      core->template write_label<COL, N>(label_min, values, days_ago);
    }
    template <size_t COL>
    static constexpr const node::LabelRows &rows() {
      static_assert(COL < Label::kMinLabelCount);
      return kLabRows[COL];
    }
  };
  // 标签回调 (L_sec 路径的分钟锚定也用)
  LabelWriter writer() { return {this}; }
  auto releaser(Store &store) {
    return [this, &store](size_t days_ago) { store.ts_close(day_at(days_ago)); };
  }

  Day day_{}; // 本日写句柄 (= days_[cur_]), 热路径直接用
  size_t asset_id_;
  Dag dag_;
  node::MetaTracker meta_; // ts_valid 元列状态机 (begin_day 重置; Lob 档每笔另喂 on_tick)
  // minute_data → 层 L_5min + i 的 bar (core::kBinData[i], 分钟箱层 + L_1day; 两档共用, 档钩子 resampler() 只管源 → 分钟)
  std::array<core::ResamplerMin2Bin, std::size(core::kBinData)> min2bin_;

private:
  Derived &self() { return static_cast<Derived &>(*this); }

  template <class Release>
  void close_day(Release &&release) {
    advance(kTradeMinutesPerDay);
    core::clocked(&core::NodeClock::label, [&] { dag_.label.day_end(writer(), release); });
    dag_.minute_data.clear();
    for (BinData core::Root::*b : core::kBinData)
      (dag_.*b).clear();
  }

  template <size_t... I>
  static std::array<core::ResamplerMin2Bin, std::size(core::kBinData)> make_min2bin(Dag &d, std::index_sequence<I...>) {
    return {core::ResamplerMin2Bin(d.minute_data, d.*core::kBinData[I], L_5min + I)...};
  }

  // 分钟箱重采样只跑本档落盘的层 (档缺的层无人读 BinData; 节点引 min<N>_data / day_data 须其层在 TIER_LEVELS 登记)
  static constexpr std::array<bool, std::size(core::kBinData)> kBinUsed = []<size_t... I>(std::index_sequence<I...>) {
    return std::array{T::has(L_5min + I)...};
  }(std::make_index_sequence<std::size(core::kBinData)>{});

  // 分钟 m 结算 (MinuteData 末 bar = 分钟 m): 分钟 bar + 成交位并入 L_1min 以上各层当前行 → 分钟 m 末秒收行的层逐层 close_row (细 → 粗)
  // → 有成交则标签 (只读 MinuteData, 写标签列; 与各层行无关)
  void close_minute(size_t m) {
    assert(m == dag_.minute_data.index && "close_minute: MinuteData 末 bar 不是分钟 m");
    const bool traded = dag_.minute_data.traded();
    meta_.on_minute(traded);
    for (size_t i = 0; i < min2bin_.size(); ++i)
      if (kBinUsed[i])
        min2bin_[i].accumulate();
    for_each_close<L_1min>(m, [&]<size_t LVL>(size_t r) { close_row<LVL>(r); });
    if (traded)
      core::clocked(&core::NodeClock::label, [&] { dag_.label.minute_closed(m, writer()); });
  }

  // 层 LVL 收行 r: 出该层 bar (L_1min 的 bar 已由档重采样器出) → 该层节拍域 → 写整行 + ts_valid (每行都写, L_1min 及以上稠密; 有成交 = ts_valid 非零).
  // 档没有该层也照走节拍域 (两档同一路径), 只是不出 bar / 不落盘
  template <size_t LVL>
  void close_row(size_t r) {
    if constexpr (LVL != L_1min && T::has(LVL))
      min2bin_[LVL - L_5min].emit(r);
    dag_.template run<beat_of(LVL)>();
    if constexpr (LVL == L_1day)
      dag_.template run<Trigger::onSettle>();
    const float flag = meta_.flag<LVL>();
    if constexpr (T::has(LVL)) {
      constexpr size_t F = MetaOf<T, LVL>::ts_valid;
      static_assert(F < T::kLevels[LVL].n_fields, "L_1min 及以上每层必须有 ts_valid 列");
      core::clocked(&core::NodeClock::write, [&] {
        store::ts_write_row<LVL>(day_, r, asset_id_, dag_);
        store::ts_write<LVL>(day_, r, F, asset_id_, flag);
      });
    }
  }

  // ---- 日句柄环 ----
  // days_[cur_] = 当日 (= day_), days_ago 天前的句柄 = days_[(cur_ − days_ago) mod PEND]; 与标签悬挂日环下标同步
  void push_day(const Day &day) {
    cur_ = (cur_ + 1) % rule::kPendDays;
    days_[cur_] = day;
    day_ = day;
  }

  const Day &day_at(size_t days_ago) const {
    assert(days_ago < rule::kPendDays);
    const Day &d = days_[(cur_ + rule::kPendDays - days_ago) % rule::kPendDays];
    assert(d && "日句柄环: 该日尚未 begin_day");
    return d;
  }

  // 分钟 label_min 的标签 (LB 块内偏移 COL 起的 N 个连续列) 写到 days_ago 天前那日: 以 label_min 为行末分钟的各层 (细 → 粗) 的那一行,
  // 层里没有的列 (该层滤掉的持有期组) 不写; 层 × 列编译期定, 每格只剩一次定址存储
  template <size_t COL, size_t N>
  void write_label(size_t label_min, const float *values, size_t days_ago) {
    static_assert(N >= 1 && COL + N <= Label::kMinLabelCount);
    const Day &d = days_ago == 0 ? day_ : day_at(days_ago);
    for_each_close<L_1min>(label_min, [&]<size_t LVL>(size_t r) {
      [&]<size_t... I>(std::index_sequence<I...>) { (write_cell<LVL, COL + I>(d, r, values[I]), ...); }(std::make_index_sequence<N>{});
    });
  }
  template <size_t LVL, size_t C>
  void write_cell(const Day &d, size_t r, float v) {
    if constexpr (kLabCol[LVL][C] != kNoCol)
      store::ts_write<LVL>(d, r, kLabCol[LVL][C], asset_id_, v);
  }

  // 标签列定址: [层][LB 块偏移] → 列下标 (本层没有 = kNoCol). 由字段表 LB(port) 行直连标签类 enum Out 生成 (LabCols)
  static constexpr std::array<std::array<size_t, Label::kMinLabelCount>, kLevelCount> kLabCol = []<size_t... L>(std::index_sequence<L...>) {
    return std::array{LabCols<T, L>::template get<Label>()...};
  }(std::make_index_sequence<kLevelCount>{});
  static_assert([] {
    size_t total = 0;
    for (size_t l = 0; l < kLevelCount; ++l) {
      if (!T::has(l))
        continue;
      const std::span<const FieldInfo> fs{T::kLevels[l].fields, T::kLevels[l].n_fields};
      if (!kind_contiguous(fs, FeatureDataType::LB))
        return false;
      total += count_of_kind(fs, FeatureDataType::LB);
    }
    return (total > 0) == (Label::kMinLabelCount > 0);
  }(),
                "各层 LB 列须连续; 落不落标签: 字段表 LB 列与标签类须一致");

  // 标签列落盘行: LB 块偏移 c → 以 m 为行末分钟的层里有 c 列的 m 集 (LabelHold 只结算这些行)
  static constexpr std::array<node::LabelRows, Label::kMinLabelCount> kLabRows = [] {
    std::array<node::LabelRows, Label::kMinLabelCount> rows{};
    for (size_t m = 0; m < kTradeMinutesPerDay; ++m)
      for (size_t l = L_1min; l < kLevelCount; ++l)
        if (kMinuteClose[m].mask >> l & 1u)
          for (size_t c = 0; c < Label::kMinLabelCount; ++c)
            if (kLabCol[l][c] != kNoCol)
              rows[c].set(m);
    return rows;
  }();
  static_assert(Label::rows_ok(kLabRows), "标签列落盘行不合标签类的约束 (Label::rows_ok)");

  std::array<Day, rule::kPendDays> days_{}; // 日句柄环 (开盘型跨日回填 / 延迟 ts_close)
  size_t cur_ = rule::kPendDays - 1;        // 首个 push_day 推到 0
};

} // namespace features::core
