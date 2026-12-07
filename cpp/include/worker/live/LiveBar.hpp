#pragma once

#include "features/Bar1mDay.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureStore.hpp" // StoreSlot / StoreDay
#include "misc/date.hpp"
#include "misc/exec.hpp"

#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace fund {
class Panel;
}

// ============================================================================
// 日内特征库: 实盘 Bar 档一库 (盘中逐分钟; 回测的同一条 TS → CS 路径, 只差源与调度): 库末日续算点接回 → 今日逐分钟推进, 张量在内存, 不落盘
//   前提 (why, 构造另断言): 定轴库 (all.bar / 子池 Bar) 续算到今天的前一交易日且可续算 (resumable, 与回测续算同一判据); 子池另须上游 all.bar 落到同日 (成员 = 其选股表)
//   与回测逐件同形: 核 = CoreTs::resume (续算点读回 + 尾窗句柄接环; 不走日流控) / 库末日格 = StoreSlot::load (同 seed) / 成员 = pool::Panel::build({今天}, 库清单) /
//     TS 推进 = CoreBar::feed (回测整日 [0, 255) ⇄ 实盘 [已推进, 此刻) + advance(此刻) 收行) / CS = CoreCs 逐拍 compute_and_store (全轴收行之后)
//   源 = 今日 Bar1mDay (与 bar1m 分片同一写法); 调度 = rows_at (行情时刻 → 已走完的 L_1min 行); 末行 (收盘集合竞价, 连同 L_1day 收行 / 盘后推进基本面) 盘中不收: n ≤ kRows
//   日句柄环: 今日一格 + 库末日一格 (盘上读回: CS 跨日 as-of / 读端承接读它) + 更早尾窗日共用一个垫格 (只收标签回填, 无人读; 实盘不结算标签)
//   重放 (TS 是资产局部纯函数): 已推进行的源变了 (缺口补到 / 分钟 K 补精确) 的那几只从续算点重建、重推到此刻; 截面从最早变动的拍起重算 (截面只读张量行)
//   读端: 日源 (gui/engine/Load.hpp PlanAt::view 的契约, 与盘上日 DiskDay 对仗) 经 col 取今日已收行 / 库末日行
//   数学档: TS 一侧 (LiveBar.cpp) 与 FeedBar 同为 PRECISE, CS 一侧 (LiveBarCs.cpp) 与 StageCs 同为 FAST —— 逐位同回测全系于此
// ============================================================================
class LiveBar {
public:
  static constexpr size_t kRows = TRADE_MINUTES_PER_DAY - 1;
  // 行情时刻 sec (当日秒) 已走完的 L_1min 行数: 行 m 的墙钟末 ≤ sec, 至多 kRows
  static size_t rows_at(int sec);

  // 池 pool 的 Bar 库能否今天实盘 (prev = 今天的前一交易日); 可 → 空
  static std::string why(const std::string &pool, misc::Ymd prev);

  // lib = 定轴 Bar 库清单; fund = 只承接的基本面面板 (fund::Panel::build_carry(prev): 日内 Fund 节点输出口全来自续算点, 面板只供 D 轴 / 资产态 / Stream 构造);
  //   面板可仍在建: 先并行读回盘上两件 (库末日格 / 续算点) 并备好日句柄格, 要接回核时才等它; ex = 推进用的线程池 (活过本对象)
  LiveBar(misc::exec::ForkJoin &ex, const FeatureLib &lib, misc::Ymd today, std::shared_future<std::shared_ptr<const fund::Panel>> fund);
  ~LiveBar();
  LiveBar(const LiveBar &) = delete;
  LiveBar &operator=(const LiveBar &) = delete;

  const FeatureLib &lib() const { return lib_; }
  misc::Ymd today() const { return today_; }
  misc::Ymd prev() const { return lib_.dates.back(); }
  size_t A() const { return lib_.axis.size(); }
  size_t rows() const { return n_; }                                // 已推进的 L_1min 行数
  size_t closed(size_t lvl) const { return level_closed(lvl, n_); } // 层 lvl 今日已收的行数
  uint64_t replays() const { return replays_; }                     // 有重放的拍数 (变了 = 今日已收行有改写)

  // src = 今日 [A][255] 分钟根 (本库 A 轴; 与上一拍的源交换: 换回的作下一拍的缓冲); 推进到 L_1min 行 n (不含, ≤ kRows; 不足已推进 = 只核对)
  void feed(Bar1mDay &src, size_t n);
  // 层 lvl 行 t 列 f 的全轴 A 格: 今日 (行须 < 该层已收行数) / prev = 库末日
  const feature_storage_t *col(size_t lvl, size_t t, size_t f, bool prev) const;
  // 此刻可成交码 [A] (可买 1 | 可卖 2, 同 lb_entry_ok 的码): Tradable 最细层 L_5min 末收行 (尚无 = 库末日末行); 无值 = 0
  void tradable(std::vector<uint8_t> &out) const;
  // 盘后对拍: 正式库落了今天 (bar1m 同步后续算) → 逐层逐列比已收的行 (f16 逐位, NaN 同 NaN), 出 Markdown 一节; 未落 → 空
  std::string check() const;

private:
  struct Ts;
  struct Cs;
  struct TsDel {
    void operator()(Ts *) const;
  };
  struct CsDel {
    void operator()(Cs *) const;
  };
  using Slot = StoreSlot<bar::Tier>;
  using Day = StoreDay<bar::Tier>;

  // CS 一侧 (LiveBarCs.cpp, FAST): 建 (当日成员 + 写 cs_valid) / 截面一拍
  static Cs *cs_open(const FeatureLib &lib, const fund::Panel &fund, misc::Ymd today, const Day &day, const Day &prev);
  static void cs_beat(Cs &cs, size_t t);
  // TS 一侧: 资产 as 的核由续算点重建 (resume) + begin_day 今日 / 推进分钟 [m0, m1) 并收行 m1 − 1
  void resume(std::span<const size_t> as);
  void advance(const Bar1mDay &src, std::span<const size_t> as, size_t m0, size_t m1);

  misc::exec::ForkJoin &ex_;
  FeatureLib lib_;
  misc::Ymd today_;
  std::shared_ptr<const fund::Panel> fund_;
  std::vector<size_t> all_;                  // [A] 全轴 0..A−1
  std::vector<std::unique_ptr<Slot>> slots_; // [kToday] 今日 / [kPrev] 库末日 / [kPad] 更早尾窗日的垫格
  std::unique_ptr<Ts, TsDel> ts_;
  std::unique_ptr<Cs, CsDel> cs_;
  Bar1mDay fed_; // 上一拍的源 (行 [0, n_) = 已推进的, 重放判据)
  size_t n_ = 0;
  uint64_t replays_ = 0;
};
