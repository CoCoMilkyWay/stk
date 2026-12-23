#pragma once

#include "features/engine/compute/intraday/Status.hpp" // intraday::status::State
#include "features/engine/pool/Panel.hpp"              // pool::Temp
#include "features/engine/schema/Close.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "features/engine/store/write/Store.hpp" // store::Slot / store::Handle
#include "features/engine/tier/bar/minute/Bar1mDay.hpp"
#include "lib/base/thread/Exec.hpp"
#include "lib/base/time/Date.hpp"

#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace features::fund {

class Panel;

} // namespace features::fund

namespace features::intraday {

// ============================================================================
// 日内特征库: 实盘 Bar 档一库 (回测的同一条 TS → CS 路径, 只差源与调度): 库末日续算点接回 → 临时整日 → 今日逐分钟推进, 张量在内存, 不入库
//   链日 days(): [0] 库末日 (盘上读回) → 临时整日 (库末日之后、今天之前的交易日) → 末个 = 今天.
//     临时整日: 正式库的 L_1day 行 D 要 D+1 盘前表, 盘中 T 的库末日至多 T 前第二个交易日 (见 features/engine/fund/Panel.hpp), 中间的日由这里先收.
//     与回测逐件同形: 源 = bar1m 分片 (Bar1mDay::load) / 基本面 = 实盘面板 (fund::Panel::build_live: 次日盘前格承接补) /
//     TS = bar::Core::feed 整日 [0, 255) + end_day (收 L_1day 行, 结清不计) / CS = 整日逐拍; 收完各核另记一份临时续算点 (内存, 同 snapshot.bin 的记录)
//   前提 (why, 构造另断言): 定轴库 (all.bar / 子池 Bar) 落盘齐且可续算 (resumable, 与回测续算同一判据), 临时整日的 bar1m 与基本面 (live_day) 已同步;
//     子池另须上游 all.bar 同样可实盘 (成员 = 其选股表, 源行落在其临时整日上即读上游日内特征库的内存行)
//   今天与回测逐件同形: 核 = core::Ts::resume (续算点读回 + 尾窗句柄接环; 不走日流控) / 库末日格 = store::Slot::load (同 seed) / 成员 = pool::Panel::build (临时整日 + 今天) /
//     TS 推进 = bar::Core::feed (回测整日 [0, 255) ⇄ 实盘 [已推进, 此刻) + advance(此刻) 收行) / CS = core::Cs 逐拍 compute_and_store (全轴收行之后)
//   源 = 今日 Bar1mDay (与 bar1m 分片同一写法); 调度 = rows_at (行情时刻 → 已走完的 L_1min 行); 末行 (收盘集合竞价, 连同 L_1day 收行 / 盘后推进基本面) 盘中不收: n ≤ kRows
//   日句柄环: 链日各一格 (库末日盘上读回; CS 跨日 as-of / 读端承接读前一链日) + 更早尾窗日共用一个垫格 (只收标签回填, 无人读; 实盘不结算标签)
//   重放 (TS 是资产局部纯函数): 已推进行的源变了 (缺口补到 / 分钟 K 补精确) 的那几只从续算点 (有临时整日 = 临时续算点) 重建、重推到此刻; 截面从最早变动的拍起重算 (截面只读张量行)
//   读端: 日源 (features/engine/store/read/Load.hpp PlanAt::view 的契约, 与盘上日 DiskDay 对仗) 经 col 取链日的行 (今天只取已收行)
//   数学档: TS 一侧 (intraday/Bar.cpp) 与 FeedBar 同为 PRECISE, CS 一侧 (intraday/BarCs.cpp) 与 StageCs 同为 FAST —— 逐位同回测全系于此
// ============================================================================
class Bar {
public:
  static constexpr size_t kRows = kTradeMinutesPerDay - 1;
  // 行情时刻 sec (当日秒) 已走完的 L_1min 行数: 行 m 的墙钟末 ≤ sec, 至多 kRows
  static size_t rows_at(int sec);

  // 库 lib 到今天 today 之间的临时整日: 库末日之后、today 之前的交易日 (升序)
  static std::vector<base::Ymd> tmp_days(const store::Lib &lib, base::Ymd today);
  // 池 pool 的 Bar 库能否今天 (today) 实盘; 可 → 空
  static std::string why(const std::string &pool, base::Ymd today);

  // lib = 定轴 Bar 库清单; fund = 实盘面板 (fund::Panel::build_live(库日期轴 + 临时整日)); up = 子池: 上游 all.bar 的日内特征库 (只构造时读其临时整日), all.bar = nullptr;
  //   面板可仍在建: 先并行读回盘上两件 (库末日格 / 续算点) + 临时整日的 bar1m 并备好日句柄格, 要接回核时才等它; ex = 推进用的线程池 (活过本对象)
  Bar(base::exec::ForkJoin &ex, const store::Lib &lib, base::Ymd today, std::shared_future<std::shared_ptr<const fund::Panel>> fund, const Bar *up);
  ~Bar();
  Bar(const Bar &) = delete;
  Bar &operator=(const Bar &) = delete;

  const store::Lib &lib() const { return lib_; }
  const std::vector<base::Ymd> &days() const { return days_; } // 链日: [0] = 库末日, [1, 末) = 临时整日, 末个 = 今天
  base::Ymd today() const { return days_.back(); }
  size_t A() const { return lib_.axis.size(); }
  size_t rows() const { return n_; }                                    // 已推进的 L_1min 行数
  size_t closed(size_t level) const { return level_closed(level, n_); } // 层 level 今日已收的行数
  uint64_t replays() const { return replays_; }                         // 有重放的拍数 (变了 = 今日已收行有改写)
  pool::Tmp tmp() const;                                                // 临时整日 (all.bar: 下游子池选股的源行)
  // 此刻状态 (公告板 features/engine/compute/intraday/Status.hpp 的一行): feed = 今天在推进; holes = 池内当日有缺口的只
  status::State state(bool feed, size_t holes) const;

  // src = 今日 [A][255] 分钟根 (本库 A 轴; 与上一拍的源交换: 换回的作下一拍的缓冲); 推进到 L_1min 行 n (不含, ≤ kRows; 不足已推进 = 只核对)
  void feed(bar::Bar1mDay &src, size_t n);
  // 链日 i 层 level 行 t 列 f 的全轴 A 格 (今天: 行须 < 该层已收行数)
  const FeatureFloat *col(size_t level, size_t t, size_t f, size_t i) const;
  // 此刻可成交码 [A] (可买 1 | 可卖 2, 同 lb_entry_ok 的码): Tradable 最细层 L_5min 末收行 (尚无 = 前一链日末行); 无值 = 0
  void tradable(std::vector<uint8_t> &out) const;
  // 盘后对拍: 正式库落了的链日 (bar1m 同步后续算) → 逐层逐列比 (临时整日全部行 / 今天已收的行; f16 逐位, NaN 同 NaN), 一日一节 Markdown; 都未落 → 空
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
  using Slot = store::Slot<bar::Tier>;
  using Day = store::Handle<bar::Tier>;

  // CS 一侧 (intraday/BarCs.cpp, FAST): 建 (成员: 临时整日 + 今天) / 开一日 (写 cs_valid) / 截面一拍 / 收一日
  static Cs *cs_open(const store::Lib &lib, const fund::Panel &fund, std::span<const base::Ymd> days, const pool::Tmp *up);
  static void cs_begin(Cs &cs, const Day &day, const Day &prev, base::Ymd d, base::Ymd p);
  static void cs_beat(Cs &cs, size_t t);
  static void cs_end(Cs &cs);
  // TS 一侧: 资产 as 的核由续算点重建 (尾窗句柄接到其所在链日) / 开今天 / 临时整日 i 整日推进 + 收盘 / 推进分钟 [m0, m1) 并收行 m1 − 1
  void rebuild(std::span<const size_t> as);
  void open(std::span<const size_t> as);
  void whole(const bar::Bar1mDay &src, size_t i);
  void advance(const bar::Bar1mDay &src, std::span<const size_t> as, size_t m0, size_t m1);
  Day day(size_t i) const; // 链日 i 的句柄
  size_t base() const;     // 续算点所在的链日: 无临时整日 = 0 (库末日), 否则末个临时整日

  base::exec::ForkJoin &ex_;
  store::Lib lib_;
  std::vector<base::Ymd> days_;
  std::shared_ptr<const fund::Panel> fund_;
  std::vector<size_t> all_;                  // [A] 全轴 0..A−1
  std::vector<std::unique_ptr<Slot>> slots_; // [0] 垫格 / [1 + i] 链日 i
  std::unique_ptr<Ts, TsDel> ts_;
  std::unique_ptr<Cs, CsDel> cs_;
  bar::Bar1mDay fed_; // 上一拍的源 (行 [0, n_) = 已推进的, 重放判据)
  size_t n_ = 0;
  uint64_t replays_ = 0;
};

} // namespace features::intraday
