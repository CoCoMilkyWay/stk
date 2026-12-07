#pragma once

#include "features/Bar1mDay.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureStore.hpp" // StoreSlot / StoreDay
#include "misc/date.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace fund {
class Panel;
}

// ============================================================================
// 实盘 Bar 档一库 (盘中逐分钟; 回测的同一条 TS → CS 路径, 只差源与调度): 库末日收盘态 (snapshot.bin) 接回 → 今日逐分钟推进, 张量在内存, 不落盘
//   前提: 库清单末日 = 今天的前一交易日, 续算点对得上 (ComputeService resumable); 只定轴库 (all.bar / 子池 Bar)
//   日句柄环: 今日一格 + 库末日一格 (盘上整层读回: CS 跨日 as-of / 因子层承接读它) + 更早尾窗日共用一个垫格
//     (只收标签回填, 无人读; 实盘不结算标签, 不计 ts_close)
//   推进 feed(src, n): 今日 L_1min 行 [已推进, n) — TS 全轴各资产逐行 compute_and_store (有 bar) / advance, 再 advance(m + 1) 收行 m
//     (TS 是资产局部纯函数, 各资产并行各推一段, 与回测同序同值); CS 逐拍 compute_and_store(m) (全轴收行之后)
//   已推进的行的源变了 (缺口补到 / 分钟 K 改写) → 从续算点重放到 n (核由快照重建; 重放一日只要秒级)
//   末行 (收盘集合竞价, 连同 L_1day 收行 / 盘后推进基本面) 盘中不收: n ≤ kRows
//   数学档: TS 一侧 (LiveBar.cpp) 与 FeedBar 同为 PRECISE, CS 一侧 (LiveBarCs.cpp) 与 StageCs 同为 FAST —— 逐位同回测全系于此
// ============================================================================
class LiveBar {
public:
  static constexpr size_t kRows = TRADE_MINUTES_PER_DAY - 1;

  // lib = 定轴 Bar 库清单; fund = 按库日期轴建的基本面面板 (fund::Panel::build(lib.dates), 与回测同一切片)
  LiveBar(const FeatureLib &lib, misc::Ymd today, std::shared_ptr<const fund::Panel> fund);
  ~LiveBar();
  LiveBar(const LiveBar &) = delete;
  LiveBar &operator=(const LiveBar &) = delete;

  const FeatureLib &lib() const { return lib_; }
  misc::Ymd today() const { return today_; }
  misc::Ymd prev() const { return lib_.dates.back(); }
  size_t A() const { return lib_.axis.size(); }
  size_t rows() const { return n_; }             // 已推进的 L_1min 行数
  uint64_t replays() const { return replays_; } // 重放次数 (诊断)

  // src = 今日 [A][255] 分钟根 (本库 A 轴, has = 当日有成交); 推进到 L_1min 行 n (不含, ≤ kRows; 小于已推进 = 只核对)
  void feed(const Bar1mDay &src, size_t n);
  // 层 lvl 行 t 列 f 的全轴 A 格: 今日 (行须 < 该层已收行数) / prev = 库末日
  const feature_storage_t *col(size_t lvl, size_t t, size_t f, bool prev) const;
  // 层 lvl 今日已收的行数 (L_1min 行 [0, rows()) 收过的该层行)
  size_t closed(size_t lvl) const;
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
  void rebuild(); // 各资产核由续算点重建 + 接回句柄环 + begin_day (TS 一侧)
  void advance(const Bar1mDay &src, size_t n0, size_t n1);

  FeatureLib lib_;
  misc::Ymd today_;
  std::shared_ptr<const fund::Panel> fund_;
  std::vector<std::unique_ptr<Slot>> slots_; // [kToday] 今日 / [kPrev] 库末日 / [kPad] 更早尾窗日的垫格
  std::unique_ptr<Ts, TsDel> ts_;
  std::unique_ptr<Cs, CsDel> cs_;
  std::vector<Bar1m> fed_; // [A][255] 已推进行的源 (重放判据)
  std::vector<uint8_t> has_;
  size_t n_ = 0;
  uint64_t replays_ = 0;
};
