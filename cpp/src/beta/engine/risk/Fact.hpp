// Fact — 数据条件 (beta/engine/risk/Cond.hpp fact ≠ Title) 的判据: 每次触发合成一篇 Doc (标题 = 读数, 无附件), 并进公告事件后与标题条件同一条路 (去重 / 窗 / 统计 / 审阅)
//   源两路: 个股历史事件 data::asset::Events (GUI 线程从 asset::Info 拷出的快照 Facts, 随 seq 换代) ⇄ all.bar 日行 (原料带 Strip + 收盘带 Tape)
//   发布时刻: 业绩预告 / 快报 / 股东户数 / 龙虎榜只有日期 → 记作收盘后 (data::asset::kAfterClose, 基准行 = 发布日; 实为盘前发布的则漏掉首日反应, 偏保守);
//     复牌 / 摘帽 = 当日 0 点 (基准行 = 停牌末日 / 警示末日); 行情判据 = 判据行收盘后 (基准行 = 判据行)
//   各判据的口径见条件表的情形; 事件型的首次 = 此前 kFresh 个交易日内未曾触及; 状态型 = 状态亮着即每 hold (条件表) 个交易日记一件
// Tape — all.bar 日行的收盘 (不复权) / 成交额 + 交易码 (含几项基本面状态位), 全行全轴 (行情 / 基本面判据与暴跌段 beta/engine/risk/Crash.hpp 同读)
#pragma once

#include "beta/engine/risk/Event.hpp"
#include "data/engine/asset/Event.hpp"
#include "features/engine/pool/Select.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace data::asset {
struct Info;
}

namespace beta::risk {

struct Facts {
  data::asset::Events events;     // [全局 id] → 个股历史事件 (seq = 构建代)
  std::vector<std::string> names; // [全局 id] 简称 (报告用)
  std::vector<base::Ymd> trade;   // 交易日历 (升序)
};
// asset::Info 的快照 (GUI 线程; Risk 页 / 日结共用, 随 events.seq 换代)
std::shared_ptr<const Facts> facts_of(const data::asset::Info &info);

// 交易码位
inline constexpr uint8_t kTraded = 1, // 当日有成交
    kLimitDown = 2,                   // 收盘封跌停 (有成交 ∧ 收盘价点可买不可卖)
    kLimitUp = 4,                     // 收盘封涨停 (有成交 ∧ 收盘价点可卖不可买)
    kNegEquity = 8,                   // 归母普通股权益 < 0 (MRQ)
    kHighLev = 16,                    // 资产负债率 > kLevMax (MRQ)
    kLossSmall = 32,                  // 归母净利 TTM < 0 ∧ 营收 TTM < kRevSmall
    kArHeavy = 64;                    // 应收账款 (MRQ) > 营收 TTM
struct NoticeDay {
  _Float16 turn, open, pre; // 换手 / 开盘 / 下一交易日的除权前收, 保留日行原精度
  bool ordinary;            // 下一交易日已上市满 365 日, 非 ST 且无预警
};
struct Tape {
  std::shared_ptr<const features::pool::Strip> strip;
  std::vector<float> close;      // [行 · A] 收盘 (不复权; 无成交 = 0)
  std::vector<float> amount;     // [行 · A] 成交额 [元] (无成交 = 0)
  std::vector<uint8_t> code;     // [行 · A] 交易码
  std::vector<NoticeDay> notice; // [行 · A] 公告联合条件
  uint8_t at(size_t r, size_t a) const { return code[r * strip->A() + a]; }
};
// 收盘带与原料带同长 (全期 / 近期); 取消 / 库判废 → nullptr
std::shared_ptr<const Tape> tape(const features::store::Lib &lib, std::shared_ptr<const features::pool::Strip> t, const std::atomic<bool> &cancel,
                                 base::Progress &prog);

inline constexpr int kFresh = 60;                                // 首次: 此前这么多个交易日内未曾触及
inline constexpr int kParRun = 10;                               // 面值: 连续第几个交易日
inline constexpr int kHalt = 5, kHaltLong = 20;                  // 停牌复牌: 连续停牌交易日数的两档下限
inline constexpr float kHolderUp = 0.3f;                         // 股东户数较上期增幅
inline constexpr int kLimitFresh = 20;                           // 龙虎榜换手率: 此前这么多个交易日内未曾因此上榜
inline constexpr int kUpWin = 10, kUpRun = 4;                    // 涨停潮: 近 kUpWin 个交易日收盘涨停 ≥ kUpRun 次
inline constexpr float kLevMax = 0.9f;                           // 资产负债率上限
inline constexpr float kRevSmall = 1.0f;                         // 小营收 [亿元]
inline constexpr int kAmtShort = 5, kAmtLong = 60, kAmtMid = 20; // 成交额: 放大 = 近 kAmtShort 日均 / 近 kAmtLong 日均; 枯竭 = 近 kAmtMid 日均
inline constexpr float kAmtSurge = 3.0f, kAmtDry = 5e6f;         // 放大倍数下限 / 枯竭的日均额上限 [元]

// 全部数据条件的合成篇 (发布时刻升序之前的原序; 只收 A 轴上的)
std::vector<Doc> fact_docs(const Facts &f, const Tape &tp);
// 日结只收命中的 (标的, 条件, 日期), 不构造审阅用的标题
void fact_hits(const Facts &f, const Tape &tp, const CondDates &since, std::vector<Event> &out);
uint64_t facts_fp(const Facts &f, uint64_t h);

} // namespace beta::risk
