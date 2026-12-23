// 行情的账户一类 (market::quote::kAccount; 与外盘一类 Foreign.hpp 逐件对仗): 输入 + 类专属件 (全史 = 回放摘要 Equity ⇄ 当日 = 持仓 / 成交点 AccountView) + 一日的核 day_of (历史 / 当日同一核)
//
// 一日 = 收后持仓按各只分钟收计价 (无根沿用上一根, 首根前 = 前收; 缺口的估值按估价, 该槽成估值; 末槽对齐当日净值; 按成交时刻回推: 历史 = 账本的历史成交, 当日 = 券商今日成交)
//   → 时间加权指数的逐槽点位 → 根根首尾相接的一日 (开 = 上一槽, 首槽 = 前收; 收 = 本槽; 高 / 低 = 两者之极; 额 0; 日根包住全路径)
// 全史 (account_history, 价格库 worker; ⇄ foreign_history): 资金流水账本在日脊上回放 (自首条流水所在日起; 首日平于 1; 各日按该日的历史成交回推),
//   各日按 Series 的紧凑形打包 (篮子口径步长), 恒带分钟, 复权 1; 类专属件 = 回放摘要 Equity (含末日收后持仓、回放各日的历史成交点). 输入 AccountIn 一变整条重放
// 当日 (account_today, AccountFeed; ⇄ foreign_today): 接在回放末日之后才有: 持仓 (Holdings) × 新浪分钟收, 末槽 = 此刻净资产 (Holdings::now),
//   外部进出 = 券商持仓时取末日之后账本里的 (回放持仓 = 0); 券商持仓时今日成交按时刻回推 (股与现金腿, 费用按费率估); 全市场外 / 当日无成交的持仓不动
// 当日的来处 AccountFeed (live/app/hub/AccountHub 实现, GUI 线程: 输入来自券商快照; ⇄ 外盘一路 ForeignRoute)
// 成交 (历史成交 / 今日成交同形) 两用: 日内回推的成交 (trade_of) / 成交点 (mark_of, 一笔一点; 聚合见 rebin)
#pragma once

#include "lib/base/time/Date.hpp"
#include "lib/rule/Fee.hpp"
#include "live/broker/Broker.hpp" // Fill / Fills
#include "live/broker/Sides.hpp"
#include "live/pull/Nav.hpp"
#include "market/quote/base/Quote.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace state {
struct SharedData;
}

namespace market::quote {

// ---- 输入 (价格库请求的账户类; ⇄ ForeignIn) ----
struct AccountIn {
  uint64_t ledger = 0;  // 账本代 (live::ledger::generation)
  live::nav::Spot spot; // 库轴外持仓 (ETF / LOF) 的券商现价, 记于今日
  rule::Fee fee;        // 税佣费率 (Config::fee)
  bool operator==(const AccountIn &) const = default;
};

// ---- 持仓 ----
// 一只持仓 = 回放的持仓 (流水代码 / 股 / 计价: 券商现价 / 回放末日收盘) + 全局 id (Ref::kNone = 资产轴外, 如 ETF / LOF)
struct Holding : live::nav::Hold {
  uint32_t id = Ref::kNone;
  bool operator==(const Holding &) const = default;
};
Holding holding(live::nav::Hold h); // 按流水代码在资产轴上查 id
// 账户的持仓 (AccountHub 给; 不可变, 持仓 / 成交一变才换): 券商实时持仓 (信用账户读到) 优先, 否则回放末日收后持仓 (Equity::hold);
//   净资产 net 计于各只的计价 px; 此刻 = net + 资产轴上有当日的各只 股 × (当日收 − px) (行情的账户当日 / Market 账户行同一份)
struct Holdings {
  bool broker = false;
  double net = 0;                                                         // > 0
  std::vector<Holding> list;                                              // 市值 (股 × 计价) 降序
  double amount = 0, buy = 0;                                             // 今日成交额 / 其中买入 [元] (券商成交; 回放 = 0)
  double weight(const Holding &h) const { return h.qty * h.price / net; } // 仓位 = 市值 / 净资产 (融资可合计超 1)
  double now(const Today *y) const;                                       // 此刻净资产; y 空 = net
  bool operator==(const Holdings &) const = default;
};

// ---- 成交点 (不可变): 每笔成交落 (日, 所在分钟根的槽; 竞价并入首根), 再按 (日, 档) 聚合 (档 = 每 span 槽, 上下午各自整除不跨午休), 档内同只合并; 买卖镜像 (live::Sides)
//   历史 = 账本的历史成交 (回放时出, 一分钟一档, Equity::trades), 当日 = 券商今日成交; AccountHub 并起来再按两档 (TradeBin) 各聚合一份 ----
struct TradeSec {
  std::string code, name;
  live::Sides<double> amount, qty; // 额 [元] / 股
};
struct TradeMark {
  base::Ymd date = 0;
  int slot = 0, span = 1;                                // 档的首槽 / 槽数
  live::Sides<double> amount;                            // 本档合计 [元]
  std::vector<TradeSec> secs;                            // 首见序
  double mid() const { return slot + (span - 1) / 2.0; } // 画在档的中间
};
struct Trades {
  std::vector<TradeMark> marks; // (日, 槽) 升序
};
// 成交点的两档 [槽]: NAV 日内栏 / NAV 主图
enum TradeBin : int { kBinIntra,
                      kBinDay,
                      kTradeBins };
inline constexpr int kBinSlots[kTradeBins] = {5, 30};
using TradeBins = std::array<std::shared_ptr<const Trades>, kTradeBins>; // [TradeBin]
static_assert(kSlots / 2 % kBinSlots[kBinDay] == 0 && kBinSlots[kBinDay] % kBinSlots[kBinIntra] == 0, "成交点的档: 上下午各自整除");
// t 的各点 (任意档) 按 span 槽一档重聚合
Trades rebin(const Trades &t, int span);
// 一笔成交 → 日内回推的成交: 槽 = 所在分钟根 (竞价并入首根), 至多到 last (券商时钟领先新浪也算已发生); 税佣按费率 fee 估 (live::fee; = Config::fee)
live::nav::Trade trade_of(const live::Fill &x, int last, const rule::Fee &fee);
// d 日的一笔成交 → 成交点 (一分钟一档)
TradeMark mark_of(base::Ymd d, const live::Fill &x);

// ---- 当日专属件 (Today::extra.account; ⇄ ForeignView): AccountHub 按 (回放, 快照) 拼, 一变才换; 无账户全史 = 空 ----
struct AccountView {
  std::shared_ptr<const Holdings> hold;             // 持仓 (Market 账户行的成分 / 当日四列; 空 = 无; 内容不变不换)
  std::shared_ptr<const std::vector<uint32_t>> fin; // 融资标的的全局 id (升序; 合并的两融条款 = Live Board 的 R; Market 个股名前的 R; 条款没拉过 = 空)
  TradeBins trades;                                 // 成交点两档 (日内栏 / 主图; 各空 = 无历史成交也未读到今日成交)
  std::string note;                                 // 账户行的悬停 (口径 + 持仓 + 累计盈亏)
};

// ---- 回放摘要 (类专属件, PriceView::extra.account; ⇄ ForeignClocks) ----
// 一日的资金基数 (回放各日 / 当日同一式): 前日末净值 nav0 + max(当日外部进出 flow, 0), ≤ 0 为 0
inline double fund_base(double nav0, double flow) { return std::max(nav0 + std::max(flow, 0.0), 0.0); }
// 回放的一日 (与账户 Series::daily 同序): 当日资金基数 (fund_base; 首日 0) / 收后累计真实盈亏 (首日末 = 0)
struct EquityDay {
  base::Ymd date = 0;
  double base = 0, pnl = 0;
};
// 回放末日净值 / 其后账本里的外部进出 / 回放各日外部进出之和 (累计净转入) / 末日收后持仓 / 逐日基数与累计真实盈亏 (非空) / 回放各日的历史成交点;
//   账户全史 = 时间加权指数 (前收 = 前一日指数, 恒带分钟); 当日 = 末日指数 × growth(nav, 净资产_s, 进出) (nav::intraday)
struct Equity {
  double nav = 0, after = 0, in = 0;
  std::vector<Holding> hold; // 计价 = 末日收盘
  std::vector<EquityDay> days;
  Trades trades; // 一分钟一档
  // 当日的外部进出 (同 nav::growth: 券商持仓计入末日后进出 after, 回放持仓不计) / 资金基数
  double today_flow(bool broker) const { return broker ? after : 0.0; }
  double today_base(bool broker) const { return fund_base(nav, today_flow(broker)); }
  // 此刻净资产: 当日接上 (y = 接上的当日; 空 = 未接) 且有持仓 = 持仓 × 当日 (Holdings::now), 否则回放末日净值
  double now(const Holdings *h, const Today *y) const { return h && y ? h->now(y) : nav; }
  // 日 day 指数 idx (该日前收指数 ref) 时的累计真实盈亏 (剔除出入金): 前日末累计 + 当日资金基数 × (idx / ref − 1);
  //   day 在回放日内 = 回放, 之后 = 当日 (基数 today_base(broker)); 基数 / 前收缺 → 当日末 (回放) / 前日末 (当日)
  double pnl(base::Ymd day, double idx, double ref, bool broker) const;
};
// 账户线上一点的读数 (NAV 主图 / 日内栏同一份): 前复权净资产 (从此刻净资产往前推) / 累计真实盈亏 + 对窗内前高的复权回撤 (比 / 金额) / 真正回撤 (盈亏对其前高)
struct EquityPt {
  double adj = 0, pnl = 0, dd_pct = 0, dd_adj = 0, dd_real = 0;
};
// 沿账户线自窗首点 (前收也算一点) 逐点推: adj = scale · 指数 (scale = 此刻净资产 / 此刻指数), 前高自窗首点起; step 须 eq 非空
struct EquityWalk {
  const Equity *eq;
  double scale;
  bool broker;
  double ahi = std::numeric_limits<double>::lowest(), phi = std::numeric_limits<double>::lowest();
  // 下一点: 所属日 day / 指数 idx / 该日前收指数 ref
  EquityPt step(base::Ymd day, double idx, double ref) {
    const double adj = scale * idx, p = eq->pnl(day, idx, ref, broker);
    ahi = std::max(ahi, adj), phi = std::max(phi, p);
    return {adj, p, ahi > 0.0 ? adj / ahi - 1.0 : 0.0, adj - ahi, p - phi};
  }
};
// 账户线的推法 (NAV 主图 / 日内栏同一份): 锚 = 此刻净资产 now ↔ 线末 (此刻) 的指数 idx; 无回放摘要 / 锚不可算 → 空
inline std::optional<EquityWalk> equity_walk(const Equity *eq, const Holdings *h, double now, double idx) {
  if (!eq || !(now > 0.0) || !(idx > 0.0))
    return std::nullopt;
  return EquityWalk{eq, now / idx, h && h->broker};
}

// ---- 一日 (历史 / 当日同一核; ⇄ project) ----
// 一只当日的根 (日根 ref = 前收 + 分钟根; 指针用到下次调用为止); nullptr = 无 (该只不动)
using DayOf = std::function<const Day *(const std::string &code)>;
// 账户一日 d (前一日净值 nav0 / 指数 idx0 = 本日前收) 的槽 [0, n): 持仓 d.hold 按 of 的分钟收计价, 槽晚于 s 的成交 trades 退回,
//   点位 = idx0 × growth(nav0, nav_s, d.flow) (nav::intraday)
Day day_of(const live::nav::Day &d, double nav0, double idx0, std::span<const live::nav::Trade> trades, size_t n, const DayOf &of);

// ---- 全史 (价格库 worker; ⇄ foreign_history) ----
// minutes(全局 id, 自日脊第 from 日, out) = 个股连分钟的全史 (价格库给; 无 → false)
using Minutes = std::function<bool(uint32_t id, size_t from, Series &out)>;
// 账本 (in.ledger 代) × 日脊 dates → 账户全史 (键 {0}; 无账本 / 日脊上无日 → 键 0 无全史) + 回放摘要 (同有同无)
Derived<AccountIn, Equity> account_history(const AccountIn &in, const std::vector<base::Ymd> &dates, const Minutes &minutes);

// ---- 当日 (AccountFeed 每帧; ⇄ foreign_today) ----
// 回放 (摘要 e, 末日指数 idx0) 之后的当日 y (须接在日脊之后) → out (prev = y.prev): 持仓 h 按 y 的分钟收, 末槽 = h.now; 券商持仓时今日成交 f (可空) 按时刻回推
void account_today(const Equity &e, float idx0, const Holdings &h, const live::Fills *f, const Today &y, const rule::Fee &fee, Day &out);

// ---- 当日的来处 (MarketHub 每帧先 in 后 today; ⇄ 外盘一路 ForeignRoute: 输入 foreign_in / 当日在其发布线程) ----
//   in = 价格库请求的账户类输入 (变了 → 价格库重放账户全史);
//   today = (输入, 本帧历史, A 股一路的当日; 后两者可空) → 账户一类的当日 (同形 Today, 只填 days[kAccount] / extra.account; 恒非空, 内容不变不换)
struct AccountFeed {
  virtual ~AccountFeed() = default;
  virtual AccountIn in(const state::SharedData &data) = 0;
  virtual std::shared_ptr<const Today> today(const AccountIn &in, const std::shared_ptr<const PriceView> &view, const std::shared_ptr<const Today> &sina) = 0;
};

} // namespace market::quote
