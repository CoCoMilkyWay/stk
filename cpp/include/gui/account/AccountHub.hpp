// 账户净值的中枢 (gui/Tasks.cpp 建, Live 与 Market 共用; 行情的账户一侧当日一路, 与外盘的 ForeignHub 对仗: 同一 Quote::Feed 问法)
//   进: Live 每帧交快照 (feed); 出: 行情经 Feed 取输入 (账本代 + 券商现价 + 费率 → 价格库回放) 与当日, Market 取持仓 / 悬停 / 成交点
//   拉: 归 Live 的事务道 (LiveHub, live::flows::pull), 与两融条款同形; 落盘即账本代 +1, 价格库随代重放
//   历史: 价格库按账本在日脊上回放 (gui/quote/Account.hpp account_history; PriceView::tape[kAccount] + equity); 库轴外的持仓以券商现价为今日的观测点 (spot, 随快照换)
//   持仓 (Quote::Holdings; Market 账户行的成分 / 当日四列): 券商实时持仓 (快照的信用账户有净资产) 优先, 否则回放末日收后持仓; 今日成交额取券商成交
//   成交点 (Quote::Trades; NAV 日内栏 / 主图的账户线): 回放的历史成交点 (今日前) + 券商今日成交, 按两档 (Quote::TradeBin: 5 / 30 分钟) 各聚合一份
//   当日: 接在回放末日之后才有 (Quote::account_today, 与历史同一核 day_of); 券商持仓时今日成交 (同一份快照) 按时刻回推
//   三级键控缓存 (GUI::Stage, 下级键含上级 gen): 快照 → 现价; (回放, 快照) → 持仓 / 悬停 / 成交点; (持仓, 新浪的当日, 费率) → 账户的当日
#pragma once

#include "gui/quote/Account.hpp"
#include "gui/util/Stage.hpp"
#include "live/Broker.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <tuple>
#include <utility>

namespace GUI::Account {

class AccountHub : public Quote::Feed<Quote::AccountIn> {
public:
  // ---------- Live 侧 (GUI 线程每帧) ----------
  void feed(const std::shared_ptr<const live::Snapshot> &snap); // 快照 (持仓 / 今日成交 / 信用账户同一轮; 空 = 还没成功刷过)

  // ---------- 行情侧 (Quote::Feed; QuoteHub::frame 每帧) ----------
  Quote::AccountIn in(const SharedData &data) override;
  std::shared_ptr<const Quote::Days> today(const Quote::AccountIn &in, const std::shared_ptr<const Quote::PriceView> &view,
                                           const std::shared_ptr<const Quote::Live> &sina) override;

  // ---------- Market 侧 (随 today) ----------
  const std::string &note() const { return held_.val.note; }                                // 账户行的悬停 (口径 + 持仓 + 累计盈亏)
  const std::shared_ptr<const Quote::Holdings> &holdings() const { return held_.val.hold; } // 持仓 (空 = 无账户全史; 内容不变不换)
  const Quote::TradeBins &trades() const { return held_.val.trades; }                       // 成交点两档 (日内栏 / 主图; 各空 = 无历史成交也未读到今日成交)

private:
  struct Fed {
    std::shared_ptr<const live::Snapshot> snap;
    account::Spot spot;
  };
  struct Held {
    std::shared_ptr<const Quote::Tape> tape; // 账户全史 (空 = 无)
    std::shared_ptr<const Quote::Holdings> hold;
    std::string note;
    Quote::TradeBins trades;
  };
  Stage<const void *, Fed> fed_;                                                       // 快照 →
  Stage<std::pair<const void *, uint64_t>, Held> held_;                                // (回放, fed_ 的 gen) →
  Stage<std::tuple<uint64_t, uint64_t, Fee>, std::shared_ptr<const Quote::Days>> day_; // (held_ 的 gen, Live::ver, 费率) →
};

} // namespace GUI::Account
