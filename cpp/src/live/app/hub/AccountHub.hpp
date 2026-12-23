// 账户净值的中枢 (shell/gui/window/Tasks.cpp 建; 行情的账户一侧当日来处 market::quote::AccountFeed)
//   进: Live 每帧交快照 (feed); 出: 行情取输入 (账本代 + 券商现价 + 费率 → 价格库回放) 与当日 (AccountLive = Day + AccountView)
//   拉: 归 Live 的事务道 (LiveHub, live::ledger::pull), 与两融条款同形; 落盘即账本代 +1, 价格库随代重放
//   历史: 价格库按账本在日脊上回放 (market/engine/quote/base/Account.hpp account_history; PriceView::tape[kAccount] + extra.account); 库轴外的持仓以券商现价为今日的观测点 (spot, 随快照换)
//   专属件 (market::quote::AccountView, 不等新浪): 持仓 (Market 账户行的成分 / 当日四列) = 券商实时持仓 (快照的信用账户有净资产) 优先, 否则回放末日收后持仓; 今日成交额取券商成交
//     + 融资标的 (合并的两融条款里融资标的且状态正常的, 换成资产轴上的全局 id)
//     + 成交点 (NAV 日内栏 / 主图的账户线) = 回放的历史成交点 (今日前) + 券商今日成交, 按两档 (market::quote::TradeBin: 5 / 30 分钟) 各聚合一份 + 账户行的悬停
//   当日: 接在回放末日之后才有 (market::quote::account_today, 与历史同一核 day_of); 券商持仓时今日成交 (同一份快照) 按时刻回推; 同值沿用上一份 (market::quote::keep_day, ⇄ 两路)
//   三级键控缓存: (快照, 条款) → 现价 + 融资标的; (回放, 前者) → 专属件; (专属件, 持仓与今日成交的根, 行情日与槽, 费率) → 账户的当日
#pragma once

#include "lib/base/thread/Stage.hpp"
#include "live/engine/broker/Broker.hpp"
#include "market/engine/quote/base/Account.hpp"

#include <cstdint>
#include <memory>
#include <vector>

namespace live::app {

class AccountHub : public market::quote::AccountFeed {
public:
  // ---- Live 侧 (GUI 线程每帧) ----
  // 快照 (持仓 / 今日成交 / 信用账户同一轮; 空 = 还没成功刷过) + 合并的两融条款 (LiveHub 的; 空 = 还没拉过)
  void feed(const std::shared_ptr<const live::Snapshot> &snap, const std::shared_ptr<const live::Terms> &terms);

  // ---- 行情侧 (market::quote::AccountFeed; MarketHub::frame 每帧) ----
  market::quote::AccountIn in(const state::SharedData &data) override;
  market::quote::AccountLive today(const market::quote::AccountIn &in, const market::quote::PriceView *view, const market::quote::StockLive *sina) override;

private:
  struct ViewKey {
    std::shared_ptr<const market::quote::Tape> tape;
    std::shared_ptr<const live::Snapshot> snap;
    std::shared_ptr<const std::vector<uint32_t>> fin;
    base::Ymd date;
    bool operator==(const ViewKey &) const = default;
  };
  struct DayKey {
    std::shared_ptr<const market::quote::AccountView> view;
    std::shared_ptr<const market::quote::Days> stocks;
    base::Ymd date;
    int slot;
    rule::Fee fee;
    bool operator==(const DayKey &o) const;
  };
  base::Stage<std::shared_ptr<const live::Snapshot>, nav::Spot> spot_;
  base::Stage<std::shared_ptr<const live::Terms>, std::shared_ptr<const std::vector<uint32_t>>> fin_;
  base::Stage<ViewKey, std::shared_ptr<const market::quote::AccountView>> held_;
  DayKey key_{};
  market::quote::AccountLive day_;
};

} // namespace live::app
