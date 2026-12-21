// 账户净值的中枢 (shell/gui/Tasks.cpp 建; 行情的账户一侧当日来处 market::quote::AccountFeed, 与外盘一路 ForeignRoute 对仗: 输入 ⇄ foreign_in, 当日 ⇄ 其发布线程的 foreign_today)
//   进: Live 每帧交快照 (feed); 出: 行情取输入 (账本代 + 券商现价 + 费率 → 价格库回放) 与当日 (同形 market::quote::Today: 账户当日 [{0}] + 专属件 AccountView → Today::extra.account)
//   拉: 归 Live 的事务道 (LiveHub, live::flows::pull), 与两融条款同形; 落盘即账本代 +1, 价格库随代重放
//   历史: 价格库按账本在日脊上回放 (market/quote/derived/Account.hpp account_history; PriceView::tape[kAccount] + extra.account); 库轴外的持仓以券商现价为今日的观测点 (spot, 随快照换)
//   专属件 (market::quote::AccountView, 不等新浪): 持仓 (Market 账户行的成分 / 当日四列) = 券商实时持仓 (快照的信用账户有净资产) 优先, 否则回放末日收后持仓; 今日成交额取券商成交
//     + 融资标的 (合并的两融条款里融资标的且状态正常的, 换成资产轴上的全局 id)
//     + 成交点 (NAV 日内栏 / 主图的账户线) = 回放的历史成交点 (今日前) + 券商今日成交, 按两档 (market::quote::TradeBin: 5 / 30 分钟) 各聚合一份 + 账户行的悬停
//   当日: 接在回放末日之后才有 (market::quote::account_today, 与历史同一核 day_of); 券商持仓时今日成交 (同一份快照) 按时刻回推; 同值沿用上一份 (market::quote::keep_day, ⇄ 两路)
//   四级键控缓存 (base::Stage, 下级键含上级 gen): (快照, 条款) → 现价 + 融资标的; (回放, 前者) → 专属件; (专属件, A 股一路的个股当日, 费率) → 账户的当日; (专属件, 当日) → 一份 Today
#pragma once

#include "base/thread/Stage.hpp"
#include "live/broker/Broker.hpp"
#include "market/quote/derived/Account.hpp"

#include <cstdint>
#include <memory>
#include <tuple>
#include <utility>
#include <vector>

namespace live::app {

class AccountHub : public market::quote::AccountFeed {
public:
  // ---------- Live 侧 (GUI 线程每帧) ----------
  // 快照 (持仓 / 今日成交 / 信用账户同一轮; 空 = 还没成功刷过) + 合并的两融条款 (LiveHub 的; 空 = 还没拉过)
  void feed(const std::shared_ptr<const live::Snapshot> &snap, const std::shared_ptr<const live::Terms> &terms);

  // ---------- 行情侧 (market::quote::AccountFeed; MarketHub::frame 每帧) ----------
  market::quote::AccountIn in(const state::SharedData &data) override;
  std::shared_ptr<const market::quote::Today> today(const market::quote::AccountIn &in, const std::shared_ptr<const market::quote::PriceView> &view,
                                                    const std::shared_ptr<const market::quote::Today> &sina) override;

private:
  struct Fed {
    std::shared_ptr<const live::Snapshot> snap;
    nav::Spot spot;
    std::shared_ptr<const std::vector<uint32_t>> fin; // 融资标的的全局 id (见 AccountView::fin)
  };
  base::Stage<std::pair<const void *, const void *>, Fed> fed_;                                                                              // (快照, 条款) →
  base::Stage<std::pair<std::shared_ptr<const market::quote::Tape>, uint64_t>, std::shared_ptr<const market::quote::AccountView>> held_;     // (回放, fed_ 的 gen) →
  base::Stage<std::tuple<uint64_t, std::shared_ptr<const market::quote::Days>, rule::Fee>, std::shared_ptr<const market::quote::Days>> day_; // (held_ 的 gen, A 股一路的个股当日, 费率) →
  base::Stage<std::pair<uint64_t, uint64_t>, std::shared_ptr<const market::quote::Today>> out_;                                              // (held_ 的 gen, day_ 的 gen) →
};

} // namespace live::app
