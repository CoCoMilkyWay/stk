// 行情的外盘一侧当日一路 (QuoteHub 持有, 同起同拆; 与账户的 AccountHub 对仗: 同一 Quote::Feed 问法)
//   进: 外盘服务 (ForeignService, 随对象) 每次有变即发布的原始根; 出: 输入 (原始根 + 各品种窗已过完的末日 → 价格库合全史) 与当日 (Today: 本轴的日 [品种] + 原始根)
//   历史: 价格库按原始根逐交易日合各品种本轴的日 (Foreign.hpp foreign_history; PriceView::tape[kForeign] + extra.foreign)
//   当日: 各品种全史之后已开窗的那日合到此刻 (foreign_today, 与历史同一核 foreign_day); 键 = (原始根, 各品种末日, 此刻所在分, 外盘历史), 变了才重合;
//     专属件 = 末份原始根 (Frame::extra.foreign, 24h 叠加图; 不等新浪)
#pragma once

#include "gui/quote/Foreign.hpp"
#include "gui/quote/services/ForeignService.hpp"
#include "gui/util/Stage.hpp"

#include <array>
#include <memory>
#include <tuple>

namespace GUI::Quote {

class ForeignHub : public Feed<ForeignIn, ForeignView> {
public:
  ForeignIn in(const SharedData &data) override;
  Today<ForeignView> today(const ForeignIn &in, const std::shared_ptr<const PriceView> &view, const std::shared_ptr<const Live> &sina) override;
  RouteStatus status() const { return svc_.status(); } // 外盘一路的状态 (⇄ StockService::status)

private:
  ForeignService svc_;
  Stage<std::tuple<std::shared_ptr<const ForeignView>, std::array<misc::Ymd, kForeigns>, Wall, std::shared_ptr<const Tape>>, std::shared_ptr<const Days>> day_;
};

} // namespace GUI::Quote
