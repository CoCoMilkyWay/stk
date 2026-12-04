// 行情的外盘一侧当日一路 (QuoteHub 持有, 同起同拆; 与账户的 AccountHub 对仗: 同一 Quote::Feed 问法)
//   进: 外盘服务 (ForeignService, 随对象) 每次有变即发布的原始根; 出: 输入 (原始根 → 价格库投影历史) 与当日
//   历史: 价格库按原始根在日脊上投影 (Foreign.hpp foreign_history; PriceView::tape[kForeign] + clock)
//   当日: A 股行情日自前一交易日 15:00 起到此刻的投影 (foreign_today, 与历史同一核 project); 键 = (原始根, 行情日, 前一交易日, 外盘历史), 变了才重投
#pragma once

#include "gui/quote/Foreign.hpp"
#include "gui/quote/services/ForeignService.hpp"
#include "gui/util/Stage.hpp"

#include <memory>
#include <tuple>

namespace GUI::Quote {

class ForeignHub : public Feed<ForeignIn> {
public:
  ForeignIn in(const SharedData &data) override;
  std::shared_ptr<const Days> today(const ForeignIn &in, const std::shared_ptr<const PriceView> &view, const std::shared_ptr<const Live> &sina) override;

private:
  ForeignService svc_;
  Stage<std::tuple<std::shared_ptr<const ForeignView>, misc::Ymd, misc::Ymd, std::shared_ptr<const Tape>>, std::shared_ptr<const Days>> day_;
};

} // namespace GUI::Quote
