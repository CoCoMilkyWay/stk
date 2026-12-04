#include "gui/quote/QuoteHub.hpp"

#include "imgui.h"
#include "live/Flows.hpp"
#include "shared/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <tuple>
#include <vector>

namespace GUI::Quote {

void QuoteHub::frame(const SharedData &data) {
  assert(data.task_state.database.asset_info_ready);
  if (frame_ == ImGui::GetFrameCount())
    return;
  frame_ = ImGui::GetFrameCount();
  const misc::Ymd mark = data.asset_info.quote_end;
  if (!quote_) {
    std::vector<uint32_t> ids; // 在市股的全局 id (升序)
    const StockInfos &stocks = data.asset_info.stocks;
    for (uint32_t id = 0; id < stocks.size(); ++id)
      if (stocks[id].known && !stocks[id].out_date)
        ids.push_back(id);
    auto cal = std::make_shared<Calendar>();
    for (const CalendarDay &d : data.asset_info.days)
      if (d.trading)
        cal->days.push_back(d.date);
    cal_ = std::move(cal);
    foreign_ = std::make_unique<ForeignService>();
    quote_ = std::make_unique<QuoteService>(ids, mark, cal_);
    price_ = std::make_unique<PriceLib>(cal_, [q = quote_.get()](const Handoff &h) { q->bind(h); });
    mark_ = mark;
  }
  if (mark != mark_) {
    mark_ = mark;
    quote_->set_fund_end(mark);
  }
  status = quote_->status();
  std::vector<Want> &ws = want_.wants;
  if (ws.empty() && sent_) // 上帧没有页登记 (切走了): 照旧要, 价格库留着的不换
    ws = sent_->wants;
  std::ranges::sort(ws, {}, [](const Want &w) { return std::tuple(w.ref.side, w.ref.key, !w.minute); });
  ws.erase(std::ranges::unique(ws, {}, &Want::ref).begin(), ws.end());
  want_.mark = mark;
  want_.live = status.date;
  want_.ledger = live::flows::generation();
  want_.fee = data.config.fee;
  if (const account::Spot &s = acct_.spot(); !(want_.spot == s))
    want_.spot = s;
  const std::shared_ptr<const ForeignView> fv = foreign_->view();
  if (!fsent_ || fsent_->past != fv->past)
    fsent_ = fv;
  want_.foreign = fsent_;
  if (!sent_ || !(*sent_ == want_)) {
    sent_ = want_;
    price_->Request(want_);
  }
  ws.clear();
  view = latest(*price_);
  const std::shared_ptr<const Live> y = quote_->live();
  std::shared_ptr<const Day> a = acct_.today(view, y, data.config.fee);
  std::shared_ptr<const Days> f = fday_;
  if (y) {
    std::tuple key{y->date, y->prev, view && view->lack.empty() ? view->tape[kForeign] : nullptr};
    if (fv != fview_ || key != fkey_) {
      f = foreign_today(*fv, y->date, y->prev, std::get<2>(key).get(), wall_now());
      fview_ = fv, fkey_ = std::move(key);
    }
  }
  if (y != sina_ || a != account_ || f != fday_) {
    sina_ = y, account_ = std::move(a), fday_ = std::move(f);
    if (y) {
      auto j = std::make_shared<Live>(*y);
      if (account_)
        j->days[kAccount] = std::make_shared<const Days>(Days{account_});
      j->days[kForeign] = fday_;
      j->foreign = fview_;
      live = std::move(j);
    } else {
      live = y;
    }
  }
}

void QuoteHub::want(Ref r, bool minute) {
  assert(r.ok());
  if (r.side < kMarkets && (minute || r.side == kStock))
    want_.wants.push_back({r, minute});
}

} // namespace GUI::Quote
