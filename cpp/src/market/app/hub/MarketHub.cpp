#include "market/app/hub/MarketHub.hpp"

#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <string>
#include <tuple>
#include <vector>

namespace market::app {

void MarketHub::frame(const state::SharedData &data, int frame_no) {
  if (frame_ == frame_no || (!stock_ && !data.task_state.data.asset_info_ready))
    return;
  frame_ = frame_no;
  quote::ip_pool().allow(data.cfg.proxy); // 先于两路起: 首个请求即按设置
  const base::Ymd mark = data.asset_info.quote_end;
  if (!stock_) {
    std::vector<uint32_t> ids; // 在市股的全局 id (升序)
    const data::asset::StockInfos &stocks = data.asset_info.stocks;
    for (uint32_t id = 0; id < stocks.size(); ++id)
      if (stocks[id].known && !stocks[id].out_date)
        ids.push_back(id);
    auto cal = std::make_shared<quote::Calendar>();
    for (const data::asset::CalendarDay &d : data.asset_info.days)
      if (d.trading)
        cal->days.push_back(d.date);
    cal_ = std::move(cal);
    stock_ = std::make_unique<quote::StockRoute>(ids, mark, cal_);
    foreign_ = std::make_unique<quote::ForeignRoute>();
    price_ = std::make_unique<quote::PriceLib>(cal_, quote::Binds{[q = stock_.get()](const quote::BasketHandoff &h) { q->bind(h); }, [q = foreign_.get()](const quote::ForeignHandoff &h) { q->bind(h); }});
    mark_ = mark;
  }
  if (mark != mark_) {
    mark_ = mark;
    stock_->set_fund_end(mark);
  }
  quote::Frame &f = now_;
  f.lib = lib();
  f.route = {stock_->status(), foreign_->status()};
  f.ip = quote::ip_pool().status();
  std::vector<quote::Want> &ws = want_.wants;
  if (ws.empty() && sent_) // 上帧没有页登记 (切走了): 照旧要, 价格库留着的不换
    ws = sent_->wants;
  std::ranges::sort(ws, {}, [](const quote::Want &w) { return std::tuple(w.ref.kind, w.ref.key, !w.minute); });
  ws.erase(std::ranges::unique(ws, {}, &quote::Want::ref).begin(), ws.end());
  f.stock = stock_->latest();
  const std::shared_ptr<const quote::ForeignLive> fx = foreign_->latest();
  want_.mark = mark;
  want_.live = f.route[quote::kRouteStock].date;
  want_.in.account = account_->in(data);
  want_.in.foreign.raw = fx->raw;
  if (const quote::Wall w = quote::wall_now(); w != minute_) {
    minute_ = w;
    want_.in.foreign.done = quote::foreign_done(w);
  }
  if (data.task_state.ready() && (!sent_ || !(*sent_ == want_))) {
    sent_ = want_;
    price_->request(want_);
  }
  ws.clear();
  const std::shared_ptr<const quote::PriceView> v = base::latest(*price_);
  f.view = v && v->lack.empty() ? v : nullptr;
  f.lack = v ? v->lack : std::string{};
  const quote::AccountLive ac = account_->today(want_.in.account, f.view.get(), f.stock.get());
  const quote::StockLive *sl = f.stock.get();
  f.live = {{sl ? sl->days[quote::kStock] : nullptr, sl ? sl->days[quote::kBasket] : nullptr, ac.days, fx->days}, ac.view, ac.net, fx->raw};
}

bool MarketHub::want(quote::Ref r, bool minute) {
  assert(r.ok());
  if (r.kind < quote::kMarkets && (minute || r.kind == quote::kStock))
    want_.wants.push_back({r, minute});
  return now_.covers(r, minute);
}

quote::LibStatus MarketHub::lib() const {
  const quote::PriceLib::Step s = price_->doing.load(std::memory_order_relaxed);
  const quote::PriceLib::StepDef &d = quote::PriceLib::kStepDefs[static_cast<size_t>(s)];
  const bool n = *d.unit;
  return {s == quote::PriceLib::Step::Idle, s == quote::PriceLib::Step::Check || s == quote::PriceLib::Step::Read, d.what, n ? price_->done.load(std::memory_order_relaxed) : 0,
          n ? price_->total.load(std::memory_order_relaxed) : 0, d.unit};
}

std::string MarketHub::wait(std::span<const quote::Ref> refs) const {
  const quote::Frame &f = now_;
  if (!f.lack.empty())
    return f.lack + " (建好即自动接上)";
  if (!f.view)
    return "备价格库 (all.bar 特征库 + 补段) · " + f.lib.text();
  std::string s = f.route[quote::kRouteStock].date == 0 ? "内盘: 等待首轮快照…" : "";
  if (const auto n = std::ranges::count_if(refs, [&](const quote::Ref &r) { return !f.covers(r, true); }); n > 0)
    s += (s.empty() ? "" : " · ") + std::string("分钟全史未到 ") + std::to_string(n) + " 条 · " + f.lib.text();
  return s;
}

} // namespace market::app
