#include "gui/quote/QuoteHub.hpp"

#include "imgui.h"
#include "shared/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <initializer_list>
#include <string>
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
    feed_.foreign = std::make_unique<ForeignHub>();
    quote_ = std::make_unique<QuoteService>(ids, mark, cal_);
    price_ = std::make_unique<PriceLib>(cal_, [q = quote_.get()](const Handoff &h) { q->bind(h); });
    mark_ = mark;
  }
  if (mark != mark_) {
    mark_ = mark;
    quote_->set_fund_end(mark);
  }
  Frame &f = now_;
  f.lib = lib();
  f.feed = {quote_->status(), feed_.foreign->status()};
  std::vector<Want> &ws = want_.wants;
  if (ws.empty() && sent_) // 上帧没有页登记 (切走了): 照旧要, 价格库留着的不换
    ws = sent_->wants;
  std::ranges::sort(ws, {}, [](const Want &w) { return std::tuple(w.ref.side, w.ref.key, !w.minute); });
  ws.erase(std::ranges::unique(ws, {}, &Want::ref).begin(), ws.end());
  want_.mark = mark;
  want_.live = f.feed[kRouteSina].date;
  want_.in = {feed_.account->in(data), feed_.foreign->in(data)};
  if (!sent_ || !(*sent_ == want_)) {
    sent_ = want_;
    price_->Request(want_);
  }
  ws.clear();
  const std::shared_ptr<const PriceView> v = latest(*price_);
  f.view = v && v->lack.empty() ? v : nullptr;
  f.lack = v ? v->lack : std::string{};
  const std::shared_ptr<const Live> y = quote_->live();
  PerSide<std::shared_ptr<const Days>> d;
  // 派生一侧 s: 当日 [键] 进 d[s], 专属件进 extra
  const auto today = [&](Side s, auto &feed, const auto &in, auto &extra) {
    const auto t = feed.today(in, f.view, y);
    d[s] = t.days, extra = t.extra;
  };
  today(kAccount, *feed_.account, want_.in.account, f.extra.account);
  today(kForeign, *feed_.foreign, want_.in.foreign, f.extra.foreign);
  if (y == sina_ && d == days_)
    return;
  sina_ = y, days_ = std::move(d);
  if (!y) {
    f.live = nullptr;
    return;
  }
  auto j = std::make_shared<Live>(*y);
  for (const Side s : {kAccount, kForeign})
    j->days[s] = days_[s];
  f.live = std::move(j);
}

bool QuoteHub::want(Ref r, bool minute) {
  assert(r.ok());
  if (r.side < kMarkets && (minute || r.side == kStock))
    want_.wants.push_back({r, minute});
  return now_.covers(r, minute);
}

LibStatus QuoteHub::lib() const {
  const size_t d = price_->done.load(std::memory_order_relaxed), n = price_->total.load(std::memory_order_relaxed);
  switch (price_->doing.load(std::memory_order_relaxed)) {
  case PriceLib::Step::Idle:
    return {true, "价格库空闲"};
  case PriceLib::Step::Sync:
    return n == 0 ? LibStatus{false, "价格库核对…"} : LibStatus{false, "价格库续算", d, n, "天"};
  case PriceLib::Step::Wait:
    return {false, "价格库等 all.bar 落完新日 (算完自动接上)"};
  case PriceLib::Step::Rebuild:
    return {false, "价格库重建日脊 / 篮子全表…"};
  case PriceLib::Step::Replay:
    return {false, "价格库回放账户…"};
  case PriceLib::Step::Project:
    return {false, "价格库投影外盘…"};
  case PriceLib::Step::Read:
    return {false, "价格库读全史", d, n, "条"};
  }
  assert(false && "PriceLib::Step 未覆盖");
  return {};
}

std::string QuoteHub::wait(std::span<const Ref> refs) const {
  const Frame &f = now_;
  if (!f.lack.empty())
    return f.lack + " (建好即自动接上)";
  if (!f.view)
    return "备价格库 (all.bar 特征库 + 补段) · " + f.lib.text();
  std::string s = f.feed[kRouteSina].date == 0 ? "内盘: 等待首轮快照…" : "";
  if (const auto n = std::ranges::count_if(refs, [&](const Ref &r) { return !f.covers(r, true); }); n > 0)
    s += (s.empty() ? "" : " · ") + std::string("分钟全史未到 ") + std::to_string(n) + " 条 · " + f.lib.text();
  return s;
}

} // namespace GUI::Quote
