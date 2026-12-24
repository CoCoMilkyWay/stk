#include "market/app/hub/MarketHub.hpp"

#include "market/engine/quote/price/PriceLib.hpp"
#include "market/engine/quote/route/ForeignRoute.hpp"
#include "market/engine/quote/route/StockRoute.hpp"
#include "shared/app/SharedData.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace market::app {

struct MarketHub::Feeds {
  quote::StockRoute stock;
  quote::ForeignRoute foreign;
  // 价格库回调引用两路行情, 须先于它们析构。
  quote::PriceLib price;
  quote::Wall minute;
  quote::PriceRequest request;
  std::optional<quote::PriceRequest> sent;
  base::Ymd mark;

  Feeds(const std::vector<uint32_t> &ids, base::Ymd end, const std::shared_ptr<const quote::Calendar> &cal)
      : stock(ids, end, cal),
        price(cal, quote::Binds{[this](std::shared_ptr<const quote::BasketHandoff> h) { stock.bind(std::move(h)); },
                                [this](const quote::ForeignHandoff &h) { foreign.bind(h); }}),
        mark(end) {}
};

MarketHub::MarketHub(std::shared_ptr<quote::AccountFeed> account) : account_(std::move(account)) {}
MarketHub::~MarketHub() = default;
const base::Progress &MarketHub::progress() const { return feeds_->price; }
bool MarketHub::listed(uint32_t id) const { return feeds_->stock.listed(id); }
void MarketHub::select(uint32_t id) { feeds_->stock.select(id); }
void MarketHub::watch(std::vector<std::string> syms) { feeds_->stock.watch(std::move(syms)); }
void MarketHub::prefer(std::vector<uint32_t> ids) { feeds_->stock.prefer(std::move(ids)); }
void MarketHub::kick() {
  feeds_->stock.kick();
  feeds_->foreign.kick();
}

void MarketHub::frame(const state::SharedData &data, int frame_no) {
  if (frame_ == frame_no || (!started() && !data.task_state.data.asset_info_ready))
    return;
  frame_ = frame_no;
  quote::ip_pool().allow(data.cfg.proxy); // 先于两路起: 首个请求即按设置
  const base::Ymd mark = data.asset_info.quote_end;
  if (!started()) {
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
    feeds_ = std::make_unique<Feeds>(ids, mark, cal_);
  }
  Feeds &feeds = *feeds_;
  if (mark != feeds.mark) {
    feeds.mark = mark;
    feeds.stock.set_fund_end(mark);
  }
  quote::Frame &f = now_;
  f.lib = lib();
  f.route = {feeds.stock.status(), feeds.foreign.status()};
  f.ip = quote::ip_pool().status();
  if (wants_.size() > 1) {
    std::ranges::sort(wants_);
    wants_.erase(std::ranges::unique(wants_).begin(), wants_.end());
  }
  f.stock = feeds.stock.latest();
  const std::shared_ptr<const quote::ForeignLive> fx = feeds.foreign.latest();
  quote::PriceRequest &request = feeds.request;
  request.wants.swap(wants_);
  request.water = {mark, f.route[quote::kRouteStock].date};
  request.in.account = account_->in(data);
  request.in.foreign.raw = fx->raw;
  if (const quote::Wall w = quote::wall_now(); w != feeds.minute) {
    feeds.minute = w;
    request.in.foreign.done = quote::foreign_done(w);
  }
  if (data.task_state.ready() && (!feeds.sent || *feeds.sent != request)) {
    feeds.sent = request;
    feeds.price.request(request);
  }
  wants_.swap(request.wants);
  wants_.clear();
  const std::shared_ptr<const quote::PriceView> v = base::latest(feeds.price);
  f.view = v && v->lack.empty() ? v : nullptr;
  f.lack = v ? v->lack : std::string{};
  const quote::AccountLive ac = account_->today(request.in.account, f.view.get(), f.stock.get());
  const quote::StockLive *sl = f.stock.get();
  f.live = {{sl ? sl->days[quote::kStock] : nullptr, sl ? sl->days[quote::kBasket] : nullptr, ac.days, fx->days}, ac.view, ac.net, fx->raw->days.back()};
}

bool MarketHub::want(quote::Ref r) {
  assert(r.ok());
  if (r.kind < quote::kMarkets)
    wants_.push_back(r);
  return now_.covers(r, quote::Depth::Minute);
}

quote::LibStatus MarketHub::lib() const {
  const auto &price = feeds_->price;
  const quote::PriceLib::Step s = price.doing.load(std::memory_order_relaxed);
  const quote::PriceLib::StepDef &d = quote::PriceLib::kStepDefs[static_cast<size_t>(s)];
  const bool n = *d.unit;
  return {s == quote::PriceLib::Step::Idle, s == quote::PriceLib::Step::Check || s == quote::PriceLib::Step::Read, d.what, n ? price.done.load(std::memory_order_relaxed) : 0,
          n ? price.total.load(std::memory_order_relaxed) : 0, d.unit};
}

std::string MarketHub::wait(std::span<const quote::Ref> refs, quote::Depth depth) const {
  const quote::Frame &f = now_;
  if (!f.lack.empty())
    return f.lack + " (建好即自动接上)";
  if (!f.view)
    return "备价格库 (all.bar 特征库 + 补段) · " + f.lib.text();
  std::string s = f.route[quote::kRouteStock].date == 0 ? "内盘: 等待首轮快照…" : "";
  if (const auto n = std::ranges::count_if(refs, [&](quote::Ref r) { return !f.covers(r, depth); }); n > 0)
    s += (s.empty() ? "" : " · ") + std::string(depth == quote::Depth::Minute ? "分钟全史未到 " : "历史未到 ") + std::to_string(n) + " 条 · " + f.lib.text();
  return s;
}

} // namespace market::app
