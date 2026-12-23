#include "live/app/service/LiveFactorService.hpp"
#include "features/engine/store/file/Pools.hpp"

#include "data/engine/fund/Axis.hpp"
#include "features/engine/compute/intraday/Bar.hpp"
#include "features/engine/compute/intraday/Status.hpp"
#include "features/engine/fund/Panel.hpp"
#include "features/engine/store/file/Lib.hpp"
#include "lib/disk/Disk.hpp"
#include "lib/rule/Sec.hpp"
#include "market/engine/quote/base/Quote.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <iterator>
#include <optional>
#include <string>
#include <vector>

namespace live::app {

namespace {

features::bar::Bar1m bar_of(const market::quote::Cell &c) {
  return {c.open, c.high, c.low, c.close, static_cast<float>(c.amount), static_cast<uint32_t>(std::llround(c.volume))};
}

// 一只当日 → src 的资产 a (见文件头): 有成交的根才写
void put_day(const market::quote::Day &d, size_t a, features::bar::Bar1mDay &src) {
  const market::quote::Cell &au = d.auction;
  const bool call = market::quote::traded(au) && au.volume > 0;
  if (call)
    src.put(a, features::bar::stamp_row(features::bar::kAuctionStamp), bar_of(au));
  for (int s = 0; s < market::quote::kSlots; ++s) {
    if (!d.bars.has[static_cast<size_t>(s)])
      continue;
    market::quote::Cell c = d.bars.cell[static_cast<size_t>(s)];
    if (s == 0 && call)
      c.volume -= au.volume, c.amount -= au.amount;
    if (c.volume >= 1)
      src.put(a, features::bar::stamp_row(market::quote::slot_label(s)), bar_of(c));
  }
}

// 池名 → 其 Bar 库 (公告板的键); 不在池表 → 空
std::optional<features::LibId> bar_lib(const std::string &name) {
  if (!features::store::has_pool(name))
    return std::nullopt;
  return features::lib_id(features::store::pool_id(name), features::TierId::Bar);
}

} // namespace

std::optional<uint32_t> asset_id_of(const std::string &code) {
  const auto &axis = data::fund::asset_axis();
  const size_t id = axis.find(code_ex(code, rule::exch_of(code)));
  return id < axis.size() ? std::optional<uint32_t>(static_cast<uint32_t>(id)) : std::nullopt;
}

size_t index_of(const alpha::portfolios::LiveScore &s, const std::string &code) {
  const auto id = asset_id_of(code);
  return id ? s.find(*id) : s.A();
}

std::string code_of(const alpha::portfolios::LiveScore &s, size_t a) {
  const std::string &sym = data::fund::asset_axis().code(s.at->ids[a]);
  return sym.substr(0, sym.find('.'));
}

LiveFactorService::LiveFactorService() { start(); }
LiveFactorService::~LiveFactorService() {
  stop();
  features::intraday::status::clear();
}

std::shared_future<std::shared_ptr<const features::fund::Panel>> LiveFactorService::fund_of(const features::store::Lib &lib) {
  std::vector<base::Ymd> dates = lib.dates;
  std::ranges::copy(features::intraday::Bar::tmp_days(lib, date_), std::back_inserter(dates));
  auto [it, fresh] = funds_.try_emplace(features::fund::Panel::origin(dates));
  if (fresh)
    it->second = std::async(std::launch::async, [dates = std::move(dates)] {
                   auto f = std::make_shared<features::fund::Panel>();
                   f->build_live(dates);
                   return std::shared_ptr<const features::fund::Panel>(std::move(f));
                 }).share();
  return it->second;
}

bool LiveFactorRequest::operator==(const LiveFactorRequest &o) const {
  return gen == o.gen && plan == o.plan && data == o.data &&
         (live == o.live || (live && o.live && live->date == o.live->date && live->days[market::quote::kStock] == o.live->days[market::quote::kStock] &&
                             features::intraday::Bar::rows_at(live->low) == features::intraday::Bar::rows_at(o.live->low)));
}

LiveFactorService::Pool &LiveFactorService::pool(const std::string &name, base::Ymd date) {
  auto [it, fresh] = pools_.try_emplace(name);
  Pool &p = it->second;
  if (!fresh)
    return p;
  if (!(p.why = features::intraday::Bar::why(name, date)).empty()) {
    if (const std::optional<features::LibId> l = bar_lib(name))
      features::intraday::status::put(*l, {.why = p.why});
    return p;
  }
  build_.store(true, std::memory_order_relaxed);
  const features::store::Lib lib = features::store::load_lib(features::lib_id(features::store::pool_id(name), features::TierId::Bar));
  auto fund = fund_of(lib); // 先起建: 与上游的日内特征库重叠
  const std::optional<features::store::LibParent> up = features::store::lib_parent(lib.id);
  const features::intraday::Bar *u = up ? pool(features::store::pool_def(features::lib_pool(up->lib)).name, date).bar.get() : nullptr;
  assert((!up || u) && "上游 all.bar 的日内特征库没建成 (why 已核)");
  p.bar = std::make_unique<features::intraday::Bar>(ex_, lib, date, std::move(fund), u);
  return p;
}

size_t LiveFactorService::feed(Pool &p, const market::quote::StockLive &live) {
  features::intraday::Bar &bar = *p.bar;
  src_.reset(live.date, bar.A());
  size_t holes = 0;
  for (size_t a = 0; a < src_.A; ++a)
    if (const auto *d = live.at(bar.lib().axis.global(a))) {
      put_day(*d, a, src_);
      holes += d->bars.hole.any();
    }
  bar.feed(src_, features::intraday::Bar::rows_at(live.low));
  features::intraday::status::put(bar.lib().id, bar.state(true, holes));
  if (!p.checked)
    if (const std::string r = bar.check(); !r.empty()) {
      p.checked = true;
      checks_ += r;
      disk::write(disk::RunLiveCheckFile, {.date = date_}, "# 实盘特征对拍 " + std::to_string(date_) + "\n\n" + checks_);
    }
  return holes;
}

bool LiveFactorService::run(LiveFactorRequest &req) {
  const market::quote::StockLive &live = *req.live;
  assert(live.date != 0 && live.prev != 0 && req.plan && !req.plan->ports.empty());
  build_.store(false, std::memory_order_relaxed);
  if (live.date != date_) {
    plan_.reset(), pools_.clear(), checks_.clear(), funds_.clear();
    features::intraday::status::clear();
    date_ = live.date;
  }
  if (req.data != data_) {
    data_ = req.data;
    for (auto it = pools_.begin(); it != pools_.end();)
      if (it->second.why.empty())
        ++it;
      else {
        if (const std::optional<features::LibId> l = bar_lib(it->first))
          features::intraday::status::drop(*l);
        it = pools_.erase(it);
      }
    plan_.reset();
  }
  if (plan_ != req.plan) {
    plan_ = req.plan;
    last_.assign(plan_->ports.size(), nullptr);
    for (const auto &[name, roots] : plan_->roots) {
      Pool &p = pool(name, live.date);
      if (p.why.empty() && (!p.factors || p.factors->roots() != roots)) {
        build_.store(true, std::memory_order_relaxed);
        p.factors = std::make_unique<alpha::portfolios::LivePool>(*p.bar, roots);
      }
    }
  }
  for (const auto &[name, roots] : plan_->roots) {
    Pool &p = pools_.at(name);
    if (p.why.empty())
      p.ranks = p.factors->eval(ex_, feed(p, live));
  }
  bool changed = false;
  for (size_t i = 0; i < last_.size(); ++i) {
    const auto &port = plan_->ports[i];
    const Pool *p = port.why.empty() ? &pools_.at(port.pool) : nullptr;
    auto &s = last_[i];
    if (s && (!p || s->at == p->ranks))
      continue;
    changed = true;
    if (p && p->why.empty())
      s = p->factors->score(port, p->ranks);
    else
      s = std::make_shared<const alpha::portfolios::LiveScore>(alpha::portfolios::LiveScore{.name = port.name, .pool = port.pool, .why = p ? p->why : port.why});
  }
  if (changed)
    post(std::make_shared<const LiveFactorResult>(LiveFactorResult{plan_, date_, last_}));
  return true;
}

} // namespace live::app
