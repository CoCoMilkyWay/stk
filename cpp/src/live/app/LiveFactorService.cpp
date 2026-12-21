#include "live/app/LiveFactorService.hpp"

#include "data/fundamental/Axis.hpp"
#include "disk/Disk.hpp"
#include "features/fund/Panel.hpp"
#include "features/intraday/Bar.hpp"
#include "features/intraday/Status.hpp"
#include "features/store/Lib.hpp"
#include "market/quote/Quote.hpp"
#include "rule/Sec.hpp"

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
  if (std::ranges::none_of(features::store::feature_pools(), [&](const features::store::PoolDef &d) { return d.name == name; }))
    return std::nullopt;
  return features::lib_id(features::store::pool_id(name), features::TierId::Bar);
}

} // namespace

size_t index_of(const alpha::engine::LiveScore &s, const std::string &code) {
  const size_t g = data::fundamental::asset_axis().find(code_ex(code, rule::exch_of(code)));
  return g < data::fundamental::asset_axis().size() ? s.find(static_cast<uint32_t>(g)) : s.A();
}

std::string code_of(const alpha::engine::LiveScore &s, size_t a) {
  const std::string &sym = data::fundamental::asset_axis().code(s.at->ids[a]);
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

LiveFactorService::Pool &LiveFactorService::pool(const std::string &name, const market::quote::Today &live) {
  auto [it, fresh] = pools_.try_emplace(name);
  Pool &p = it->second;
  if (!fresh)
    return p;
  if (!(p.why = features::intraday::Bar::why(name, live.date)).empty()) {
    if (const std::optional<features::LibId> l = bar_lib(name))
      features::intraday::status::put(*l, {.why = p.why});
    return p;
  }
  build_.store(true, std::memory_order_relaxed);
  const features::store::Lib lib = features::store::load_lib(features::lib_id(features::store::pool_id(name), features::TierId::Bar));
  auto fund = fund_of(lib); // 先起建: 与上游的日内特征库重叠
  const std::optional<features::store::LibParent> up = features::store::lib_parent(lib.id);
  const features::intraday::Bar *u = up ? pool(features::store::pool_def(features::lib_pool(up->lib)).name, live).bar.get() : nullptr;
  assert((!up || u) && "上游 all.bar 的日内特征库没建成 (why 已核)");
  p.bar = std::make_unique<features::intraday::Bar>(ex_, lib, live.date, std::move(fund), u);
  return p;
}

size_t LiveFactorService::feed(Pool &p, const market::quote::Today &live) {
  features::intraday::Bar &bar = *p.bar;
  src_.reset(live.date, bar.A());
  size_t holes = 0;
  if (const market::quote::Days *days = live.days[market::quote::kStock].get())
    for (size_t a = 0; a < src_.A; ++a)
      if (const uint32_t g = bar.lib().axis.global(a); g < days->size() && (*days)[g]) {
        put_day(*(*days)[g], a, src_);
        holes += (*days)[g]->bars.hole.any();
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
  const market::quote::Today &live = *req.live;
  assert(live.date != 0 && live.prev != 0 && req.feature);
  build_.store(false, std::memory_order_relaxed);
  if (live.date != date_) {
    ports_.clear(), pools_.clear(), checks_.clear(), funds_.clear();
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
    std::erase_if(ports_, [](const auto &kv) { return kv.second.s && !kv.second.s->why.empty(); });
  }
  std::erase_if(ports_, [&](const auto &kv) { return std::ranges::find(req.names, kv.first) == req.names.end(); });
  // 组合 → 条目 + 所用的池 (不中途弃: 建好的日内特征库 / 实盘因子跨拍留着, 一拍总是评完)
  std::vector<Pool *> of(req.names.size(), nullptr); // [组合] 所用的池 (不可实时 = 空)
  std::map<Pool *, std::vector<alpha::engine::PortfolioItem>> used;
  for (size_t k = 0; k < req.names.size(); ++k) {
    std::vector<alpha::engine::PortfolioEntry> es = alpha::engine::load_portfolio(req.names[k]);
    std::string why = alpha::engine::live_why(es);
    Pool *p = why.empty() ? &pool(es.front().pool, live) : nullptr;
    if (p)
      why = p->why;
    const auto [at, fresh] = ports_.try_emplace(req.names[k]);
    Port &pt = at->second;
    if (fresh || pt.es != es) {
      pt.items.clear();
      pt.s = nullptr;
      if (why.empty())
        alpha::engine::resolve_portfolio(*req.feature, es, pt.items);
      else
        pt.s = std::make_shared<const alpha::engine::LiveScore>(alpha::engine::LiveScore{.name = req.names[k], .pool = es.empty() ? std::string{} : es.front().pool, .why = why});
      pt.es = std::move(es);
    }
    if (!why.empty())
      continue;
    of[k] = p;
    std::ranges::copy(pt.items, std::back_inserter(used[p]));
  }
  // 各池: 登记的条目集 (去重) 变了即重建实盘因子 → 推进一次 → 池根秩
  std::map<const Pool *, std::shared_ptr<const alpha::engine::LiveRanks>> ranks;
  for (auto &[p, items] : used) {
    std::ranges::sort(items);
    items.erase(std::ranges::unique(items).begin(), items.end());
    if (!p->factors || items != p->factors->items()) {
      build_.store(true, std::memory_order_relaxed);
      p->factors = std::make_unique<alpha::engine::LivePool>(*req.feature, *p->bar, std::move(items));
    }
    const size_t holes = feed(*p, live);
    ranks[p] = p->factors->eval(ex_, holes);
  }
  // 各组合: 所据的池根秩换了才另打分
  std::vector<std::shared_ptr<const alpha::engine::LiveScore>> scores;
  for (size_t k = 0; k < req.names.size(); ++k) {
    Port &pt = ports_[req.names[k]];
    if (const Pool *p = of[k]; p && (!pt.s || pt.s->at != ranks[p]))
      pt.s = p->factors->score(req.names[k], pt.items, ranks[p]);
    scores.push_back(pt.s);
  }
  if (scores != last_) {
    last_ = scores;
    post(std::make_shared<const LiveFactorResult>(LiveFactorResult{std::move(scores)}));
  }
  return true;
}

} // namespace live::app
