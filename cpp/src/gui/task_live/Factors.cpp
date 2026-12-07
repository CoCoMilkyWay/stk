#include "gui/task_live/Factors.hpp"

#include "disk/Disk.hpp"
#include "features/Panel/Fund.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "fundamental/AssetAxis.hpp"
#include "gui/quote/Quote.hpp"
#include "live/Base.hpp"
#include "worker/live/LiveBar.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <iterator>
#include <string>
#include <vector>

namespace GUI::Live {

namespace {

Bar1m bar_of(const Quote::Cell &c) {
  return {c.open, c.high, c.low, c.close, static_cast<float>(c.amount), static_cast<uint32_t>(std::llround(c.volume))};
}

// 一只当日 → src 的资产 a (见文件头): 有成交的根才写
void put_day(const Quote::Day &d, size_t a, Bar1mDay &src) {
  const Quote::Cell &au = d.auction;
  const bool call = Quote::traded(au) && au.volume > 0;
  if (call)
    src.put(a, stamp_row(kAuctionStamp), bar_of(au));
  for (int s = 0; s < Quote::kSlots; ++s) {
    if (!d.bars.has[static_cast<size_t>(s)])
      continue;
    Quote::Cell c = d.bars.cell[static_cast<size_t>(s)];
    if (s == 0 && call)
      c.volume -= au.volume, c.amount -= au.amount;
    if (c.volume >= 1)
      src.put(a, stamp_row(Quote::slot_label(s)), bar_of(c));
  }
}

// 条目在实盘因子里的身份 (登记的根 / 不计的原因随它定)
std::string item_key(const Engine::PortfolioItem &it) {
  return it.e.key() + "|" + factor::stat::frame_name(it.frame) + "|" + std::to_string(static_cast<int>(it.ret)) + "|" + it.missing;
}

} // namespace

size_t index_of(const Engine::LiveScore &s, const std::string &code) {
  const size_t g = asset_axis().find(live::asset_sym(live::market_of(code), code));
  return g < asset_axis().size() ? s.find(static_cast<uint32_t>(g)) : s.A();
}

std::string code_of(const Engine::LiveScore &s, size_t a) {
  const std::string &sym = asset_axis().code(s.at->ids[a]);
  return sym.substr(0, sym.find('.'));
}

FactorsService::FactorsService() { Start(); }
FactorsService::~FactorsService() { Stop(); }

FactorsService::Pool &FactorsService::pool(const std::string &name, const Quote::Live &live) {
  auto [it, fresh] = pools_.try_emplace(name);
  Pool &p = it->second;
  if (fresh && (p.why = LiveBar::why(name, live.prev)).empty()) {
    const FeatureLib lib = load_lib(lib_id(pool_id(name), TierId::Bar));
    std::shared_ptr<const fund::Panel> &f = fund_[lib.dates.front()];
    if (!f) {
      auto b = std::make_shared<fund::Panel>();
      b->build(lib.dates);
      f = std::move(b);
    }
    p.bar = std::make_unique<LiveBar>(ex_, lib, live.date, f);
  }
  return p;
}

void FactorsService::feed(Pool &p, const Quote::Live &live) {
  LiveBar &bar = *p.bar;
  src_.reset(live.date, bar.A());
  if (const Quote::Days *days = live.days[Quote::kStock].get())
    for (size_t a = 0; a < src_.A; ++a)
      if (const uint32_t g = bar.lib().axis.global(a); g < days->size() && (*days)[g])
        put_day(*(*days)[g], a, src_);
  bar.feed(src_, LiveBar::rows_at(live.sec));
  if (p.checked)
    return;
  if (const std::string r = bar.check(); !r.empty()) {
    p.checked = true;
    checks_ += r;
    disk::write(disk::RunLiveCheckFile, {.date = date_}, "# 实盘特征对拍 " + std::to_string(date_) + "\n\n" + checks_);
  }
}

bool FactorsService::run(FactorsReq &req) {
  const Quote::Live &live = *req.live;
  assert(live.date != 0 && live.prev != 0 && req.feature);
  if (live.date != date_) {
    ports_.clear(), pools_.clear(), fund_.clear(), checks_.clear();
    date_ = live.date;
  }
  std::erase_if(ports_, [&](const auto &kv) { return std::ranges::find(req.names, kv.first) == req.names.end(); });
  // 组合 → 条目 + 所用的池 (不中途弃: 建好的日内特征库 / 实盘因子跨拍留着, 一拍总是评完)
  std::vector<Pool *> of(req.names.size(), nullptr); // [组合] 所用的池 (不可实时 = 空)
  std::map<Pool *, std::vector<Engine::PortfolioItem>> used;
  for (size_t k = 0; k < req.names.size(); ++k) {
    const std::vector<Engine::PortfolioEntry> es = Engine::LoadPortfolio(req.names[k]);
    std::string why = Engine::live_why(es);
    Pool *p = why.empty() ? &pool(es.front().pool, live) : nullptr;
    if (p)
      why = p->why;
    std::string key = why;
    for (const Engine::PortfolioEntry &e : es)
      key += ";" + e.key();
    Port &pt = ports_[req.names[k]];
    if (pt.key != key) {
      pt.key = std::move(key);
      pt.items.clear();
      pt.s = nullptr;
      if (why.empty())
        Engine::ResolvePortfolio(*req.feature, es, pt.items);
      else
        pt.s = std::make_shared<const Engine::LiveScore>(Engine::LiveScore{.name = req.names[k], .pool = es.empty() ? std::string{} : es.front().pool, .why = why});
    }
    if (!why.empty())
      continue;
    of[k] = p;
    std::ranges::copy(pt.items, std::back_inserter(used[p]));
  }
  // 各池: 登记的条目集变了即重建实盘因子 → 推进一次 → 重评
  std::map<const Pool *, std::shared_ptr<const Engine::LiveRanks>> ranks;
  for (auto &[p, items] : used) {
    std::vector<std::string> keys;
    for (const Engine::PortfolioItem &it : items)
      keys.push_back(item_key(it));
    std::ranges::sort(keys);
    keys.erase(std::ranges::unique(keys).begin(), keys.end());
    std::string key;
    for (const std::string &x : keys)
      key += x + "\n";
    if (key != p->key) {
      p->factors = std::make_unique<Engine::LivePool>(*req.feature, *p->bar, items);
      p->key = std::move(key);
    }
    feed(*p, live);
    ranks[p] = p->factors->eval(ex_);
  }
  // 各组合: 所据的池根秩换了才另合成
  std::vector<std::shared_ptr<const Engine::LiveScore>> scores;
  for (size_t k = 0; k < req.names.size(); ++k) {
    Port &pt = ports_[req.names[k]];
    if (const Pool *p = of[k]; p && (!pt.s || pt.s->at != ranks[p])) {
      std::vector<Engine::LiveLeg> legs;
      for (const Engine::PortfolioItem &it : pt.items)
        legs.push_back(p->factors->leg(it));
      pt.s = Engine::live_score(req.names[k], pt.items.front().e.pool, std::move(legs), ranks[p]);
    }
    scores.push_back(pt.s);
  }
  if (scores != last_) {
    last_ = scores;
    post(std::make_shared<const FactorsOut>(FactorsOut{std::move(scores)}));
  }
  return true;
}

} // namespace GUI::Live
