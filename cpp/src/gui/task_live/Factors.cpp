#include "gui/task_live/Factors.hpp"

#include "disk/Disk.hpp"
#include "features/Panel/Fund.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "fundamental/AssetAxis.hpp"
#include "gui/quote/Quote.hpp"
#include "live/Base.hpp"
#include "worker/live/LiveBar.hpp"
#include "worker/live/LiveBoard.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <iterator>
#include <optional>
#include <shared_mutex>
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

// 池名 → 其 Bar 库 (公告板的键); 不在池表 → 空
std::optional<LibId> bar_lib(const std::string &name) {
  if (std::ranges::none_of(feature_pools(), [&](const PoolDef &d) { return d.name == name; }))
    return std::nullopt;
  return lib_id(pool_id(name), TierId::Bar);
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
FactorsService::~FactorsService() {
  Stop();
  live_board::clear();
}

std::shared_future<std::shared_ptr<const fund::Panel>> FactorsService::fund_of(const FeatureLib &lib) {
  auto [it, fresh] = funds_.try_emplace(lib.dates.front());
  if (fresh) {
    std::vector<misc::Ymd> dates = lib.dates;
    std::ranges::copy(LiveBar::temp_days(lib, date_), std::back_inserter(dates));
    it->second = std::async(std::launch::async, [dates = std::move(dates)] {
                   auto f = std::make_shared<fund::Panel>();
                   f->build_live(dates);
                   return std::shared_ptr<const fund::Panel>(std::move(f));
                 }).share();
  }
  return it->second;
}

FactorsService::Pool &FactorsService::pool(const std::string &name, const Quote::Live &live) {
  if (const auto it = pools_.find(name); it != pools_.end())
    return it->second;
  const std::shared_lock disk_lock(lib_disk_mutex(), std::try_to_lock);
  return build(name, live, disk_lock.owns_lock());
}

FactorsService::Pool &FactorsService::build(const std::string &name, const Quote::Live &live, bool locked) {
  auto [it, fresh] = pools_.try_emplace(name);
  Pool &p = it->second;
  if (!fresh)
    return p;
  if (!(p.why = locked ? LiveBar::why(name, live.date) : "特征计算中 (算完重启即建)").empty()) {
    if (const std::optional<LibId> l = bar_lib(name))
      live_board::put(*l, {.why = p.why});
    return p;
  }
  const FeatureLib lib = load_lib(lib_id(pool_id(name), TierId::Bar));
  auto fund = fund_of(lib); // 先起建: 与上游的日内特征库重叠
  const std::optional<LibParent> up = lib_parent(lib.id);
  const LiveBar *u = up ? build(pool_def(lib_pool(up->lib)).name, live, locked).bar.get() : nullptr;
  assert((!up || u) && "上游 all.bar 的日内特征库没建成 (why 已核)");
  p.bar = std::make_unique<LiveBar>(ex_, lib, live.date, std::move(fund), u);
  return p;
}

size_t FactorsService::feed(Pool &p, const Quote::Live &live) {
  LiveBar &bar = *p.bar;
  src_.reset(live.date, bar.A());
  size_t holes = 0;
  if (const Quote::Days *days = live.days[Quote::kStock].get())
    for (size_t a = 0; a < src_.A; ++a)
      if (const uint32_t g = bar.lib().axis.global(a); g < days->size() && (*days)[g]) {
        put_day(*(*days)[g], a, src_);
        holes += (*days)[g]->bars.hole.any();
      }
  bar.feed(src_, LiveBar::rows_at(live.low));
  live_board::put(bar.lib().id, bar.state(true, holes));
  if (!p.checked)
    if (const std::shared_lock disk_lock(lib_disk_mutex(), std::try_to_lock); disk_lock)
      if (const std::string r = bar.check(); !r.empty()) {
        p.checked = true;
        checks_ += r;
        disk::write(disk::RunLiveCheckFile, {.date = date_}, "# 实盘特征对拍 " + std::to_string(date_) + "\n\n" + checks_);
      }
  return holes;
}

bool FactorsService::run(FactorsReq &req) {
  const Quote::Live &live = *req.live;
  assert(live.date != 0 && live.prev != 0 && req.feature);
  if (live.date != date_) {
    ports_.clear(), pools_.clear(), checks_.clear(), funds_.clear();
    live_board::clear();
    date_ = live.date;
  }
  if (req.data != data_) {
    data_ = req.data;
    for (auto it = pools_.begin(); it != pools_.end();)
      if (it->second.why.empty())
        ++it;
      else {
        if (const std::optional<LibId> l = bar_lib(it->first))
          live_board::drop(*l);
        it = pools_.erase(it);
      }
    std::erase_if(ports_, [](const auto &kv) { return kv.second.s && !kv.second.s->why.empty(); });
  }
  std::erase_if(ports_, [&](const auto &kv) { return std::ranges::find(req.names, kv.first) == req.names.end(); });
  // 组合 → 条目 + 所用的池 (不中途弃: 建好的日内特征库 / 实盘因子跨拍留着, 一拍总是评完)
  std::vector<Pool *> of(req.names.size(), nullptr); // [组合] 所用的池 (不可实时 = 空)
  std::map<Pool *, std::vector<Engine::PortfolioItem>> used;
  for (size_t k = 0; k < req.names.size(); ++k) {
    std::vector<Engine::PortfolioEntry> es = Engine::LoadPortfolio(req.names[k]);
    std::string why = Engine::live_why(es);
    Pool *p = why.empty() ? &pool(es.front().pool, live) : nullptr;
    if (p)
      why = p->why;
    const auto [at, fresh] = ports_.try_emplace(req.names[k]);
    Port &pt = at->second;
    if (fresh || pt.es != es) {
      pt.items.clear();
      pt.s = nullptr;
      if (why.empty())
        Engine::ResolvePortfolio(*req.feature, es, pt.items);
      else
        pt.s = std::make_shared<const Engine::LiveScore>(Engine::LiveScore{.name = req.names[k], .pool = es.empty() ? std::string{} : es.front().pool, .why = why});
      pt.es = std::move(es);
    }
    if (!why.empty())
      continue;
    of[k] = p;
    std::ranges::copy(pt.items, std::back_inserter(used[p]));
  }
  // 各池: 登记的条目集 (去重) 变了即重建实盘因子 → 推进一次 → 池根秩
  std::map<const Pool *, std::shared_ptr<const Engine::LiveRanks>> ranks;
  for (auto &[p, items] : used) {
    std::ranges::sort(items);
    items.erase(std::ranges::unique(items).begin(), items.end());
    if (!p->factors || items != p->factors->items())
      p->factors = std::make_unique<Engine::LivePool>(*req.feature, *p->bar, std::move(items));
    const size_t holes = feed(*p, live);
    ranks[p] = p->factors->eval(ex_, holes);
  }
  // 各组合: 所据的池根秩换了才另打分
  std::vector<std::shared_ptr<const Engine::LiveScore>> scores;
  for (size_t k = 0; k < req.names.size(); ++k) {
    Port &pt = ports_[req.names[k]];
    if (const Pool *p = of[k]; p && (!pt.s || pt.s->at != ranks[p]))
      pt.s = p->factors->score(req.names[k], pt.items, ranks[p]);
    scores.push_back(pt.s);
  }
  if (scores != last_) {
    last_ = scores;
    post(std::make_shared<const FactorsOut>(FactorsOut{std::move(scores)}));
  }
  return true;
}

} // namespace GUI::Live
