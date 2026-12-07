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

namespace GUI::Live {

namespace {

// 行情时刻 sec 已走完的 L_1min 行数 (行 m 的墙钟末 ≤ sec; 至多 LiveBar::kRows)
size_t rows_at(int sec) {
  size_t n = 0;
  while (n < LiveBar::kRows) {
    const ClockTime c = L_1min_to_Clock(n);
    if ((c.hour * 60 + c.minute + 1) * 60 > sec)
      break;
    ++n;
  }
  return n;
}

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

} // namespace

size_t index_of(const Engine::LiveScore &s, const std::string &code) {
  const size_t g = asset_axis().find(live::asset_sym(live::market_of(code), code));
  return g < asset_axis().size() ? s.find(static_cast<uint32_t>(g)) : s.ids.size();
}

std::string code_of(const Engine::LiveScore &s, size_t a) {
  const std::string &sym = asset_axis().code(s.ids[a]);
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
  bar.feed(src_, rows_at(live.sec));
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
    ports_.clear(), fails_.clear(), pools_.clear(), fund_.clear(), checks_.clear();
    date_ = live.date;
  }
  // 组合 → 所用的池 (不中途弃: 建好的 LiveBar / 组合评估跨拍留着, 一拍总是评完)
  struct Port {
    std::vector<Engine::PortfolioEntry> es;
    std::string why;
    Pool *p = nullptr;
  };
  std::vector<Port> ps;
  std::vector<Pool *> used;
  for (const std::string &name : req.names) {
    Port &x = ps.emplace_back();
    x.es = Engine::LoadPortfolio(name);
    if ((x.why = Engine::live_why(x.es)).empty()) {
      x.p = &pool(x.es.front().pool, live);
      x.why = x.p->why;
    }
    if (x.why.empty() && std::ranges::find(used, x.p) == used.end())
      used.push_back(x.p);
  }
  // 各池推进一次
  for (Pool *p : used)
    feed(*p, live);
  // 各组合重评
  std::vector<std::shared_ptr<const Engine::LiveScore>> scores;
  for (size_t k = 0; k < ps.size(); ++k) {
    const Port &x = ps[k];
    std::string key = req.names[k]; // 组合内容 (或原因) 变了即另建
    for (const Engine::PortfolioEntry &e : x.es)
      key += ";" + e.key();
    if (!x.why.empty()) {
      std::shared_ptr<const Engine::LiveScore> &s = fails_[key + "\n" + x.why];
      if (!s)
        s = std::make_shared<const Engine::LiveScore>(Engine::LiveScore{.name = req.names[k], .pool = x.es.empty() ? std::string{} : x.es.front().pool, .why = x.why, .date = live.date});
      scores.push_back(s);
      continue;
    }
    std::unique_ptr<Engine::LivePortfolio> &lp = ports_[key];
    if (!lp)
      lp = std::make_unique<Engine::LivePortfolio>(*req.feature, req.names[k], x.es, *x.p->bar);
    scores.push_back(lp->eval(ex_));
  }
  if (scores != last_) {
    last_ = scores;
    post(std::make_shared<const FactorsOut>(FactorsOut{std::move(scores)}));
  }
  return true;
}

} // namespace GUI::Live
