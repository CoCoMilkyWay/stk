#include "gui/task_live/Factors.hpp"

#include "disk/Disk.hpp"
#include "features/Bar1mDay.hpp"
#include "features/Panel/Fund.hpp"
#include "features/Storage/FeatureLib.hpp"
#include "features/Storage/FeatureRead.hpp"
#include "features/Storage/FeatureSnap.hpp"
#include "gui/quote/Quote.hpp"
#include "worker/compute/TierOps.hpp"
#include "worker/live/LiveBar.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>

namespace GUI::Live {

namespace {

constexpr size_t kAuctionRow = 9 * 60 + 25 - MORNING_START_MIN; // 9:25 撮合所在的 L_1min 行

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
  Bar1m b{c.open, c.high, c.low, c.close, static_cast<float>(c.amount), static_cast<uint32_t>(std::llround(c.volume))};
  clamp_amount(b);
  return b;
}

// 一只当日 → 255 行 (见文件头); 无成交 → false
bool rows_of(const Quote::Day &d, Bar1m *out) {
  std::fill_n(out, TRADE_MINUTES_PER_DAY, Bar1m{});
  bool any = false;
  const Quote::Cell &au = d.auction;
  const bool call = Quote::traded(au) && au.volume > 0;
  if (call)
    out[kAuctionRow] = bar_of(au), any = true;
  for (int s = 0; s < Quote::kSlots; ++s) {
    if (!d.bars.has[static_cast<size_t>(s)])
      continue;
    Quote::Cell c = d.bars.cell[static_cast<size_t>(s)];
    if (s == 0 && call)
      c.volume -= au.volume, c.amount -= au.amount;
    if (!(c.volume >= 1 && c.amount > 0 && c.close > 0))
      continue;
    out[static_cast<size_t>(s) + OPEN_BIN_MINUTES] = bar_of(c);
    any = true;
  }
  return any;
}

// 池 pool 的 Bar 库能否今天实盘 (前一交易日 prev): 可 → 空
std::string why_not(const std::string &pool, misc::Ymd prev) {
  bool known = false;
  for (const PoolDef &p : feature_pools())
    known = known || p.name == pool;
  if (!known)
    return "池 " + pool + " 不在池表";
  const auto check = [&](LibId id) -> std::string {
    const FeatureLib lib = load_lib(id);
    if (!lib.ready())
      return lib_name(id) + " 特征库未建";
    if (lib.dates.back() != prev || !FeatureRead::has_date(id, prev))
      return lib_name(id) + " 特征库末日 " + std::to_string(lib.dates.back()) + " ≠ 前一交易日 " + std::to_string(prev) + " (先续算)";
    if (FeatureSnap::head(disk::path(disk::LibSnapshot, lib_key(id)).string()) != tier_ops(TierId::Bar).snap_header(lib, prev))
      return lib_name(id) + " 续算点对不上 (先续算)";
    return {};
  };
  const LibId id = lib_id(pool_id(pool), TierId::Bar);
  if (std::string w = check(id); !w.empty())
    return w;
  if (id != kAllBar)
    return check(kAllBar);
  return {};
}

} // namespace

FactorsService::FactorsService() { Start(); }
FactorsService::~FactorsService() { Stop(); }

bool FactorsService::run(FactorsReq &req) {
  const Quote::Live &live = *req.live;
  assert(live.date != 0 && live.prev != 0 && req.feature);
  if (live.date != date_) {
    ports_.clear(), pools_.clear(), fund_.clear(), checks_.clear();
    date_ = live.date;
  }
  if (!ex_)
    ex_ = std::make_unique<misc::exec::ForkJoin>(misc::exec::hw());
  const size_t n = rows_at(live.sec);
  fed_.clear();
  FactorsOut out;
  out.gen = req.gen;
  for (const std::string &name : req.names) { // 不中途弃: 建好的 (LiveBar / 组合评估) 跨拍留着, 一拍总是发布
    const std::vector<Engine::PortfolioEntry> es = Engine::LoadPortfolio(name);
    auto s = std::make_shared<Engine::LiveScore>();
    s->name = name;
    s->date = live.date, s->sec = live.sec;
    for (const Engine::PortfolioEntry &e : es)
      s->legs.push_back({.e = e});
    if (s->why = Engine::live_why(es); !s->why.empty()) {
      out.scores.push_back(std::move(s));
      continue;
    }
    s->pool = es.front().pool;
    auto [pit, fresh] = pools_.try_emplace(s->pool);
    Pool &p = pit->second;
    if (fresh && (p.why = why_not(s->pool, live.prev)).empty()) {
      const FeatureLib lib = load_lib(lib_id(pool_id(s->pool), TierId::Bar));
      std::shared_ptr<const fund::Panel> &f = fund_[lib.dates.front()];
      if (!f) {
        auto b = std::make_shared<fund::Panel>();
        b->build(lib.dates);
        f = std::move(b);
      }
      p.bar = std::make_unique<LiveBar>(lib, live.date, f);
    }
    if (!p.bar) {
      s->why = p.why;
      out.scores.push_back(std::move(s));
      continue;
    }
    LiveBar &bar = *p.bar;
    if (fed_.insert(&bar).second) { // 一拍每池推进一次 (含核对已推进行的源)
      Bar1mDay src;
      src.date = live.date;
      src.A = bar.A();
      src.rows.resize(src.A * TRADE_MINUTES_PER_DAY);
      src.has.assign(src.A, 0);
      const Quote::Days *days = live.days[Quote::kStock].get();
      for (size_t a = 0; a < src.A; ++a) {
        const uint32_t g = bar.lib().axis.global(a);
        const Quote::Day *d = days && g < days->size() ? (*days)[g].get() : nullptr;
        if (d && rows_of(*d, src.rows.data() + a * TRADE_MINUTES_PER_DAY))
          src.has[a] = 1, ++src.n_assets;
      }
      bar.feed(src, n);
      if (!p.checked)
        if (const std::string r = bar.check(); !r.empty()) {
          p.checked = true;
          checks_ += r;
          disk::write(disk::RunLiveCheckFile, {.date = date_}, "# 实盘特征对拍 " + std::to_string(date_) + "\n\n" + checks_);
        }
    }
    std::string key = name; // 组合内容变了即另建
    for (const Engine::PortfolioEntry &e : es)
      key += ";" + e.key();
    std::unique_ptr<Engine::LivePortfolio> &lp = ports_[key];
    if (!lp)
      lp = std::make_unique<Engine::LivePortfolio>(*req.feature, name, es, bar);
    out.scores.push_back(lp->eval(*ex_, live.sec));
  }
  post(std::make_shared<const FactorsOut>(std::move(out)));
  return true;
}

} // namespace GUI::Live
