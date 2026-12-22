#include "beta/app/RiskService.hpp"

#include "data/asset/Notice.hpp"
#include "data/fund/Store.hpp"

#include <utility>

namespace beta::app {

bool RiskService::reply(const RiskRequest &req, std::string lack) {
  auto out = std::make_shared<RiskResult>();
  out->gen = req.gen, out->filter = req.filter, out->lack = std::move(lack);
  post(std::move(out));
  return true;
}

bool RiskService::run(RiskRequest &req) {
  const features::pool::AllBar ab = features::pool::all_bar("公告风控的行情取自 all.bar 特征库");
  if (!ab.lack.empty())
    return reply(req, ab.lack);
  const features::pool::Tick tick{[this](size_t n) { begin(base::Phase::Loading, n); }, [this] { publish(1); }};

  stage.store(RiskStage::Strip, std::memory_order_relaxed);
  const bool by_pool = req.filter.pool != features::kAllPool;
  std::shared_ptr<const features::pool::Picks> pk;
  std::shared_ptr<const features::pool::Strip> t;
  if (by_pool) {
    if (!(pk = features::pool::picks(ab.lib, &cancel_, tick)))
      return false;
    t = pk->strip;
  } else if (!(t = features::pool::strip(ab.lib, &cancel_, tick)))
    return false;

  const data::fund::Catalog cat;
  if (cat.shards("announcement").empty() || data::asset::notice_months().empty())
    return reply(req, "本地无巨潮公告 (announcement 分片 / 按股月件): 先在 Data → Sync 同步巨潮资讯.");
  if (!events_ || events_->fp != risk::source_fp()) {
    stage.store(RiskStage::Scan, std::memory_order_relaxed);
    std::shared_ptr<const risk::Events> ev = risk::scan(cat, &cancel_, tick);
    if (!ev)
      return false;
    events_ = std::move(ev), win_ = nullptr;
  }
  if (!win_ || win_->strip != t || win_->events != events_) {
    stage.store(RiskStage::Win, std::memory_order_relaxed);
    std::shared_ptr<const risk::Windows> w = risk::windows(ab.lib, t, events_, &cancel_, tick);
    if (!w)
      return false;
    win_ = std::move(w);
    benches_.clear();
  }

  stage.store(RiskStage::Study, std::memory_order_relaxed);
  begin(base::Phase::Running, 1);
  auto [it, fresh] = benches_.try_emplace(req.filter.pool);
  if (fresh)
    it->second = risk::bench(*win_, pk.get(), req.filter.pool);
  auto out = std::make_shared<RiskResult>();
  out->gen = req.gen, out->filter = req.filter, out->win = win_;
  out->study = risk::study(*win_, it->second, pk.get(), req.filter);
  post(std::move(out));
  publish(1);
  return true;
}

} // namespace beta::app
