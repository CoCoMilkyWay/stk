#include "beta/app/service/RiskService.hpp"

#include "beta/engine/risk/Fit.hpp"
#include "data/engine/fund/Store.hpp"
#include "features/engine/store/file/Lib.hpp" // feature_pools

#include <optional>
#include <utility>

namespace beta::app {

bool RiskService::run(RiskRequest &req) {
  const features::pool::AllBar bar = features::pool::all_bar("公告风控的行情取自 all.bar 特征库");
  if (!bar.lack.empty())
    return base::reply(*this, req, bar.lack);
  if (!req.facts)
    return base::reply(*this, req, "资产元数据未就绪 (个股历史事件是数据条件的源): 等 Data 同步 / 本地构建完成.");

  stage.store(RiskStage::Strip, std::memory_order_relaxed);
  std::shared_ptr<const features::pool::Picks> picks;
  std::shared_ptr<const features::pool::Strip> strip;
  if (features::store::feature_pools().size() > 1) {
    if (!(picks = features::pool::picks(bar.lib, bar.dates, cancel_, board())))
      return false;
    strip = picks->strip;
  } else if (!(strip = features::pool::strip(bar.lib, bar.dates, cancel_, board())))
    return false;

  if (!tape_ || tape_->strip != strip) {
    stage.store(RiskStage::Tape, std::memory_order_relaxed);
    std::shared_ptr<const risk::Tape> tape = risk::tape(bar.lib, strip, cancel_, board());
    if (!tape)
      return false;
    tape_ = std::move(tape);
    crashes_.reset();
    events_.reset();
  }

  const data::fund::Catalog cat;
  if (std::string lack = risk::notices_lack(cat); !lack.empty())
    return base::reply(*this, req, std::move(lack));
  if (const uint64_t fp = risk::source_fp(req.facts->events.seq); !events_ || events_->fp != fp) {
    stage.store(RiskStage::Scan, std::memory_order_relaxed);
    std::shared_ptr<const risk::Events> events = risk::scan(req.facts->trade, risk::fact_docs(*req.facts, *tape_), fp, cancel_, board());
    if (!events)
      return false;
    events_ = std::move(events), win_ = nullptr;
  }
  if (!win_ || win_->strip != strip || win_->events != events_) {
    stage.store(RiskStage::Win, std::memory_order_relaxed);
    std::shared_ptr<const risk::Windows> windows = risk::windows(bar.lib, strip, events_, cancel_, board());
    if (!windows)
      return false;
    win_ = std::move(windows);
    benches_.clear();
  }

  stage.store(RiskStage::Study, std::memory_order_relaxed);
  begin(base::Phase::Running, 1);
  auto &ex = base::exec::ensure(exec_, base::exec::hw());
  const auto bench = [&](features::PoolId p) -> const risk::Bench & {
    auto [it, fresh] = benches_.try_emplace(p);
    if (fresh)
      it->second = risk::bench(*win_, p == features::kAllPool ? nullptr : picks.get(), p, ex);
    return it->second;
  };
  const features::PoolId pool = risk::member_pool(req.filter.pool);
  auto shown = base::latest(*this);
  if (!shown || shown->win != win_ || shown->req.filter != req.filter) {
    auto out = std::make_shared<RiskResult>();
    out->win = win_;
    if (shown && shown->win == win_ && shown->req.filter.fee == req.filter.fee && risk::member_pool(shown->req.filter.pool) == pool)
      out->study = shown->study;
    else
      out->study = risk::study(*win_, bench(pool), req.filter.fee, ex);
    shown = out;
    base::reply(*this, req, {}, std::move(out));
  }
  publish(1);

  if (req.train == trained.load(std::memory_order_relaxed))
    return true;
  stage.store(RiskStage::Fit, std::memory_order_relaxed);
  if (!crashes_)
    crashes_ = risk::crashes(tape_);
  std::optional<risk::Model> model = risk::train({.w = *win_,
                                                  .cr = *crashes_,
                                                  .pk = picks.get(),
                                                  .facts = *req.facts,
                                                  .fee = req.filter.fee,
                                                  .ex = ex,
                                                  .bench = bench,
                                                  .have = &shown->study,
                                                  .have_pool = pool},
                                                 cancel_, board());
  if (!model || cancel_.load(std::memory_order_relaxed))
    return false;
  risk::save(*model);
  trained.store(req.train, std::memory_order_relaxed);
  return true;
}

} // namespace beta::app
