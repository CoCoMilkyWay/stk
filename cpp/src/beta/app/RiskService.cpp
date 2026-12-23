#include "beta/app/RiskService.hpp"

#include "beta/risk/Report.hpp"
#include "data/asset/Notice.hpp"
#include "data/fund/Store.hpp"
#include "features/store/Lib.hpp" // feature_pools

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
  if (!req.facts)
    return reply(req, "资产元数据未就绪 (个股历史事件是数据条件的源): 等 Data 同步 / 本地构建完成.");
  const features::pool::Tick tick{[this](size_t n) { begin(base::Phase::Loading, n); }, [this] { publish(1); }};

  stage.store(RiskStage::Strip, std::memory_order_relaxed);
  std::shared_ptr<const features::pool::Picks> pk;
  std::shared_ptr<const features::pool::Strip> t;
  if (features::store::feature_pools().size() > 1) {
    if (!(pk = features::pool::picks(ab.lib, &cancel_, tick)))
      return false;
    t = pk->strip;
  } else if (!(t = features::pool::strip(ab.lib, &cancel_, tick)))
    return false;

  if (!tape_ || tape_->strip != t) {
    stage.store(RiskStage::Tape, std::memory_order_relaxed);
    std::shared_ptr<const risk::Tape> tp = risk::tape(ab.lib, t, &cancel_, tick);
    if (!tp)
      return false;
    tape_ = std::move(tp);
    crashes_ = risk::crashes(tape_);
  }

  const data::fund::Catalog cat;
  if (cat.shards("announcement").empty() || data::asset::notice_months().empty())
    return reply(req, "本地无巨潮公告 (announcement 分片 / 按股月件): 先在 Data → Sync 同步巨潮资讯.");
  if (const uint64_t fp = risk::source_fp(risk::facts_fp(*req.facts, *t)); !events_ || events_->fp != fp) {
    stage.store(RiskStage::Scan, std::memory_order_relaxed);
    std::shared_ptr<const risk::Events> ev = risk::scan(cat, risk::fact_docs(*req.facts, *tape_), fp, &cancel_, tick);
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
  const auto bench = [&](features::PoolId p) -> const risk::Bench & {
    auto [it, fresh] = benches_.try_emplace(p);
    if (fresh)
      it->second = risk::bench(*win_, p == features::kAllPool ? nullptr : pk.get(), p);
    return it->second;
  };
  const features::pool::Picks *by = req.filter.pool == features::kAllPool ? nullptr : pk.get();
  auto out = std::make_shared<RiskResult>();
  out->gen = req.gen, out->filter = req.filter, out->win = win_;
  out->study = risk::study(*win_, bench(req.filter.pool), by, req.filter);
  const std::shared_ptr<const RiskResult> shown = out; // 报告沿用页面所选池的全期统计
  post(std::move(out));
  publish(1);

  if (report_win_.lock() != win_ || report_fee_ != req.filter.fee) {
    stage.store(RiskStage::Report, std::memory_order_relaxed);
    const features::pool::Tick rt{[this](size_t n) { begin(base::Phase::Running, n); }, [this] { publish(1); }};
    std::vector<risk::MarkPool> cal;
    if (!risk::report({.w = *win_, .cr = *crashes_, .pk = pk.get(), .facts = *req.facts, .fee = req.filter.fee, .bench = bench, .have = &shown->study, .have_pool = req.filter.pool}, cal, &cancel_, rt))
      return false;
    report_win_ = win_, report_fee_ = req.filter.fee;
    // 风控标志簿: 近期 = 库末前 kMaxDays 个交易日起
    auto book = std::make_shared<risk::MarkBook>(risk::mark_book(std::move(cal), *events_, t->dates[t->days() > static_cast<size_t>(risk::kMaxDays) ? t->days() - 1 - risk::kMaxDays : 0]));
    risk::save_marks(*book);
    marks.post(std::move(book));
  }
  reported.store(req.gen, std::memory_order_relaxed);
  return true;
}

} // namespace beta::app
