#include "beta/app/MarksService.hpp"

#include "data/asset/Notice.hpp"
#include "data/fund/Store.hpp"

#include <utility>

namespace beta::app {

bool MarksService::run(MarksRequest &req) {
  const features::pool::AllBar ab = features::pool::all_bar("风控标志的行情取自 all.bar 特征库");
  const data::fund::Catalog cat;
  if (!ab.lack.empty() || cat.shards("announcement").empty() || data::asset::notice_months().empty())
    return true; // 原料未齐: 不出表 (盘上那份照用)
  const features::pool::Tick tick{[this](size_t n) { begin(base::Phase::Loading, n); }, [this] { publish(1); }};
  std::shared_ptr<const features::pool::Strip> t = features::pool::strip(ab.lib, &cancel_, tick);
  if (!t)
    return false;
  const uint64_t fp = risk::list_fp(t->dates.back(), risk::source_fp(risk::facts_fp(*req.facts, *t)));
  if (fp == fp_)
    return true;
  if (risk::MarkList disk; risk::load_list(disk) && disk.fp == fp) {
    fp_ = fp;
    post(std::make_shared<const risk::MarkList>(std::move(disk)));
    return true;
  }
  // 近期 = 库末前 kMaxDays 个交易日起; 收盘带再回看 kLookback 行
  const size_t R = t->days(), since = R > static_cast<size_t>(risk::kMaxDays) ? R - 1 - risk::kMaxDays : 0;
  std::shared_ptr<const risk::Tape> tp = risk::tape(ab.lib, t, since > static_cast<size_t>(kLookback) ? since - kLookback : 0, &cancel_, tick);
  if (!tp)
    return false;
  std::shared_ptr<const risk::Events> ev = risk::scan(cat, risk::fact_docs(*req.facts, *tp), 0, t->dates[since], &cancel_, tick);
  if (!ev)
    return false;
  auto out = std::make_shared<risk::MarkList>(risk::mark_list(t->dates.back(), fp, *ev, t->dates[since]));
  risk::save_list(*out);
  fp_ = fp;
  post(std::move(out));
  return true;
}

} // namespace beta::app
