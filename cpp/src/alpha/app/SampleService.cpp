// SampleService — 线程壳: 缓存换作用域 / 挤旧行 → 逐因子 sample_factor (只算缓存里没有的权重) → 进缓存.
#include "alpha/app/SampleService.hpp"

#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <mutex>
#include <utility>

namespace alpha::app {

bool make_sample_req(const state::SharedData &data, std::shared_ptr<const factors::FeatureTable> ft, const std::string &pool, int years, bool gpu, SampleSpec spec,
                     SampleRequest &req) {
  req = SampleRequest{.spec = std::move(spec)};
  return factors::make_factor_scope(!data.asset.items.empty(), data.cfg.cost, std::move(ft), pool, years, gpu, req.scope);
}

bool SampleService::run(SampleRequest &req) {
  const SampleSpec &s = req.spec;
  std::vector<size_t> todo; // 有权重没算过的因子
  edit([&] {
    if (of != s.of) {
      of = s.of;
      cache.clear();
      recent_.clear();
    }
    std::erase(recent_, s.row);
    recent_.push_front(s.row);
    while (recent_.size() > kSampleKeep) {
      cache.erase(recent_.back());
      recent_.pop_back();
    }
    const auto &d = cache[s.row];
    for (size_t i = 0; i < s.refs.size(); ++i)
      if (std::ranges::any_of(s.refs[i], [&](const factors::FactorRef &f) { return !d.contains(sample_key(f)); }))
        todo.push_back(i);
    step_i = 0, step_n = todo.size();
    msg.clear();
  });
  gen.fetch_add(1, std::memory_order_release);
  for (size_t n = 0; n < todo.size(); ++n) {
    const std::vector<factors::FactorRef> &refs = s.refs[todo[n]];
    std::vector<std::shared_ptr<const factors::EvalStat>> out;
    factors::Rc rc = factors::Rc::Cancel;
    if (factors::Lease F(flow()); F)
      rc = factors::sample_factor(req.scope, F, refs, s.row, out);
    if (!settle(rc))
      return false;
    edit([&] {
      auto &d = cache[s.row];
      for (size_t k = 0; k < refs.size(); ++k)
        d[sample_key(refs[k])] = out[k];
      step_i = n + 1;
    });
    gen.fetch_add(1, std::memory_order_release);
  }
  publish();
  return true;
}

} // namespace alpha::app
