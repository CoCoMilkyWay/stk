#include "alpha/app/hub/AlphaHub.hpp"

#include "alpha/engine/cost/Model.hpp" // current_gen
#include "shared/app/SharedData.hpp"

#include <utility>

namespace alpha::app {

void AlphaHub::reset() { *this = AlphaHub{}; }

void ensure_portfolio(AlphaHub &e) {
  if (!e.portfolio_service)
    e.portfolio_service = std::make_unique<PortfolioService>();
  sync_portfolio_list(e.portfolio);
}

void sync_portfolio(const state::SharedData &data, AlphaHub &e, bool reload) {
  app::PortfolioState &pui = e.portfolio;
  const uint64_t files = factors::files_gen.load();
  portfolios::Resolver resolver(data.feature);
  if (reload || pui.content_gen != e.portfolio_gen || files != e.files) {
    e.portfolio_gen = pui.content_gen;
    pui.items = resolver.resolve(pui.entries);
    ++pui.items_gen;
    e.portfolio_dirty = true;
  }
  if (reload || pui.list_gen != e.brief_gen || files != e.files) {
    e.brief_gen = pui.list_gen;
    e.files = files;
    for (PortfolioBrief &b : pui.list) {
      b.cap = 0, b.lack = 0;
      for (size_t i = 0; i < b.entries.size(); ++i)
        if (const auto c = b.name == pui.name ? pui.items[i].cap() : resolver.resolve(b.entries[i]).cap())
          b.cap += *c;
        else
          ++b.lack;
    }
  }
  const uint64_t cost_gen = cost::cur_gen(); // 成本模型重训 / 首次训成: 因子账要重算 (内存留存键随之换, 见 PortfolioService::run)
  const bool cost_changed = cost_gen != e.portfolio_cost;
  if ((e.portfolio_dirty || cost_changed || e.portfolio_spec != data.cfg.cost || e.portfolio_gpu != e.gpu()) && !data.asset.items.empty()) {
    e.portfolio_dirty = false;
    e.portfolio_spec = data.cfg.cost;
    e.portfolio_gpu = e.gpu();
    PortfolioRequest req;
    make_portfolio_req(data, pui.items, reload, e.gpu(), req);
    ++pui.items_gen; // 作用域建不成的条目在这里标失效
    std::string sig = req.sig();
    if (reload || cost_changed || sig != e.portfolio_sig) {
      e.portfolio_sig = std::move(sig);
      e.portfolio_cost = cost_gen;
      e.portfolio_service->request(std::move(req));
    }
  }
}

} // namespace alpha::app
