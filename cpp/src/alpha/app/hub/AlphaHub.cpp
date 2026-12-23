#include "alpha/app/hub/AlphaHub.hpp"

#include "alpha/cost/Model.hpp" // current_gen
#include "lib/state/SharedData.hpp"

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
  if (pui.content_gen != e.portfolio_gen || e.files_gen != e.portfolio_files) {
    e.portfolio_gen = pui.content_gen;
    e.portfolio_files = e.files_gen;
    resolve_portfolio(data.feature, pui.entries, pui.items);
    ++pui.items_gen;
    e.portfolio_dirty = true;
  }
  if (pui.list_gen != e.brief_gen || e.files_gen != e.brief_files) { // 组合小表各行的总容量 (当前组合用上面解析好的)
    e.brief_gen = pui.list_gen;
    e.brief_files = e.files_gen;
    std::vector<portfolios::PortfolioItem> items;
    for (PortfolioBrief &b : pui.list) {
      if (b.name == pui.name)
        items = pui.items;
      else
        resolve_portfolio(data.feature, portfolios::load_portfolio(b.name), items);
      b.cap = 0, b.lack = 0;
      for (const portfolios::PortfolioItem &it : items)
        if (const std::optional<float> c = it.cap())
          b.cap += *c;
        else
          ++b.lack;
    }
  }
  const uint64_t cost_gen = cost::cur_gen(); // 成本模型重训 / 首次训成: 因子账要重算 (内存留存键随之换, 见 PortfolioService::run)
  const bool cost_changed = cost_gen != e.portfolio_cost;
  if ((e.portfolio_dirty || reload || cost_changed) && !data.asset.items.empty()) {
    e.portfolio_dirty = false;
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
