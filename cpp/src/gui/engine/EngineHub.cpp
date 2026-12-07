#include "gui/engine/EngineHub.hpp"

#include "cost/Model.hpp" // current_gen
#include "shared/SharedData.hpp"

#include <utility>

namespace GUI::Engine {

void EngineHub::reset() { *this = EngineHub{}; }

void EnsurePortfolio(EngineHub &e) {
  if (!e.portfolio_service)
    e.portfolio_service = std::make_unique<PortfolioService>();
  SyncPortfolioList(e.portfolio_ui);
}

void SyncPortfolio(const SharedData &data, EngineHub &e, bool reload) {
  PortfolioUIState &pui = e.portfolio_ui;
  if (pui.content_gen != e.portfolio_gen || e.files_gen != e.portfolio_files) {
    e.portfolio_gen = pui.content_gen;
    e.portfolio_files = e.files_gen;
    ResolvePortfolio(data.feature, pui.entries, pui.items);
    ++pui.items_gen;
    e.portfolio_dirty = true;
  }
  const uint64_t cost_gen = cost::current_gen(); // 成本模型重训 / 首次训成: 因子账要重算 (内存留存键随之换, 见 PortfolioService::run)
  const bool cost_changed = cost_gen != e.portfolio_cost;
  if ((e.portfolio_dirty || reload || cost_changed) && !data.asset.items.empty()) {
    e.portfolio_dirty = false;
    PortfolioRequest req;
    MakePortfolioRequest(data, pui.items, reload, e.gpu(), req);
    ++pui.items_gen; // 作用域建不成的条目在这里标失效
    std::string sig = req.sig();
    if (reload || cost_changed || sig != e.portfolio_sig) {
      e.portfolio_sig = std::move(sig);
      e.portfolio_cost = cost_gen;
      e.portfolio_service->Request(std::move(req));
    }
  }
}

} // namespace GUI::Engine
