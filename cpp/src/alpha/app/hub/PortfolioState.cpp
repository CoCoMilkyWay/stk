#include "alpha/app/hub/PortfolioState.hpp"
#include "lib/rule/Label.hpp" // hold_name

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <string>
#include <vector>

namespace alpha::app {

std::vector<std::string> entry_pools(const std::vector<portfolios::PortfolioEntry> &es) {
  std::vector<std::string> seen;
  for (const portfolios::PortfolioEntry &e : es)
    if (std::find(seen.begin(), seen.end(), e.pool) == seen.end())
      seen.push_back(e.pool);
  return seen;
}

std::string entry_name(const portfolios::PortfolioEntry &e, const std::string &name_cn) { return name_cn.empty() ? std::filesystem::path(e.file).stem().string() : name_cn; }

std::string entry_label(const portfolios::PortfolioEntry &e, const std::string &name_cn) { return entry_name(e, name_cn) + " (" + hold_name(e.hold) + ")"; }

const portfolios::PortfolioItem *item_of(const PortfolioState &ui, size_t i) {
  return ui.items.size() == ui.entries.size() && ui.items[i].e == ui.entries[i] ? &ui.items[i] : nullptr;
}

int find_portfolio(const PortfolioState &ui, const std::string &name) {
  const auto it = std::ranges::find_if(ui.list, [&](const PortfolioBrief &b) { return b.name == name; });
  return it == ui.list.end() ? -1 : static_cast<int>(it - ui.list.begin());
}

void load_cur(PortfolioState &ui) {
  const int k = find_portfolio(ui, ui.name);
  assert(k >= 0 || ui.name.empty());
  ui.entries = k < 0 ? std::vector<portfolios::PortfolioEntry>{} : ui.list[static_cast<size_t>(k)].entries;
  ui.items.clear();
  ++ui.items_gen;
  ui.sel = -1;
  ui.view_key.clear(); // 条目选中重新跟 Factors 表高光行
  ++ui.content_gen;
}
void relist_portfolios(PortfolioState &ui, const std::string &want) {
  ui.list.clear();
  for (const std::string &n : portfolios::list_portfolios()) {
    auto &b = ui.list.emplace_back(PortfolioBrief{.name = n, .entries = portfolios::load_portfolio(n)});
    b.pools = entry_pools(b.entries);
    b.n = b.entries.size();
  }
  ++ui.list_gen;
  ui.name = find_portfolio(ui, want) >= 0 ? want : ui.list.empty() ? std::string{}
                                                                   : ui.list.front().name;
  ui.edit = -1;
  load_cur(ui);
}
void save_cur(PortfolioState &ui) {
  assert(!ui.name.empty());
  save_portfolio(ui.name, ui.entries);
  const int i = find_portfolio(ui, ui.name);
  assert(i >= 0);
  PortfolioBrief &b = ui.list[static_cast<size_t>(i)];
  b.entries = ui.entries;
  b.pools = entry_pools(ui.entries);
  b.n = ui.entries.size();
  ++ui.list_gen;
  ui.items.clear();
  ++ui.items_gen;
  ++ui.content_gen;
}

void sync_portfolio_list(PortfolioState &ui) {
  if (ui.listed)
    return;
  ui.listed = true;
  relist_portfolios(ui, ui.name);
}

} // namespace alpha::app
