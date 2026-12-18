#include "app/alpha/PortfolioState.hpp"
#include "rule/Label.hpp" // hold_name

#include <algorithm>
#include <cassert>
#include <filesystem>
#include <string>
#include <vector>

namespace alpha::app {

std::vector<std::string> EntryPools(const std::vector<engine::PortfolioEntry> &es) {
  std::vector<std::string> seen;
  for (const engine::PortfolioEntry &e : es)
    if (std::find(seen.begin(), seen.end(), e.pool) == seen.end())
      seen.push_back(e.pool);
  return seen;
}

std::string EntryName(const engine::PortfolioEntry &e, const std::string &name_cn) { return name_cn.empty() ? std::filesystem::path(e.file).stem().string() : name_cn; }

std::string EntryLabel(const engine::PortfolioEntry &e, const std::string &name_cn) { return EntryName(e, name_cn) + " (" + hold_name(e.hold) + ")"; }

const engine::PortfolioItem *ItemOf(const PortfolioState &ui, size_t i) {
  return ui.items.size() == ui.entries.size() && ui.items[i].e.key() == ui.entries[i].key() ? &ui.items[i] : nullptr;
}

int FindPortfolio(const PortfolioState &ui, const std::string &name) {
  const auto it = std::ranges::find_if(ui.list, [&](const PortfolioBrief &b) { return b.name == name; });
  return it == ui.list.end() ? -1 : static_cast<int>(it - ui.list.begin());
}

void LoadCurrent(PortfolioState &ui) {
  ui.entries = ui.name.empty() ? std::vector<engine::PortfolioEntry>{} : engine::LoadPortfolio(ui.name);
  ui.items.clear();
  ++ui.items_gen;
  ui.sel = -1;
  ui.view_key.clear(); // 条目选中重新跟 Factors 表高光行
  ++ui.content_gen;
}
void RelistPortfolios(PortfolioState &ui, const std::string &want) {
  ui.list.clear();
  for (const std::string &n : engine::ListPortfolios()) {
    const std::vector<engine::PortfolioEntry> es = engine::LoadPortfolio(n);
    ui.list.push_back({.name = n, .pools = EntryPools(es), .n = es.size()});
  }
  ++ui.list_gen;
  ui.name = FindPortfolio(ui, want) >= 0 ? want : ui.list.empty() ? std::string{}
                                                                  : ui.list.front().name;
  ui.edit = -1;
  LoadCurrent(ui);
}
void SaveCurrent(PortfolioState &ui) {
  assert(!ui.name.empty());
  SavePortfolio(ui.name, ui.entries);
  const int i = FindPortfolio(ui, ui.name);
  assert(i >= 0);
  PortfolioBrief &b = ui.list[static_cast<size_t>(i)];
  b.pools = EntryPools(ui.entries);
  b.n = ui.entries.size();
  ++ui.list_gen;
  ui.items.clear();
  ++ui.items_gen;
  ++ui.content_gen;
}

void SyncPortfolioList(PortfolioState &ui) {
  if (ui.listed)
    return;
  ui.listed = true;
  RelistPortfolios(ui, ui.name);
}

} // namespace alpha::app
