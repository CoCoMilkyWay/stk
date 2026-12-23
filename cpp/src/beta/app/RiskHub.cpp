#include "beta/app/RiskHub.hpp"

#include "data/asset/Info.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <tuple>

namespace beta::app {

void RiskHub::frame(const state::SharedData &data) {
  if (!loaded_) {
    loaded_ = true;
    if (risk::MarkBook b; risk::load_marks(b))
      book_ = std::make_shared<const risk::MarkBook>(std::move(b));
  }
  const data::asset::Info &info = data.asset_info;
  const base::Ymd today = base::today_ymd();
  if (!book_ || info.days.empty() || (book_ == built_ && today == today_ && info.codes.size() == axis_ && info.days.size() == days_))
    return;
  built_ = book_, today_ = today, axis_ = info.codes.size(), days_ = info.days.size();
  const risk::MarkBook &b = *book_;
  std::vector<base::Ymd> trade; // 交易日 (升序)
  for (const data::asset::CalendarDay &x : info.days)
    if (x.trading)
      trade.push_back(x.date);
  const auto upto = std::ranges::upper_bound(trade, today);
  on_.assign(b.pools.size(), {});
  for (const risk::MarkEvent &e : b.events) {
    const int el = static_cast<int>(upto - std::ranges::upper_bound(trade.begin(), upto, e.d)); // 事件日后到今日的交易日数
    for (size_t p = 0; p < b.pools.size(); ++p)
      if (const risk::MarkCond &mc = b.pools[p].conds[e.cond]; mc.tier >= 0 && el <= mc.release)
        on_[p][e.id].on.push_back({.cond = static_cast<risk::CondId>(e.cond), .d = e.d, .left = mc.release - el, .cal = mc});
  }
  for (std::unordered_map<uint32_t, Mark> &m : on_)
    for (auto &[id, mk] : m) {
      std::ranges::sort(mk.on, [](const MarkOn &x, const MarkOn &y) { return std::tuple(x.cal.tier, x.cal.danger, x.d) > std::tuple(y.cal.tier, y.cal.danger, y.d); });
      std::vector<MarkOn> keep; // 同条件只留最近的 (排序后同条件的首个)
      for (const MarkOn &x : mk.on)
        if (std::ranges::none_of(keep, [&](const MarkOn &k) { return k.cond == x.cond; }))
          keep.push_back(x);
      mk.on = std::move(keep);
    }
  ids_.clear();
  for (size_t i = 0; i < info.codes.size(); ++i)
    ids_.emplace(info.codes[i], static_cast<uint32_t>(i));
}

const Mark *RiskHub::find(std::string_view pool, uint32_t id) const {
  if (on_.empty())
    return nullptr;
  size_t p = 0; // 簿里没有的池 → 全市场
  for (size_t i = 0; i < built_->pools.size(); ++i)
    if (built_->pools[i].pool == pool)
      p = i;
  const auto it = on_[p].find(id);
  return it == on_[p].end() ? nullptr : &it->second;
}

const Mark *RiskHub::find(std::string_view pool, const std::string &code) const {
  const auto it = ids_.find(code);
  return it == ids_.end() ? nullptr : find(pool, it->second);
}

} // namespace beta::app
