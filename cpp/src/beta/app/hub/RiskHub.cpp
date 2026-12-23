#include "beta/app/hub/RiskHub.hpp"

#include "data/asset/Info.hpp"
#include "lib/base/time/Date.hpp"
#include "lib/state/SharedData.hpp"

#include <algorithm>
#include <tuple>

namespace beta::app {

void RiskHub::frame(const state::SharedData &data) {
  if (!loaded_) {
    loaded_ = true;
    if (risk::MarkList l; risk::load_list(l))
      list_ = std::make_shared<const risk::MarkList>(std::move(l));
  }
  if (const uint64_t g = risk::cur_gen(); g != model_gen_)
    model_gen_ = g, model_ = risk::cur();
  const data::asset::Info &info = data.asset_info;
  // 日结: 刚就绪 / 个股事件换代 / 模型换代 / 每 kRound 一轮
  const bool ready = data.task_state.ready() && info.events.seq;
  if (ready) {
    if (!service_)
      service_ = std::make_unique<MarksService>();
    const auto now = std::chrono::steady_clock::now();
    if (!ready_ || now - last_ >= kRound)
      ++round_, last_ = now;
    if (!facts_ || facts_->events.seq != info.events.seq)
      facts_ = risk::facts_of(info);
    sent_.send(*service_, {.round = round_, .model = model_gen_, .facts = facts_});
  }
  ready_ = ready;
  if (service_)
    if (std::shared_ptr<const risk::MarkList> l = base::latest(*service_); l && l != list_)
      list_ = std::move(l);
  build(data);
}

void RiskHub::build(const state::SharedData &data) {
  const data::asset::Info &info = data.asset_info;
  const base::Ymd today = base::today_ymd();
  if (!model_ || !list_ || info.days.empty()) {
    on_.clear(), built_model_ = nullptr; // 模型删了 / 读不回: 不挂
    return;
  }
  if (model_ == built_model_ && list_ == built_list_ && today == today_ && info.codes.size() == axis_ && info.days.size() == days_)
    return;
  built_model_ = model_, built_list_ = list_, today_ = today, axis_ = info.codes.size(), days_ = info.days.size();
  const risk::Model &m = *model_;
  std::vector<base::Ymd> trade; // 交易日 (升序)
  for (const data::asset::CalendarDay &x : info.days)
    if (x.trading)
      trade.push_back(x.date);
  const auto upto = std::ranges::upper_bound(trade, today);
  on_.assign(m.pools.size(), {});
  for (const risk::MarkEvent &e : list_->events) {
    const int el = static_cast<int>(upto - std::ranges::upper_bound(trade.begin(), upto, e.d)); // 事件日后到今日的交易日数
    for (size_t p = 0; p < m.pools.size(); ++p)
      if (const risk::MarkCond &mc = m.pools[p].conds[e.cond]; mc.tier >= 0 && el <= mc.release)
        on_[p][e.id].on.push_back({.cond = static_cast<risk::CondId>(e.cond), .d = e.d, .left = mc.release - el, .cal = mc});
  }
  for (std::unordered_map<uint32_t, Mark> &pm : on_)
    for (auto &[id, mk] : pm) {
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
  size_t p = 0; // 模型里没有的池 → 全市场
  for (size_t i = 0; i < built_model_->pools.size(); ++i)
    if (built_model_->pools[i].pool == pool)
      p = i;
  const auto it = on_[p].find(id);
  return it == on_[p].end() ? nullptr : &it->second;
}

const Mark *RiskHub::find(std::string_view pool, const std::string &code) const {
  const auto it = ids_.find(code);
  return it == ids_.end() ? nullptr : find(pool, it->second);
}

} // namespace beta::app
