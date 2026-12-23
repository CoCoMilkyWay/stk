#include "live/gui/TabBoard.hpp"

#include "lib/kit/widget/Widget.hpp"
#include "live/gui/board/Common.hpp"

#include "imgui.h"

#include <cassert>
#include <string>

namespace live::gui {

using namespace detail;

namespace {

// 试算按代码给出归属; 无试算时按理论持股展开。每份持股只查一次分位与价格。
View view_of(const app::LiveHub &hub, TabBoardState &st) {
  const auto &pv = hub.plan();
  const auto *plan = pv.plan && pv.fund == hub.in().fund ? &*pv.plan : nullptr;
  const View v{hub.split(), st.factors.val, hub.board().quotes.get(), plan};
  st.factors.update({hub.board_gen(), hub.plan_gen(), hub.factor_gen()}, [&](TabBoardState::Factors &x) {
    x.fs = app::flat(hub.fund());
    x.rows.resize(x.fs.size());
    x.stocks.clear();
    x.pools.clear();
    x.pools.try_emplace("");
    for (const auto &p : hub.fund().pools) {
      x.pools.try_emplace(p.name);
      for (const auto &[c, n] : p.held) {
        auto &stock = x.stocks[c];
        if (!stock.pool)
          stock.pool = &p;
      }
    }
    for (auto &r : x.rows) {
      r.picks.clear();
      r.now = r.exp = {};
      r.fin = 0;
    }
    const auto add = [&](const std::string &c, const live::rebal::Allocation &a) {
      assert(a.factor < x.fs.size());
      auto &r = x.rows[a.factor];
      const double px = v.price(c), mv = static_cast<double>(a.theo) * px;
      r.now.mv += mv;
      r.exp.mv += static_cast<double>(a.tgt) * px;
      r.now.count += a.theo > 0;
      r.exp.count += a.tgt > 0;
      r.fin += mv * v.split.fin_of(c);
      r.picks.push_back({a, c, hub.pct(x.fs[a.factor], c)});
    };
    if (plan) {
      for (const auto &[c, xs] : plan->by_code)
        for (const auto &a : xs)
          add(c, a);
    } else {
      for (size_t k = 0; k < x.fs.size(); ++k)
        for (const auto &[c, n] : x.fs[k].factor->theo)
          add(c, {k, n, n});
    }
    for (size_t k = 0; k < x.fs.size(); ++k) {
      auto &r = x.rows[k];
      x.pools.at(x.fs[k].pool->name).held += r.now.mv;
      std::ranges::sort(r.picks, std::greater{}, [](const Pick &p) { return p.pct.value_or(-1); });
      for (const Pick &p : r.picks)
        x.stocks[p.code].owners.push_back(&p);
    }
    for (const auto &[home, b] : v.split.free) {
      auto &pool = x.pools[home];
      for (const auto &[c, n] : b) {
        const double mv = v.value(c, n);
        pool.free += mv;
        pool.unassigned.emplace_back(c, mv);
        auto &stock = x.stocks[c];
        stock.free += n;
        stock.pooled |= !home.empty();
      }
      std::ranges::sort(pool.unassigned, std::greater{}, [](const auto &item) { return item.second; });
    }
    x.locked = 0;
    for (const auto &c : v.split.locks)
      x.locked += v.value(c, hub.snapshot()->balance(c));
  });
  return v;
}

} // namespace

void render_tab_board(state::SharedData &data, app::LiveHub &hub, market::app::MarketHub &quote, const beta::app::RiskHub &risk, TabBoardState &ui) {
  assert(hub.connected());
  if (hub.in().cfg.fee != data.cfg.fee) // 调仓试算的费率 = 系统配置 (同一份费率表)
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.fee = data.cfg.fee; });
  const app::BoardView &bv = hub.board();
  const View v = view_of(hub, ui);

  const float w = ImGui::GetContentRegionAvail().x;
  ImGui::BeginChild("##board_left", ImVec2(w * ui.split, 0), ImGuiChildFlags_None, ImGuiWindowFlags_HorizontalScrollbar);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kFontScale);
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.15f));
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(em * 0.3f, em * 0.05f));
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(em * 0.3f, em * 0.08f));
  overview(hub, ui, v);
  groups(hub, ui, v);
  info_line(hub);
  if (bv.frame)
    table(data, hub, risk, ui, v, *bv.frame, ui.armed && !hub.busy() && bv.snap == hub.snapshot());
  journal(hub, hub.priv());
  ImGui::PopStyleVar(3);
  ImGui::PopFont();
  ImGui::EndChild();
  ImGui::SameLine();
  kit::begin_panel("##board_right", kit::Tone::Mid, ImVec2(0, ImGui::GetContentRegionAvail().y), 0, kit::kPanelPadTight);
  chart(data, quote, ui, hub.priv());
  kit::end_panel();
  confirm_run(hub, ui);
  confirm_repay(hub, ui);
}

} // namespace live::gui
