// Live 持仓 · 调仓页: 选中 —— 所选对象的参数与归属
#include "live/gui/board/Common.hpp"

namespace live::gui::detail {

// ---------- 选中: 所选对象的参数与归属 ----------

// 流式排: 下一项 (约 w 宽) 放得下即同一行, 否则换行
void flow(float w) {
  ImGui::SameLine(0, ImGui::GetFontSize() * 0.8f);
  if (ImGui::GetContentRegionAvail().x < w)
    ImGui::NewLine();
}
void link(app::LiveHub &hub, TabBoardState &st, K kind, const std::string &id, const std::string &label) {
  if (ImGui::TextLink(strf("%s##%d|%s", label.c_str(), static_cast<int>(kind), id.c_str()).c_str()))
    focus(hub, st, kind, id);
}
// 拖动中只改显示, 松手才交中枢 (落盘) 的两根滑杆, 同形: 策略占池的份额 (0–100%) ⇄ 池现金 (0 … 池现金 + 池外现金, 万元)
template <class Commit>
void drag_slider(TabBoardState &st, const std::string &id, double v, double top, const char *fmt, Commit &&commit) {
  float x = st.drag && st.drag->first == id ? st.drag->second : static_cast<float>(v);
  ImGui::SameLine();
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 5);
  if (ImGui::SliderFloat(("##s" + id).c_str(), &x, 0, static_cast<float>(top), fmt))
    st.drag = {id, x};
  if (ImGui::IsItemDeactivatedAfterEdit()) {
    commit(static_cast<double>(x));
    st.drag.reset();
  }
}
// 策略占池: 同池其余策略按比例跟着变 (恒和 100%); 池里只一个策略即恒 100%, 不可拖
void share_slider(app::LiveHub &hub, TabBoardState &st, const live::app::Fund::Pool &p, const live::app::Fund::Strat &s) {
  ImGui::BeginDisabled(p.strats.size() == 1);
  drag_slider(st, "share|" + s.name, s.e * 100, 100, "%.0f%%", [&](double x) { hub.set_share(s.name, x / 100); });
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("%s", p.strats.size() == 1 ? "池里只这一个策略: 恒占池 100%" : "占池份额: 拖一个, 同池其余策略按比例跟着变 (恒和 100%)\n想留钱不动 = 把池现金划回池外");
}
void cash_slider(app::LiveHub &hub, TabBoardState &st, const View &v, const live::app::Fund::Pool &p) {
  drag_slider(st, "cash|" + p.name, p.cash * 1e-4, (p.cash + std::max(0.0, v.out_cash)) * 1e-4, hub.priv() ? app::kMask : "%.1fW", [&](double x) { hub.set_cash(p.name, x * 1e4); });
  if (ImGui::IsItemHovered())
    kit::tip("池现金 (默认黏性: 卖出回款全归本池): 拖 = 与池外现金互划, 至多划到池外现金用尽");
}
// 小锁 (持仓才有): 点 = 锁 / 解锁, 即时生效 (口径见 LiveHub.hpp 锁仓); 锁着 = 橙、锁梁扣下, 没锁 = 灰、锁梁抬起
void lock_btn(app::LiveHub &hub, const std::string &code) {
  const bool on = hub.in().cfg.lock.contains(code);
  const float h = ImGui::GetTextLineHeight();
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::BeginDisabled(!hub.snapshot() || hub.busy());
  if (ImGui::InvisibleButton(("##lock" + code).c_str(), ImVec2(h * 0.8f, h)))
    hub.set_lock(code, !on);
  const bool hover = ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled);
  ImGui::EndDisabled();
  ImVec4 c = on ? kHot : hover ? text()
                               : gray();
  if (!on && !hover)
    c.w *= 0.6f;
  const ImU32 col = ImGui::GetColorU32(c);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float x0 = p.x + h * 0.1f, x1 = p.x + h * 0.7f, lift = on ? 0 : h * 0.12f;
  dl->AddRectFilled(ImVec2(x0, p.y + h * 0.45f), ImVec2(x1, p.y + h * 0.9f), col, h * 0.06f);
  dl->PathArcTo(ImVec2((x0 + x1) / 2, p.y + h * 0.45f - lift), h * 0.2f, IM_PI, 2 * IM_PI);
  dl->PathStroke(col, 0, std::max(1.f, h * 0.09f));
  if (hover)
    kit::tip("%s", on ? "已锁仓: 退出归属、调仓不动\n点 = 解锁, 回池外未分配 (在某池成分里即随对账进池)"
                      : "点 = 锁仓: 整只退出归属、调仓不动; 出各池的持有与理论持股 (池资金随之少了这份市值)");
}

// 自动归属 / 解除归属 (范围 = 选中的对象, 即时生效不确认; 口径见 LiveHub.hpp): 对账没过或有事务在跑即灰;
//   自动归属另须范围内有认得了的因子 (份额 > 0 = 每只额 > 0, 且已打分 = 有缓冲本), 否则灰并写明缺哪样
void attr_btns(app::LiveHub &hub, const View &v) {
  const app::Focus &f = hub.in().focus;
  size_t held = 0, in = 0, paid = 0, able = 0;
  for (const app::FactorAt &a : v.fs)
    if (app::in_scope(f, U::Attrib, a)) {
      held += a.factor->theo.size();
      ++in;
      paid += a.share() > 0;
      able += a.share() > 0 && hub.in().book(a.factor->key);
    }
  const bool ok = hub.can_attribute();
  const std::string why = !hub.doubt().empty() ? "持仓不齐, 没对账" : !hub.wipe().empty() ? "有待确认的清掉"
                                                                  : hub.busy()            ? "有事务在跑"
                                                                  : !ok                   ? "还没对上账"
                                                                                          : "";
  const std::string lack = !in     ? "范围内没有因子"
                           : !paid ? "范围内因子的目标资金都为 0 (每只额 0): 池里还没钱 (持有 + 池现金)"
                           : !able ? "份额不为 0 的因子还没打分 (等实盘因子)"
                                   : "";
  const std::string claim_why = !why.empty() ? why : lack;
  flow(ImGui::GetFontSize() * 10);
  ImGui::BeginDisabled(!claim_why.empty());
  if (ImGui::SmallButton("自动归属"))
    hub.attribute(f);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("范围内的因子按优先级 (左池 › 上策略 › 上因子) 认领本池的未分配%s\n只认缓冲带内 (未跌出出线) 的, 排名靠前的先认; 每只至多一个槽位 (每只额), 满仓即止\n融资部分照常认; 锁仓的不认; 目标资金 (池资金 × 策略份额 / 因子数) 为 0 的认不到",
             claim_why.empty() ? "" : (" (" + claim_why + ")").c_str());
  ImGui::SameLine();
  ImGui::BeginDisabled(!ok || !held);
  if (ImGui::SmallButton("解除归属"))
    hub.release(f);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("范围内各因子的理论持股全部转回未分配 (%zu 只次), 调仓不再动它们%s", held, why.empty() ? "" : (" (" + why + ")").c_str());
}

void sel_ctl(app::LiveHub &hub, TabBoardState &st, const View &v) {
  const app::Focus &f = hub.in().focus;
  const app::Path node = app::path_of(hub.fund(), f);
  const float em = ImGui::GetFontSize();
  // 路径 (可点回上层): 账户 › 池 › 策略, 到选中所在的那层为止 (不在树上 = 只账户)
  link(hub, st, K::Account, "", "账户");
  if (node.pool) {
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    link(hub, st, K::Pool, node.pool->name, pool_name(st, node.pool->name));
  }
  if (node.strat) {
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    link(hub, st, K::Strat, node.strat->name, node.strat->name);
  }
  switch (f.kind) {
  case K::Account: {
    for (const live::app::Fund::Pool &p : hub.fund().pools) {
      flow(em * 10);
      link(hub, st, K::Pool, p.name, pool_name(st, p.name));
      ImGui::SameLine();
      ImGui::TextDisabled("%s", pc(p.e).c_str());
      if (ImGui::IsItemHovered())
        kit::tip("池资金 = 持有 (黏性) + 池现金, 占总资产; 派生, 不可配");
    }
    flow(em * 10);
    ImGui::TextDisabled("池外 %s · 现金 %s", pc(hub.fund().idle()).c_str(), money(hub, v.out_cash).c_str());
    if (ImGui::IsItemHovered())
      kit::tip("池外 = 池外未分配 + 锁仓 + 池外现金 (占总资产)\n池外现金 = 账户现金 − Σ 池现金 (池现金超出账户现金即负: 融资垫的); 选中池可与之互划");
    flow(em * 14);
    ImGui::TextDisabled("单票上限");
    if (ImGui::IsItemHovered())
      kit::tip("一只票的账户目标至多占总资产多少; 超了按比例削范围内的因子");
    {
      const double cap = hub.in().cfg.cap;
      float x = st.drag && st.drag->first == "cap" ? st.drag->second : static_cast<float>(cap * 100);
      ImGui::SameLine();
      ImGui::SetNextItemWidth(em * 5);
      if (ImGui::SliderFloat("##cap", &x, 1, 30, "%.0f%%"))
        st.drag = {"cap", x};
      if (ImGui::IsItemDeactivatedAfterEdit()) {
        hub.edit_cfg([&](live::rebal::Cfg &c) { c.cap = x / 100.0; });
        st.drag.reset();
      }
      if (v.plan) {
        ImGui::SameLine();
        text_col(v.plan->capped.empty() ? gray() : kRed, strf("封顶 %zu 只", v.plan->capped.size()));
      }
    }
    flow(em * 8);
    ImGui::SetNextItemWidth(em * 8);
    if (ImGui::BeginCombo("##add_strat", "+ 策略")) {
      std::set<std::string> have;
      for (const live::app::Fund::Pool &p : hub.fund().pools)
        for (const live::app::Fund::Strat &s : p.strats)
          have.insert(s.name);
      for (const std::string &n : alpha::engine::list_portfolios())
        if (!have.contains(n) && ImGui::Selectable(n.c_str()))
          hub.add_strat(n);
      ImGui::EndCombo();
    }
    if (ImGui::IsItemHovered())
      kit::tip("策略 = 组合 (output/alpha/portfolios, Alpha → Factors 编辑; 须同池), 因子 = 其条目 (进 / 出线 = 加入时的缓冲本)\n同池各策略的占池份额恒和 100%% (新加的与原有的等分); 池资金 = 进了池的持有 + 池现金 (派生)");
    attr_btns(hub, v);
    break;
  }
  case K::Pool: {
    const live::app::Fund::Pool *p = node.pool;
    if (!p)
      return;
    flow(em * 10);
    ImGui::TextDisabled("池资金 %s · 占总资产 %s", money(hub, p->e * v.account.assets).c_str(), pc(p->e).c_str());
    flow(em * 10);
    ImGui::TextDisabled("池现金");
    cash_slider(hub, st, v, *p);
    for (const live::app::Fund::Strat &s : p->strats) {
      flow(em * 10);
      link(hub, st, K::Strat, s.name, s.name);
      share_slider(hub, st, *p, s);
    }
    attr_btns(hub, v);
    break;
  }
  case K::Strat: {
    const live::app::Fund::Strat *s = node.strat;
    if (!s)
      return;
    flow(em * 8);
    ImGui::TextDisabled("占池");
    share_slider(hub, st, *node.pool, *s);
    // 各因子等权 (不可配), 只看实际权重
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (v.fs[k].strat == s) {
        flow(em * 12);
        dot(factor_col(k));
        ImGui::SameLine(0, 0);
        link(hub, st, K::Factor, v.fs[k].factor->key, hub.info(*v.fs[k].factor).name);
        ImGui::SameLine();
        ImGui::TextDisabled("%s / %s", pc(actual(hub, v, k, false)).c_str(), pc(v.fs[k].share()).c_str());
        if (ImGui::IsItemHovered())
          kit::tip("实际 / 目标 (占总资产); 策略内等权, 不可配");
      }
    attr_btns(hub, v);
    ImGui::SameLine();
    if (ImGui::SmallButton("移除策略"))
      hub.drop_strat(s->name);
    if (ImGui::IsItemHovered())
      kit::tip("从 Board 移除 (组合文件不动); 其因子的理论持股转回未分配");
    if (!s->why.empty()) {
      flow(em * 12);
      text_col(kRed, "✗ " + s->why);
    }
    break;
  }
  case K::Factor: {
    if (!node.factor)
      return;
    const auto fa = std::ranges::find(v.fs, node.factor, &app::FactorAt::factor);
    assert(fa != v.fs.end());
    const app::Fund::Factor &x = *node.factor;
    const size_t k = static_cast<size_t>(fa - v.fs.begin());
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    dot(factor_col(k));
    ImGui::SameLine(0, 0);
    ImGui::TextUnformatted(hub.info(x).name.c_str());
    flow(em * 16);
    ImGui::TextDisabled("实际 %s · 目标 %s (策略内等权 1/%zu)", pc(actual(hub, v, k, false)).c_str(), pc(fa->share()).c_str(), fa->strat->facs.size());
    attr_btns(hub, v);
    const app::Inputs::Book *book = hub.in().book(x.key);
    const int cap = book ? book->cap : 0;
    const app::LiveHub::FactorInfo info = hub.info(x);
    const double m = fa->share() * v.account.assets;
    flow(em * 30);
    ImGui::TextDisabled("进前 %s · 出前 %s · 满仓 %s 只 · 年换手 %s · 每只 %s · 上次调仓 %s", pc(x.in()).c_str(), pc(x.out()).c_str(), cap ? std::to_string(cap).c_str() : "—",
                        info.turn ? strf("%.0fx", *info.turn).c_str() : "—", cap ? money(hub, m / cap).c_str() : "—", x.last.empty() ? "—" : x.last.c_str());
    // 持有的各只 (排名降序)
    ImGui::TextDisabled("持有");
    for (const Pick &q : picks_of(hub, v, k)) {
      if (!q.theo)
        continue;
      flow(em * 12);
      link(hub, st, K::Stock, q.code, name_text(hub, q.code));
      ImGui::SameLine();
      ImGui::TextDisabled("%s · %s%s", money(hub, static_cast<double>(q.theo) * v.price(q.code, hub)).c_str(), rank_text(q.pct).c_str(), v.fin_of(q.code) > 0 ? " · 融" : "");
    }
    break;
  }
  case K::Stock: {
    const std::string &code = f.id;
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › ");
    ImGui::SameLine(0, 0);
    ImGui::TextUnformatted(sec_text(hub, {code, hub.name_of(code, code), rule::exch_of(code)}).c_str());
    if (hub.snapshot() && hub.snapshot()->positions.find(code)) {
      ImGui::SameLine();
      lock_btn(hub, code);
    }
    if (hub.in().cfg.lock.contains(code)) {
      flow(em * 10);
      text_col(kHot, "锁仓: 退出归属、调仓不动");
    }
    for (size_t k = 0; k < v.fs.size(); ++k) {
      const int64_t th = at(v.fs[k].factor->theo, code), tg = at(*v.tgt[k], code);
      if (!th && !tg)
        continue;
      flow(em * 14);
      dot(factor_col(k));
      ImGui::SameLine(0, 0);
      link(hub, st, K::Factor, v.fs[k].factor->key, hub.info(*v.fs[k].factor).name);
      ImGui::SameLine();
      right_segs(std::array{Seg{text(), std::to_string(th)}, Seg{gray(), "→"}, Seg{kit::tint(static_cast<double>(tg - th), 0), std::to_string(tg)}});
    }
    for (const auto &[home, b] : v.free)
      if (const int64_t fr = at(b, code); fr > 0) {
        flow(em * 16);
        link(hub, st, K::Free, home, home.empty() ? "池外未分配" : pool_name(st, home) + " 未分配");
        ImGui::SameLine();
        ImGui::Text("%s", money(hub, static_cast<double>(fr) * v.price(code, hub)).c_str());
        ImGui::SameLine();
        ImGui::TextDisabled("调仓不动");
      }
    if (const live::Snapshot *s = hub.snapshot().get())
      if (const live::Debt *d = s->debts.find(code); d && d->amount > 0) {
        flow(em * 10);
        text_col(kHot, "融资负债 " + money(hub, d->amount));
        if (ImGui::IsItemHovered())
          kit::tip("自动换手不卖它 (卖了回款先还负债, 被迫降杠杆); 手动卖掉后再进循环");
      }
    if (v.plan) {
      const live::Snapshot *s = hub.snapshot().get();
      const live::Position *h = s ? s->positions.find(code) : nullptr;
      const int64_t bal = h ? h->balance : 0;
      const auto w = v.plan->want.find(code);
      const int64_t want = w == v.plan->want.end() ? bal : w->second;
      const bool capped = v.plan->capped.contains(code);
      flow(em * 20);
      ImGui::TextDisabled("账户");
      ImGui::SameLine();
      ImGui::Text("%s → %s", money(hub, static_cast<double>(bal) * v.price(code, hub)).c_str(), money(hub, static_cast<double>(want) * v.price(code, hub)).c_str());
      ImGui::SameLine();
      text_col(capped ? kRed : gray(), "/ 上限 " + money(hub, hub.in().cfg.cap * v.account.assets) + (capped ? " 封顶" : ""));
    }
    break;
  }
  case K::Free: {
    const live::app::Fund::Pool *p = node.pool;
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › %s", p ? "未分配" : "池外未分配");
    const Bal &free = v.free_in(f.id);
    std::vector<std::string> codes;
    for (const auto &[c, n] : free)
      codes.push_back(c);
    const auto mv = [&](const std::string &c) { return static_cast<double>(at(free, c)) * v.price(c, hub); };
    std::ranges::sort(codes, [&](const std::string &a, const std::string &b) { return mv(a) > mv(b); });
    flow(em * 20);
    ImGui::TextDisabled("%s", p ? "调仓不动: 池持有里没被本池因子认领的 (仍算池资金)" : "调仓不动: 不在任何池 (进了池的成分即随对账归池)");
    if (p)
      attr_btns(hub, v);
    for (const std::string &c : codes) {
      flow(em * 14);
      link(hub, st, K::Stock, c, name_text(hub, c));
      ImGui::SameLine();
      ImGui::TextDisabled("%s%s", money(hub, mv(c)).c_str(), v.fin_of(c) > 0 ? " · 融" : "");
    }
    if (codes.empty()) {
      flow(em * 8);
      ImGui::TextDisabled("无未分配持仓");
    }
    break;
  }
  case K::Lock: {
    ImGui::SameLine(0, 0);
    ImGui::TextDisabled(" › 锁仓");
    flow(em * 20);
    ImGui::TextDisabled("退出归属、调仓不动; 点小锁 = 解锁, 回池外未分配");
    for (const std::string &c : v.locks) {
      flow(em * 12);
      lock_btn(hub, c);
      ImGui::SameLine();
      link(hub, st, K::Stock, c, name_text(hub, c));
      ImGui::SameLine();
      ImGui::TextDisabled("%s%s", money(hub, static_cast<double>(hub.snapshot()->positions.find(c)->balance) * v.price(c, hub)).c_str(), v.fin_of(c) > 0 ? " · 融" : "");
    }
    if (v.locks.empty()) {
      flow(em * 8);
      ImGui::TextDisabled("无锁仓");
    }
    break;
  }
  }
}

} // namespace live::gui::detail
