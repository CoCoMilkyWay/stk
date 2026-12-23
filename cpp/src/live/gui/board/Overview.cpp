// Live 持仓 · 调仓页: 仓位总览 (账户 · 池 · 策略 · 因子块, 点即选中)
#include "live/gui/board/Common.hpp"

#include "lib/kit/widget/Widget.hpp"

namespace live::gui::detail {

// ---- 仓位总览 ----

// 一块的头 (池 / 策略 / 未分配): 整行可点 (选中由块的白边表示; row = 块里的一行, 选中即自描白边), 名在左、占比段在右; 返回是否悬停
bool box_head(app::LiveHub &hub, TabBoardState &st, K kind, const std::string &id, const std::string &name, const ImVec4 &col, std::span<const Seg> segs, bool row = false) {
  const ImVec2 p = ImGui::GetCursorScreenPos();
  if (ImGui::Selectable(strf("##h%d|%s", static_cast<int>(kind), id.c_str()).c_str(), false, ImGuiSelectableFlags_AllowOverlap))
    focus(hub, st, kind, id);
  const bool hover = ImGui::IsItemHovered();
  if (row && focused(hub, kind, id))
    kit::outline();
  ImGui::SetCursorScreenPos(p);
  text_col(col, name);
  ImGui::SameLine();
  right_segs(segs);
  return hover;
}
// 选中一只时描青框 / 在本次范围内 (选中池 / 策略 / 因子) 的左缘青竖条
void mark(bool hl, bool on) {
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImVec2 a = ImGui::GetItemRectMin(), b = ImGui::GetItemRectMax();
  if (hl)
    dl->AddRect(a, b, ImGui::GetColorU32(kAcc));
  if (on)
    dl->AddRectFilled(a, ImVec2(a.x + 2, b.y), ImGui::GetColorU32(kAcc));
}

// 两本股数都按代码有序, 归并一遍再按池内排名排。总览与选中面板共用。
View view_of(const app::LiveHub &hub, TabBoardState &st) {
  const auto &pv = hub.plan();
  const auto *plan = pv.plan && pv.fund == hub.in().fund ? &*pv.plan : nullptr;
  st.factors.update({hub.plan_gen(), hub.factor_gen()}, [&](TabBoardState::Factors &x) {
    x.fs = app::flat(hub.fund());
    assert(!plan || plan->tgt.size() == x.fs.size());
    x.picks.resize(x.fs.size());
    for (size_t k = 0; k < x.fs.size(); ++k) {
      const auto &a = x.fs[k];
      const Bal &now = a.factor->theo, &tgt = plan ? plan->tgt[k] : now;
      auto &ps = x.picks[k];
      ps.clear();
      auto i = now.begin(), j = tgt.begin();
      while (i != now.end() || j != tgt.end()) {
        const auto &code = j == tgt.end() || (i != now.end() && i->first < j->first) ? i->first : j->first;
        const int64_t n = i != now.end() && i->first == code ? (i++)->second : 0;
        const int64_t t = j != tgt.end() && j->first == code ? (j++)->second : 0;
        ps.push_back({code, hub.pct(a, code), n, t});
      }
      std::ranges::sort(ps, std::greater{}, [](const Pick &p) { return p.pct.value_or(-1); });
    }
  });
  const auto &x = st.factors.val;
  return {hub.split(), x.fs, x.picks, plan};
}
const char *act_text(const Pick &p) { return !p.theo ? "新进" : !p.tgt       ? "卖出"
                                                            : p.tgt > p.theo ? "加"
                                                            : p.tgt < p.theo ? "减"
                                                                             : ""; }

// 持仓条 (见头注): 横 = 池内排名 (左端最前), 亮段进线内 · 暗段到出线 · 小竖线进 / 出线, 每只一个圈; exp = 按目标
void factor_bar(const View &v, const std::vector<Pick> &ps, const app::Fund::Factor &f, const ImVec4 &col, bool exp) {
  const float h = ImGui::GetTextLineHeight(), w = std::max(ImGui::GetContentRegionAvail().x, h * 4);
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const float cy = p0.y + h / 2, th = std::max(2.f, h * 0.22f), r = h * 0.2f;
  const auto X = [&](double top) { return p0.x + static_cast<float>(top) * w; }; // 池内前 top 处
  const auto seg = [&](double a, double b, const ImVec4 &c) { dl->AddRectFilled(ImVec2(X(a), cy - th / 2), ImVec2(X(b), cy + th / 2), ImGui::GetColorU32(c)); };
  seg(0, 1, ImGui::GetStyleColorVec4(ImGuiCol_FrameBg));
  seg(0, f.in(), kZoneIn);
  seg(f.in(), f.out(), kZoneKeep);
  for (const double t : {f.in(), f.out()})
    dl->AddLine(ImVec2(X(t), cy - h * 0.4f), ImVec2(X(t), cy + h * 0.4f), ImGui::GetColorU32(kTick));
  // 自左 (排名前) 往右排, 与上一个挨得近即上下错开
  float prev = -1e9f;
  int lane = 0;
  for (auto it = ps.begin(); it != ps.end() && it->pct; ++it) {
    const Pick &p = *it;
    const float x = X(1 - *p.pct);
    lane = x - prev < 2 * r ? (lane == 1 ? -1 : 1) : 0;
    prev = x;
    const ImVec2 c(x, cy + static_cast<float>(lane) * r * 1.1f);
    const bool held = (exp ? p.tgt : p.theo) > 0;
    ImVec4 fill = col;
    if (held && !exp && !p.tgt)
      fill.w = 0.35f;
    if (held) {
      dl->AddCircleFilled(c, r, ImGui::GetColorU32(fill));
      if (v.split.fin_of(p.code) > 0)
        dl->AddCircle(c, r, ImGui::GetColorU32(kHot), 0, 2.f);
    } else if (p.tgt > 0) {
      dl->AddCircle(c, r - 0.5f, ImGui::GetColorU32(col), 0, 1.5f);
    }
  }
}

// 因子 k 此刻的实际权重 = 理论持股 (exp = 试算的目标) 的市值占总资产; 目标权重 = 策略内等权 (FactorAt::share), 不可配
double actual(const app::LiveHub &hub, const View &v, size_t k, bool exp) {
  double mv = 0;
  for (const auto &[c, n] : exp ? v.target(k) : v.fs[k].factor->theo)
    mv += static_cast<double>(n) * v.price(c, hub);
  return v.split.account.assets > 0 ? mv / v.split.account.assets : 0;
}

// 因子行: 名 · 实际权重 · 持仓条 · 持有 / 满仓 · 年换手; 整行可点, 各格悬停各一张卡
void factor_row(app::LiveHub &hub, TabBoardState &st, const View &v, size_t k) {
  const app::FactorAt &a = v.fs[k];
  const app::Fund::Factor &f = *a.factor;
  const app::LiveHub::FactorInfo info = hub.info(f);
  const app::Inputs::Book *book = hub.in().book(f.key);
  const int cap = book ? book->cap : 0;
  const double share = a.share(), money_f = share * v.split.account.assets, act = actual(hub, v, k, st.exp);
  const auto &ps = v.picks[k];
  const auto held = std::ranges::count_if(ps, [&](const Pick &p) { return (st.exp ? p.tgt : p.theo) > 0; });
  const ImVec4 col = factor_col(k);
  const app::Focus &fo = hub.in().focus;

  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  const ImVec2 p = ImGui::GetCursorScreenPos();
  if (ImGui::Selectable(("##f" + f.key).c_str(), false, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
    focus(hub, st, K::Factor, f.key);
  if (focused(hub, K::Factor, f.key))
    kit::outline();
  mark(fo.kind == K::Stock && std::ranges::any_of(ps, [&](const Pick &x) { return x.code == fo.id; }), (fo.kind == K::Pool || fo.kind == K::Strat) && app::in_scope(fo, U::Rebal, a));
  ImGui::SetCursorScreenPos(p);
  dot(col);
  ImGui::SameLine(0, 0);
  ImGui::TextUnformatted(info.name.c_str());
  if (ImGui::IsItemHovered()) {
    kit::Card c{.title = info.name};
    c.note(strf("%s · %s · %s", std::filesystem::path(f.e.file).stem().string().c_str(), alpha::factors::factor_level(f.e.lv).name, std::string(hold_token(f.e.hold)).c_str()));
    if (!info.note.empty())
      c.note(info.note);
    c.show();
  }
  ImGui::TableSetColumnIndex(1);
  if (right(pc(act)))
    kit::Card{.title = "实际 " + pc(act) + " · 目标 " + pc(share)}
        .row("实际市值", money(hub, act * v.split.account.assets))
        .row("目标资金", money(hub, money_f))
        .row("每只", cap ? money(hub, money_f / cap) : "—")
        .note(strf("策略内等权 1/%zu (不可配); 实际 = 理论持股的市值", a.strat->facs.size()))
        .show();
  // 持仓条 / 持有数同一张卡: 进出线 + 逐只排名与本次动作
  const auto hold_card = [&] {
    kit::Card c{.title = strf("持有 %d / 满仓 %s", static_cast<int>(held), cap ? std::to_string(cap).c_str() : "—")};
    c.row("进线", "前 " + pc(f.in())).row("出线", "前 " + pc(f.out()));
    if (const std::set<std::string> *m = hub.in().pool(a.pool->name))
      c.row("池", strf("%zu 只", m->size()));
    for (size_t j = 0; j < std::min(ps.size(), kCardRows); ++j) {
      const Pick &x = ps[j];
      c.row(name_text(hub, x.code), rank_text(x.pct) + (*act_text(x) ? std::string(" · ") + act_text(x) : "") + (x.theo && v.split.fin_of(x.code) > 0 ? " · 融" : ""));
    }
    if (ps.size() > kCardRows)
      c.note(strf("另 %zu 只", ps.size() - kCardRows));
    c.show();
  };
  ImGui::TableSetColumnIndex(2);
  factor_bar(v, ps, f, col, st.exp);
  if (ImGui::IsItemHovered())
    hold_card();
  ImGui::TableSetColumnIndex(3);
  if (right_segs(std::array{Seg{text(), std::to_string(held)}, Seg{gray(), cap ? strf("/%d", cap) : std::string("/—")}}))
    hold_card();
  ImGui::TableSetColumnIndex(4);
  if (right_segs(std::array{Seg{text(), info.turn ? strf("%.0f", *info.turn) : std::string("—")}, Seg{gray(), "x"}})) {
    kit::Card c{.title = info.turn ? strf("预期年换手 %.0f 倍", *info.turn) : std::string("年换手读不到")};
    c.note(strf("回测缓冲本 (进前 %s · 出前 %s) 的单边换手", pc(f.in()).c_str(), pc(f.out()).c_str()));
    if (info.turn)
      c.row("年成本约", pc(*info.turn * 0.002)).note("按单边 20bp");
    c.show();
  }
}

// 策略的自有 / 融资 / 现金: 各因子理论持股按持仓的融资占比拆, 现金 = 资金高出持仓的
kit::Card money_card(const app::LiveHub &hub, const View &v, const std::string &title, const std::function<bool(const app::FactorAt &)> &in) {
  double own = 0, fin = 0, cash = 0, all = 0;
  for (const app::FactorAt &a : v.fs) {
    if (!in(a))
      continue;
    double mv = 0, f = 0;
    for (const auto &[c, n] : a.factor->theo) {
      const double x = static_cast<double>(n) * v.price(c, hub);
      mv += x, f += x * v.split.fin_of(c);
    }
    const double m = a.share() * v.split.account.assets;
    own += mv - f, fin += f, cash += std::max(0.0, m - mv), all += m;
  }
  return kit::Card{.title = title}.row("资金", money(hub, all)).row("自有", money(hub, own)).row("融资", money(hub, fin)).row("现金", money(hub, cash));
}

// 一份未分配 (池 home 的 / 空 = 池外的) 与同处的现金 (池现金 ⇄ 池外现金), 两处同形: 只数 · 持仓占比 · 现金占比, 悬停逐只; 选中即调仓范围
void free_row(app::LiveHub &hub, TabBoardState &st, const View &v, const std::string &home, double cash) {
  const Bal &free = v.split.free_in(home);
  const double A = v.split.account.assets, held = A > 0 ? v.free_mv(home, hub) / A : 0;
  const Seg segs[] = {{text(), pc(held)}, {cash < 0 ? kHot : gray(), " 现金 " + pc(A > 0 ? cash / A : 0)}};
  const std::string name = (home.empty() ? std::string("池外未分配") : std::string("未分配")) + strf(" %zu 只", free.size());
  if (box_head(hub, st, K::Free, home, name, gray(), segs, !home.empty())) {
    kit::Card c{.title = (home.empty() ? std::string("池外") : pool_name(st, home)) + " 未分配 · 调仓不动"};
    c.note(home.empty() ? "不在任何池 (进了池的成分即随对账归池)" : "池持有里没被本池因子认领的 (不在缓冲带内 / 槽已满); 仍算池资金");
    c.row("持仓", pc(held)).row(home.empty() ? "池外现金" : "池现金", money(hub, cash) + (cash < 0 ? " (负: 融资垫的)" : ""));
    size_t j = 0;
    for (const auto &[x, n] : free)
      if (j++ < kCardRows)
        c.row(name_text(hub, x), money(hub, static_cast<double>(n) * v.price(x, hub)) + (v.split.fin_of(x) > 0 ? " · 融" : ""));
    if (free.size() > kCardRows)
      c.note(strf("另 %zu 只", free.size() - kCardRows));
    c.show();
  }
  const app::Focus &fo = hub.in().focus;
  mark(fo.kind == K::Stock && free.contains(fo.id), false);
}

void strat_box(app::LiveHub &hub, TabBoardState &st, const View &v, const live::app::Fund::Pool &p, const live::app::Fund::Strat &s) {
  ImGui::PushID(s.name.c_str());
  begin_box("##strat", kit::Tone::Light, focused(hub, K::Strat, s.name));
  const Seg head[] = {{text(), pc(p.e * s.e)}};
  if (box_head(hub, st, K::Strat, s.name, s.why.empty() ? s.name : s.name + " ✗", s.why.empty() ? text() : kRed, head)) {
    kit::Card c = money_card(hub, v, s.name, [&](const app::FactorAt &a) { return a.strat == &s; });
    if (!s.why.empty())
      c.note("不可实盘: " + s.why);
    c.show();
  }
  if (ImGui::BeginTable("##facs", 5, ImGuiTableFlags_SizingFixedFit)) {
    const float em = ImGui::GetFontSize();
    ImGui::TableSetupColumn("##name", ImGuiTableColumnFlags_WidthStretch, 1.0f);
    ImGui::TableSetupColumn("##pct", ImGuiTableColumnFlags_WidthFixed, em * 2.6f);
    ImGui::TableSetupColumn("##bar", ImGuiTableColumnFlags_WidthStretch, 1.6f);
    ImGui::TableSetupColumn("##n", ImGuiTableColumnFlags_WidthFixed, em * 2.2f);
    ImGui::TableSetupColumn("##turn", ImGuiTableColumnFlags_WidthFixed, em * 2.2f);
    // 列头: 标明持仓条的方向
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(1);
    right(gray(), "占比");
    ImGui::TableSetColumnIndex(2);
    ImGui::TextDisabled("多头 ←");
    ImGui::SameLine();
    right(gray(), "→ 空头");
    if (ImGui::IsItemHovered())
      kit::tip("池内排名: 左端排名最前 (多头), 右端最后");
    ImGui::TableSetColumnIndex(3);
    right(gray(), "持有");
    ImGui::TableSetColumnIndex(4);
    right(gray(), "换手");
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (v.fs[k].strat == &s)
        factor_row(hub, st, v, k);
    ImGui::EndTable();
  }
  ImGui::EndChild();
  ImGui::PopID();
}

void pool_box(app::LiveHub &hub, TabBoardState &st, const View &v, const live::app::Fund::Pool &p) {
  begin_box("##pool", kit::Tone::Mid, focused(hub, K::Pool, p.name));
  const Seg head[] = {{text(), pc(p.e)}};
  if (box_head(hub, st, K::Pool, p.name, pool_name(st, p.name), kAcc, head)) {
    kit::Card c = money_card(hub, v, pool_name(st, p.name), [&](const app::FactorAt &a) { return a.pool == &p; });
    c.note(p.name + "\n池资金 = 持有 (黏性) + 池现金 (默认黏性)");
    c.row("池资金", money(hub, p.e * v.split.account.assets)).row("池现金", money(hub, p.cash));
    if (const std::set<std::string> *m = hub.in().pool(p.name))
      c.row("只数", strf("%zu", m->size()));
    c.show();
  }
  for (const live::app::Fund::Strat &s : p.strats)
    strat_box(hub, st, v, p, s);
  free_row(hub, st, v, p.name, p.cash);
  ImGui::EndChild();
}

// 锁仓一块 (侧栏, 有锁仓才出): 只数 · 占总资产, 悬停逐只; 点 = 选中 (看各只、逐只解锁); 调仓不动
void lock_box(app::LiveHub &hub, TabBoardState &st, const View &v) {
  const auto &locks = v.split.locks;
  if (locks.empty())
    return;
  double mv = 0;
  for (const std::string &c : locks)
    mv += static_cast<double>(hub.snapshot()->balance(c)) * v.price(c, hub);
  begin_box("##lock", kit::Tone::Mid, focused(hub, K::Lock));
  const Seg segs[] = {{text(), pc(v.split.account.assets > 0 ? mv / v.split.account.assets : 0)}};
  const bool hover = box_head(hub, st, K::Lock, "", strf("锁仓 %zu 只", locks.size()), kHot, segs);
  const app::Focus &fo = hub.in().focus;
  mark(fo.kind == K::Stock && std::ranges::find(locks, fo.id) != locks.end(), false);
  ImGui::EndChild();
  if (!hover)
    return;
  kit::Card c{.title = "锁仓 · 调仓不动"};
  c.note("退出了归属 (出了各池的持有, 池资金随之少了这份); 解锁回池外未分配, 在某池成分里即随对账进池");
  for (size_t j = 0; j < std::min(locks.size(), kCardRows); ++j)
    c.row(name_text(hub, locks[j]), money(hub, static_cast<double>(hub.snapshot()->balance(locks[j])) * v.price(locks[j], hub)));
  if (locks.size() > kCardRows)
    c.note(strf("另 %zu 只", locks.size() - kCardRows));
  c.show();
}

// 账户构成条 (账户块头下): 整个账户按 各池 (已归属 + 本池未分配 + 池现金) · 锁仓 · 池外未分配 · 池外现金 分段, 宽 = 占总资产; 悬停各段看额
constexpr std::array<ImVec4, 3> kPoolCols{ImVec4(0.24f, 0.44f, 0.71f, 1.f), ImVec4(0.48f, 0.36f, 0.71f, 1.f), ImVec4(0.18f, 0.56f, 0.51f, 1.f)};
void account_bar(const app::LiveHub &hub, TabBoardState &st, const View &v) {
  struct Part {
    std::string name;
    double own = 0, free = 0, cash = 0; // 已归属 / 未分配 / 池现金 (锁仓、池外现金记在 own)
    ImVec4 col;
  };
  std::vector<Part> parts;
  const auto val = [&](const std::string &c, int64_t n) { return static_cast<double>(n) * v.price(c, hub); };
  for (size_t i = 0; i < hub.fund().pools.size(); ++i) {
    const live::app::Fund::Pool &p = hub.fund().pools[i];
    Part x{.name = pool_name(st, p.name), .free = v.free_mv(p.name, hub), .cash = p.cash, .col = kPoolCols[i % kPoolCols.size()]};
    for (const app::FactorAt &a : v.fs)
      if (a.pool == &p)
        for (const auto &[c, n] : a.factor->theo)
          x.own += val(c, n);
    parts.push_back(std::move(x));
  }
  Part lock{.name = "锁仓", .col = kHot};
  for (const std::string &c : v.split.locks)
    lock.own += val(c, hub.snapshot()->balance(c));
  parts.push_back(std::move(lock));
  parts.push_back({.name = "池外未分配", .free = v.free_mv("", hub), .col = gray()});
  parts.push_back({.name = "池外现金", .own = std::max(0.0, v.split.out_cash), .col = ImGui::GetStyleColorVec4(ImGuiCol_FrameBgHovered)});
  const double assets = v.split.account.assets;
  const float h = ImGui::GetTextLineHeight() * 0.5f, w = ImGui::GetContentRegionAvail().x;
  const ImVec2 p0 = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  const bool hover = ImGui::IsItemHovered();
  const float mx = ImGui::GetIO().MousePos.x;
  ImDrawList *dl = ImGui::GetWindowDrawList();
  dl->AddRectFilled(p0, ImVec2(p0.x + w, p0.y + h), ImGui::GetColorU32(ImGuiCol_FrameBg));
  float x = p0.x;
  for (const Part &q : parts) {
    const double all = q.own + q.free + q.cash;
    const float dx = assets > 0 ? static_cast<float>(all / assets) * w : 0;
    if (dx <= 0)
      continue;
    ImVec4 lite = q.col;
    lite.w *= 0.45f;
    const float xo = x + static_cast<float>(assets > 0 ? q.own / assets : 0) * w; // 已归属 实 · 未分配与池现金 淡
    dl->AddRectFilled(ImVec2(x, p0.y), ImVec2(xo, p0.y + h), ImGui::GetColorU32(q.col));
    dl->AddRectFilled(ImVec2(xo, p0.y), ImVec2(x + dx, p0.y + h), ImGui::GetColorU32(lite));
    if (hover && mx >= x && mx < x + dx) {
      kit::Card c{.title = q.name + " " + money(hub, all)};
      c.row("占总资产", pc(all / assets));
      if ((q.own > 0) + (q.free > 0) + (q.cash > 0) > 1)
        c.row("已归属", money(hub, q.own)).row("未分配", money(hub, q.free)).row("池现金", money(hub, q.cash));
      c.show();
    }
    x += dx;
  }
}

// 顶行 (现 / 调仓后 · 读法) + 账户一大块: 头 (点 = 选中账户) = 总资产 · 持仓 · 杠杆, 账户构成条, 池并排 (宽按份额, 有保底) + 侧栏锁仓 / 池外未分配
void overview(app::LiveHub &hub, TabBoardState &st, const View &v) {
  const float em = ImGui::GetFontSize();
  ImGui::PushStyleVar(ImGuiStyleVar_ItemSpacing, ImVec2(em * 0.4f, em * 0.3f)); // 块与块之间留缝
  constexpr const char *kViews[] = {"现", "调仓后"}, *kViewTips[] = {"各因子按理论持股", "各因子按试算的目标 (范围外的 = 理论)"};
  if (int view = st.exp ? 1 : 0; kit::btn_bar(kViews, view, kViewTips))
    st.exp = view == 1;
  ImGui::SameLine(0, em);
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::Card{.title = "读法"}
        .row("百分比", "占总资产")
        .row("账户条", "各池 · 锁仓 · 池外未分配 · 现金; 实 = 已归属, 淡 = 未分配")
        .row("持仓条", "横 = 池内排名, 左端多头 (排名最前)")
        .row("小竖线", "进线 / 出线")
        .row("实心圈", "持有")
        .row("橙圈", "含融资")
        .row("空心圈", "要新买")
        .row("淡圈", "要卖")
        .row("青竖条", "在本次调仓范围内")
        .show();
  begin_box("##account", kit::Tone::Deep, focused(hub, K::Account));
  const auto &a = v.split.account;
  const Seg head[] = {{gray(), "总资产 "}, {text(), money(hub, a.assets)}, {gray(), "  持仓 "}, {text(), pc(a.assets > 0 ? a.mv / a.assets : 0)}, {gray(), "  杠杆 "}, {text(), strf("%.2f", a.net > 0 ? a.mv / a.net : 0.0)}};
  if (box_head(hub, st, K::Account, "", "账户", kAcc, head))
    kit::Card{.title = "账户 (券商真值)"}
        .row("净资产", money(hub, a.net))
        .row("自有", money(hub, a.mv - a.fin))
        .row("融资", money(hub, a.fin))
        .row("现金", money(hub, a.cash))
        .row("维持担保", a.debt > 1 ? pc(a.assets / a.debt) : std::string("—"))
        .show();
  account_bar(hub, st, v);
  const std::vector<live::app::Fund::Pool> &pools = hub.fund().pools;
  if (pools.empty())
    ImGui::TextDisabled("还没有策略: 选中账户, 在「选中」一行加组合");
  if (ImGui::BeginTable("##ovw", static_cast<int>(pools.size()) + 1, ImGuiTableFlags_SizingStretchProp | ImGuiTableFlags_NoPadOuterX)) {
    for (size_t i = 0; i < pools.size(); ++i)
      ImGui::TableSetupColumn(strf("##p%zu", i).c_str(), ImGuiTableColumnFlags_WidthStretch, static_cast<float>(pools[i].e) + 0.25f);
    ImGui::TableSetupColumn("##side", ImGuiTableColumnFlags_WidthFixed, em * 8);
    ImGui::TableNextRow();
    for (size_t i = 0; i < pools.size(); ++i) {
      ImGui::TableSetColumnIndex(static_cast<int>(i));
      ImGui::PushID(static_cast<int>(i));
      pool_box(hub, st, v, pools[i]);
      ImGui::PopID();
    }
    ImGui::TableSetColumnIndex(static_cast<int>(pools.size()));
    lock_box(hub, st, v);
    begin_box("##out", kit::Tone::Mid, focused(hub, K::Free, ""));
    free_row(hub, st, v, "", v.split.out_cash);
    ImGui::EndChild();
    ImGui::EndTable();
  }
  ImGui::EndChild();
  ImGui::PopStyleVar();
}

} // namespace live::gui::detail
