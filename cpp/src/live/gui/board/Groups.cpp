// Live 持仓 · 调仓页: 控件分组 (数据 / 下单 / 调仓 / 试算 / 账户 / 现金还款)
#include "live/gui/board/Common.hpp"

#include "lib/kit/widget/Widget.hpp"
#include "live/broker/Trace.hpp"

namespace live::gui::detail {

// ---- 控件分组 ----

// 一单的步骤条: 已过绿 / 当前橙 / 失败红 / 未到灰
void order_line(const app::OrderJob &j, const std::vector<std::string> &steps, bool priv) {
  ImGui::Text("%s", base::hms(j.sec).c_str());
  ImGui::SameLine();
  text_col(side_col(j.o.side), strf("%s%s", live::side_name(j.o.side), j.label.c_str()));
  ImGui::SameLine();
  ImGui::Text("%s %s ·", sec_text(j.o, priv).c_str(), j.live.c_str());
  for (size_t i = 0; i < steps.size(); ++i) {
    const ImVec4 c = i < j.at || j.st == app::JobSt::Ok ? kGreen : i > j.at              ? gray()
                                                               : j.st == app::JobSt::Err ? kRed
                                                                                         : kHot;
    ImGui::SameLine();
    text_col(c, steps[i] + (i + 1 < steps.size() ? " ›" : " ·"));
  }
  ImGui::SameLine();
  text_col(j.st == app::JobSt::Ok ? kGreen : j.st == app::JobSt::Err ? kRed
                                                                     : kHot,
           strf("%s %s", app::job_name(j.st), j.msg.c_str()));
}

// 一路此刻在哪: 各段「名 已用时」外 › 内, 末附最近发给客户端的命令
std::string where(const live::trace::Spot &s) {
  const auto now = std::chrono::steady_clock::now();
  std::string out;
  for (const live::trace::Spot::Seg &g : s.segs)
    out += strf("%s%s %.1fs", out.empty() ? "" : " › ", g.name.c_str(), std::chrono::duration<double>(now - g.t0).count());
  return s.cmd.empty() ? out : out + " · " + s.cmd;
}

// 刷新进度两行: 快照读于几时 · 行情时刻 · 接入的客户端; 次行 = 时有时无的: 接入断、在做的各路 (刷新 = 段栈; 事务 = 「名.步」+ 段栈)、
// 上轮刷新失败, 都没有即「空闲」
void progress(app::LiveHub &hub) {
  const live::Refresh &g = hub.refresh();
  const auto &snap = hub.snapshot();
  ImGui::Text("%s · 读于 %s · 行情 %s · %s", hub.client().name, base::hms(snap ? snap->at : -1).c_str(),
              base::hms(hub.in().price.sec).c_str(), g.who.empty() ? "未接入" : g.who.c_str());
  bool any = false;
  const auto sep = [&] {
    if (any)
      ImGui::SameLine();
    any = true;
  };
  if (!g.down.empty()) {
    sep();
    text_col(kRed, "✗ 接入: " + g.down);
  }
  if (!g.at.segs.empty()) {
    sep();
    text_col(kHot, where(g.at) + "…");
  }
  if (const auto &t = hub.task(); t && t->st == app::JobSt::Run) {
    sep();
    const live::trace::Spot &a = hub.task_at();
    text_col(kHot, t->name + (t->step.empty() ? "" : "." + t->step) + (a.segs.empty() ? "" : " : " + where(a)) + "…");
    if (!t->live.empty() && ImGui::IsItemHovered())
      kit::tip("%s", t->live.c_str());
  }
  if (!g.err.empty()) {
    sep();
    text_col(kRed, "✗ 上轮刷新失败");
    if (ImGui::IsItemHovered())
      kit::tip("%s", g.err.c_str());
  }
  if (!any)
    ImGui::TextDisabled("空闲");
}

// 一样拉取 (两样同形, 口径见 PullSpec): 按钮 (有事务在跑即禁) + 拉于哪天 · more, 没拉过标红
void pull_ctl(app::LiveHub &hub, app::Pull p, const std::string &more) {
  const app::PullSpec &s = app::spec(p);
  ImGui::BeginDisabled(hub.busy());
  if (ImGui::SmallButton(s.name))
    hub.pull(p);
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("%s\n读到快照后还没拉过、拉过满 %d 天%s%s即后台自动拉 (每天至多一次)", s.hint, s.age, *s.also ? "、或" : "", s.also);
  ImGui::SameLine();
  if (const base::Ymd d = hub.pulled(p))
    ImGui::Text("✓ %s%s", base::dash(d).substr(5).c_str(), more.c_str());
  else
    text_col(kRed, "未拉过");
  if (ImGui::IsItemHovered())
    kit::tip("%s", s.at);
}

void data_ctl(app::LiveHub &hub, TabBoardState &st) {
  if (ImGui::SmallButton("刷新"))
    hub.req();
  if (ImGui::IsItemHovered())
    kit::tip("客户端依次重查当日成交、持仓、挂单、信用资产与融资负债, 一轮查完整份更新");
  ImGui::SameLine();
  ImGui::TextUnformatted("定时");
  ImGui::SameLine();
  int every = st.every.value_or(static_cast<int>(hub.refresh().every));
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 3);
  if (ImGui::InputInt("s##every", &every, 0, 0))
    st.every = every;
  if (ImGui::IsItemDeactivatedAfterEdit())
    hub.every(std::max(0, every));
  if (!ImGui::IsItemActive())
    st.every.reset();
  if (ImGui::IsItemHovered())
    kit::tip("定时刷新周期 [s], 0 = 不定时; 回车或点别处生效. 本页可见时才刷");
  ImGui::SameLine(0, ImGui::GetFontSize());
  const app::Inputs::Terms &terms = hub.in().terms;
  pull_ctl(hub, app::Pull::Terms, terms.merged ? strf(" · %zu 只", terms.merged->list.size()) : "");
  ImGui::SameLine(0, ImGui::GetFontSize());
  pull_ctl(hub, app::Pull::Ledger, "");
  ImGui::SameLine(0, ImGui::GetFontSize());
  bool priv = hub.priv();
  if (ImGui::Checkbox("隐私", &priv))
    hub.set_priv(priv);
  if (ImGui::IsItemHovered())
    kit::tip("遮住代码、名称与金额 (连同其悬停提示与事务日志), 比例、只数、下单与卖出各列照显");
}

void order_ctl(app::LiveHub &hub, TabBoardState &st) {
  int px = static_cast<int>(hub.in().cfg.price);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 7);
  if (ImGui::Combo("委托价", &px, live::kPriceModeNames, IM_ARRAYSIZE(live::kPriceModeNames)))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.price = static_cast<live::PriceMode>(px); });
  if (ImGui::IsItemHovered())
    kit::tip("持仓行下单与调仓共用\n• 扫档: 对手盘累计恰好吃满该额那档\n• 对手价 / 对手价 ±1%%: 对手一档, 后者再朝成交方向偏 1%%\n• 本方价: 本方一档");
  ImGui::SameLine(0, ImGui::GetFontSize());
  ImGui::TextUnformatted("买入");
  ImGui::SameLine();
  if (int fin = st.fin ? 1 : 0; kit::btn_bar({"普通", "融资"}, fin))
    st.fin = fin == 1;
  if (ImGui::IsItemHovered())
    kit::tip("只管持仓行的手动买入 (融资买入 = 手动加杠杆; 调仓只用现金), 卖出一律担保品卖出; 手动买入的进未分配");
}

// 带禁区的百分比滑杆 (宽 w, 整条 0–100%): 滑块拖不过 top, 上限处一道竖线; 禁区两段分色: [top, mid) 橙 (T+1 未解禁), [mid, 100] 灰 (没有仓位);
// 文字 txt 居中. 拖动时 v = 手下的值 (截到 top), 返回是否在拖.
//   自画而不用 SliderFloat: 后者在拖的那一帧按鼠标位置画滑块, 事后截值也挡不住它画过上限
bool cap_slider(const char *id, float &v, float top, float mid, float w, const std::string &txt, const ImVec4 &col) {
  assert(0 <= top && top <= mid && mid <= 100.5f);
  const ImGuiStyle &s = ImGui::GetStyle();
  const ImVec2 a = ImGui::GetCursorScreenPos();
  const float h = ImGui::GetFrameHeight(), g = s.GrabMinSize, pad = 2, span = w - g - 2 * pad;
  ImGui::InvisibleButton(id, ImVec2(w, h));
  const bool act = ImGui::IsItemActive();
  if (act)
    v = std::clamp((ImGui::GetIO().MousePos.x - a.x - pad - g / 2) / span * 100, 0.f, top);
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const ImVec2 b(a.x + w, a.y + h);
  dl->AddRectFilled(a, b, ImGui::GetColorU32(act ? ImGuiCol_FrameBgActive : ImGui::IsItemHovered() ? ImGuiCol_FrameBgHovered
                                                                                                   : ImGuiCol_FrameBg),
                    s.FrameRounding);
  const auto x_at = [&](float p) { return a.x + pad + g / 2 + span * p / 100; };
  const auto zone = [&](float lo, float hi, ImU32 c) {
    if (hi - lo < 0.5f)
      return;
    const bool end = hi >= 100;
    dl->AddRectFilled(ImVec2(x_at(lo), a.y), ImVec2(end ? b.x : x_at(hi), b.y), c, end ? s.FrameRounding : 0, ImDrawFlags_RoundCornersRight);
  };
  zone(top, mid, ImGui::GetColorU32(ImVec4(kHot.x, kHot.y, kHot.z, kHot.w * 0.35f)));
  zone(mid, 100, ImGui::GetColorU32(ImGuiCol_TextDisabled, 0.35f));
  if (top < 100)
    dl->AddLine(ImVec2(x_at(top), a.y), ImVec2(x_at(top), b.y), ImGui::GetColorU32(kHot));
  const float gx = a.x + pad + span * v / 100;
  dl->AddRectFilled(ImVec2(gx, a.y + pad), ImVec2(gx + g, b.y - pad), ImGui::GetColorU32(act ? ImGuiCol_SliderGrabActive : ImGuiCol_SliderGrab), s.GrabRounding);
  const ImVec2 ts = ImGui::CalcTextSize(txt.c_str());
  dl->AddText(ImVec2(a.x + (w - ts.x) / 2, a.y + (h - ts.y) / 2), ImGui::GetColorU32(col), txt.c_str());
  return act;
}

// 卖出总 bar (按比例时可拖; 读 ⇄ 写即 live::rebal::gauge ⇄ spread): 自左 可拖 | 橙 T+1 未解禁 | 灰 所选部分没有仓位; 拖动即改各只的卖出设置
void bar_sell(app::LiveHub &hub) {
  const live::rebal::Cfg &cfg = hub.in().cfg;
  const bool on = cfg.how == live::rebal::How::Bar;
  const auto &p = hub.plan().plan;
  const live::rebal::Gauge g = p ? live::rebal::gauge(*p, cfg) : live::rebal::Gauge{};
  const auto of = [&](double x) { return g.all > 0 ? static_cast<float>(std::min(x / g.all, 1.0) * 100) : 0.f; };
  const float top = of(g.cap), mid = of(g.part);
  float pct = of(g.got);
  const bool locked = mid - top >= 0.5f;
  ImGui::BeginDisabled(!on || g.cap <= 0 || hub.busy());
  const bool drag = cap_slider("##bar_sell", pct, top, mid, ImGui::GetFontSize() * 9,
                               !on || g.all <= 0 ? std::string("—") : top < 99.5f ? strf("%.0f%% · 限 %.0f%%", pct, top)
                                                                                  : strf("%.0f%%", pct),
                               locked ? kHot : text());
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("卖出比例 (按比例时): 拖动即按同一比例分到范围内各持仓所选部分的卖出滑杆 (按能成单的档向下取, 照守最小单元; 卖满不管; "
             "剩下不足一个最小单元且已过半的即卖满, 不留碎股), 可再逐只调\n"
             "全长 = 卖的范围内全部持仓市值; 显示 = Σ 卖出额 / 全长\n"
             "可拖 %.0f%% = 所选部分里今日卖得满的\n"
             "橙 %.0f%% = 所选部分里今日买入的 (T+1 未解禁, 今日卖不了)\n"
             "灰 %.0f%% = 范围内持仓里所选部分没有仓位的 (如只选融资部分, 而这些持仓没有负债)",
             top, mid - top, 100 - mid);
  ImGui::EndDisabled();
  ImGui::SameLine(0, ImGui::GetStyle().ItemInnerSpacing.x);
  ImGui::TextUnformatted("卖出");
  if (!drag)
    return;
  if (std::map<std::string, int64_t> to = live::rebal::spread(*p, cfg, pct); to != cfg.sells)
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.sells = std::move(to); });
}

// 范围下拉 (卖买同形)
void scope_ctl(app::LiveHub &hub, const char *id, live::rebal::Scope live::rebal::Cfg::*m, bool on, const char *hint) {
  ImGui::TableNextColumn();
  int scope = static_cast<int>(hub.in().cfg.*m);
  ImGui::BeginDisabled(!on);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
  if (ImGui::Combo(id, &scope, live::rebal::kScopeNames, IM_ARRAYSIZE(live::rebal::kScopeNames)))
    hub.edit_cfg([m, scope](live::rebal::Cfg &c) { c.*m = static_cast<live::rebal::Scope>(scope); });
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("%s", hint);
}

// 调仓配置两行对仗 (列对齐): 侧 | 方式 | 部分 | 范围 | 比例 | 其余
//   卖: 按目标 / 手拖 / 按比例 | 自有 融资 | 范围 | 卖出总 bar   | 最小单元
//   买: 补到目标 (恒)          | 现金 (恒) | 范围 | 现金买入比例 | 执行 · 范围 · 动几只
void rebal_ctl(app::LiveHub &hub, TabBoardState &st, const View &v) {
  using live::rebal::How;
  using live::rebal::Parts;
  const live::rebal::Cfg &cfg = hub.in().cfg;
  const live::rebal::HowSpec &how = live::rebal::spec(cfg.how);
  if (!ImGui::BeginTable("##rebal", 6, ImGuiTableFlags_SizingFixedFit))
    return;
  // ---- 卖 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("卖");
  ImGui::TableNextColumn();
  for (size_t i = 0; i < std::size(live::rebal::kHows); ++i) {
    const How h = static_cast<How>(i);
    if (i)
      ImGui::SameLine(0, 2.0f);
    if (kit::toggle_btn(strf("%s##how", live::rebal::kHows[i].name).c_str(), cfg.how == h))
      hub.edit_cfg([h](live::rebal::Cfg &c) { c.how = h; });
    if (ImGui::IsItemHovered())
      kit::tip("%s", live::rebal::kHows[i].hint);
  }
  ImGui::TableNextColumn();
  const auto box = [&](const char *name, bool Parts::*part, const char *hint) {
    bool on = cfg.sell.parts.*part;
    ImGui::BeginDisabled(!how.parts);
    if (ImGui::Checkbox(strf("%s##sell", name).c_str(), &on))
      hub.edit_cfg([part, on](live::rebal::Cfg &c) { c.sell.parts.*part = on; });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("%s", hint);
  };
  box("自有", &Parts::own, "卖自有部分: 回款进现金\n只选自有 = 有自有部分的持仓整只卖: 混合持仓 (有负债也有自有部分) 回款先还其负债, 只卖自有部分做不到\n两部分都选 = 整只卖");
  ImGui::SameLine();
  box("融资", &Parts::fin, "卖融资部分: 卖到盖住融资部分, 回款先还本只负债 (去杠杆)\n两部分都选 = 整只卖");
  ImGui::TableNextColumn();
  {
    int scope = static_cast<int>(cfg.sell.scope);
    ImGui::BeginDisabled(!how.scope);
    ImGui::SetNextItemWidth(ImGui::GetFontSize() * 6);
    if (ImGui::Combo("##scope_sell", &scope, live::rebal::kScopeNames, IM_ARRAYSIZE(live::rebal::kScopeNames)))
      hub.edit_cfg([scope](live::rebal::Cfg &c) { c.sell.scope = static_cast<live::rebal::Scope>(scope); });
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("卖的范围: 只动这些持仓 (按两融条款); 按目标与按比例认它, 手拖不看");
  }
  ImGui::TableNextColumn();
  bar_sell(hub);
  ImGui::TableNextColumn();
  double unit = st.unit.value_or(cfg.unit);
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 5);
  if (ImGui::InputDouble("最小单元", &unit, 0, 0, "%.0f"))
    st.unit = unit;
  if (ImGui::IsItemDeactivatedAfterEdit())
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.unit = std::max(0.0, unit); });
  if (!ImGui::IsItemActive())
    st.unit.reset();
  if (ImGui::IsItemHovered())
    kit::tip("元, 不足此额的单不做, 新开仓至少买这么多 (卖买同用); 回车或点别处生效");
  // ---- 买 ----
  ImGui::TableNextRow();
  ImGui::TableNextColumn();
  ImGui::TextUnformatted("买");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("补到目标");
  if (ImGui::IsItemHovered())
    kit::tip("动的各只补到账户目标 (各因子目标 + 未分配); 各池只花自己的钱 (池现金 + 归本池的卖出回款), 不够即本池那份同比缩 (补齐率)");
  ImGui::TableNextColumn();
  ImGui::TextDisabled("现金");
  if (ImGui::IsItemHovered())
    kit::tip("调仓只用现金买: 融资有成本, 杠杆手动融资买入加");
  scope_ctl(hub, "##scope_buy", &live::rebal::Cfg::buy, true, "买的范围: 只补这些 (按两融条款)");
  ImGui::TableNextColumn();
  int pct = static_cast<int>(std::lround(cfg.pct));
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 9);
  if (ImGui::SliderInt("现金买入", &pct, 0, 100, "%d%%"))
    hub.edit_cfg([&](live::rebal::Cfg &c) { c.pct = pct; });
  if (ImGui::IsItemHovered())
    kit::tip("各池本次用掉自己的钱 (池现金 + 归本池的卖出回款) 的比例, 合计另不超卖后账户现金的这个比例; 0 = 只卖");
  ImGui::TableNextColumn();
  const app::PlanView &pv = hub.plan();
  ImGui::BeginDisabled(!pv.plan || !pv.wait.empty() || pv.plan->orders.empty() || hub.busy() || !hub.doubt().empty() || !hub.wipe().empty());
  if (ImGui::SmallButton("执行调仓"))
    st.run = true;
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled) && (!hub.doubt().empty() || !hub.wipe().empty()))
    kit::tip("对账没过 (见试算状态行): 持仓不齐或有待确认的清掉, 先处理");
  ImGui::SameLine();
  text_col(kAcc, focus_name(hub, st));
  if (ImGui::IsItemHovered())
    kit::tip("范围 = 选中的对象 (总览 / 持仓表里点); 范围外的因子不动");
  if (v.plan) {
    const live::Snapshot *s = hub.snapshot().get();
    int n = 0;
    for (const auto &[c, w] : v.plan->want)
      if (const live::Position *h = s ? s->positions.find(c) : nullptr; w != (h ? h->balance : 0))
        ++n;
    ImGui::SameLine();
    ImGui::TextDisabled("动 %d 只", n);
  }
  ImGui::EndTable();
}

// 表头分组底色: 同组 = 同一等式的分项 (其和是紧邻的那列), 相邻组异色; 0 = 不着色
constexpr std::array<ImVec4, 3> kTints{ImVec4(0.30f, 0.55f, 1.00f, 0.16f), ImVec4(0.70f, 0.45f, 1.00f, 0.16f), ImVec4(0.95f, 0.80f, 0.25f, 0.16f)};
// 自适应表的表头一行 (各列名按折行与否; group 给了即按组铺底色, 下标 = 列, 值 = kTints 序号 + 1)
void fit_heads(std::span<const char *const> heads, const kit::Fit &f, std::span<const int> group = {}) {
  assert(group.empty() || group.size() == heads.size());
  for (const char *h : heads)
    ImGui::TableSetupColumn(kit::fit_name(h, f.wrap).c_str());
  kit::head_row(static_cast<int>(heads.size()), [&](int c) { return kit::Head{ImGui::TableGetColumnName(c), "", group.empty() || !group[c] ? 0 : ImGui::GetColorU32(kTints[group[c] - 1])}; });
}

// 对账的闸 (先于试算状态, 占同一行): 待确认的清掉 = 各只 + 清掉 / 不清; 持仓不齐 = 原因. 都没有 → false
bool wipe_line(app::LiveHub &hub) {
  if (const std::vector<std::string> &w = hub.wipe(); !w.empty()) {
    std::string s;
    for (const std::string &c : w)
      s += (s.empty() ? "" : "、") + name_text(hub, c);
    text_col(kHot, strf("对账要清掉 %zu 只的全部归属 (疑为读漏, 确认前不调仓): %s", w.size(), s.c_str()));
    ImGui::SameLine();
    if (ImGui::SmallButton("清掉"))
      hub.settle_wipe(true);
    if (ImGui::IsItemHovered())
      kit::tip("确是卖光了: 清掉它们在各因子的归属");
    ImGui::SameLine();
    if (ImGui::SmallButton("不清"))
      hub.settle_wipe(false);
    if (ImGui::IsItemHovered())
      kit::tip("是读漏了: 归属留着, 下一份快照再对");
    return true;
  }
  if (const std::string &d = hub.doubt(); !d.empty()) {
    text_col(kHot, "没对账、不调仓: " + d);
    if (ImGui::IsItemHovered())
      kit::tip("读漏一行会把它的归属清掉 (清了回不来), 故快照齐了才对账; 让出 / 补成要先有价 (卖出回款 / 买入成本进池现金)\n持仓不齐: 点刷新再读一轮; 缺价: 行情到了即自动再对");
    return true;
  }
  return false;
}

// 试算: 状态一行 (对账的闸 / 出错 / 试算时刻 · 等什么) + 一表; 未出即空格, 在等即上一份
void plan_sheet(app::LiveHub &hub, TabBoardState &st) {
  const app::PlanView &v = hub.plan();
  if (wipe_line(hub)) {
  } else if (!v.err.empty())
    text_col(kRed, "✗ " + v.err);
  else if (!v.plan)
    ImGui::TextDisabled("%s", v.wait.empty() ? "(等试算)" : v.wait.c_str());
  else
    ImGui::TextDisabled("试算于 %s%s%s", base::hms(v.plan->sec).c_str(), v.wait.empty() ? "" : " · ", v.wait.c_str());
  // 列序随资金走: 卖 (还款) → 卖后 → 本次买入 (补齐率 · 入选) → 卖不了的 → 省下的 → 成本
  constexpr int kN = 9;
  constexpr const char *kHeads[kN] = {"卖出|还款", "卖后|现金", "卖后|保证金", "本次|买入", "补齐", "入选", "待手|动卖", "抵消", "成本"};
  constexpr int kGroup[kN] = {0, 1, 1, 0, 0, 0, 0, 0, 0};
  if (!kit::begin_fit("##plan", kHeads, kFlags, st.plan_fit))
    return;
  fit_heads(kHeads, st.plan_fit, kGroup);
  ImGui::TableNextRow();
  if (v.plan) {
    const live::rebal::Plan &p = *v.plan;
    const auto w = [&](double x) { return money(hub, x); };
    const std::array<std::string, kN> cells{w(p.R), w(p.C), p.X ? w(*p.X) : "—", w(p.use), pc(p.alpha), strf("%d/%d", p.picked, p.gaps), strf("%zu 只", p.frozen.size()), w(p.save), strf("%.0f", p.cost)};
    const std::array<ImVec4, kN> cols{p.R > 0 ? kHot : text(), text(), p.X ? text() : gray(), text(), p.alpha < 0.999 ? kHot : text(), text(), p.frozen.empty() ? gray() : kHot, text(), text()};
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      if (!right(cols[c], cells[c]))
        continue;
      switch (c) {
      case 0:
        kit::tip("手动卖的票里有融资负债的, 担保品卖出回款先还本只负债 (券商自动, 每只至多还清): 这部分不进现金, 负债等额减\n卖后现金 / 保证金与账户「调仓后」都已按它算");
        break;
      case 2:
        if (!p.X) {
          std::string t = "以下卖出还款的股票缺融资保证金比例, 无法估算卖后可用保证金:";
          for (const auto &h : p.holds)
            if (h.leg.order && h.leg.order->fin > 0 && !h.ratio)
              t += "\n  " + name_text(hub, h.code);
          kit::tip("%s", t.c_str());
        }
        break;
      case 4:
        if (p.fill.size() == hub.fund().pools.size()) {
          kit::Card card{.title = "补齐 " + pc(p.alpha)};
          card.note("各池只花自己的钱 (池现金 + 归本池的卖出回款) × 现金买入比例, 不够即本池那份同比缩; 合计另不超卖后账户现金");
          for (size_t i = 0; i < p.fill.size(); ++i)
            card.row(pool_name(st, hub.fund().pools[i].name), pc(p.fill[i]) + " · 预算 " + money(hub, p.budget[i]));
          card.show();
        }
        break;
      case 5:
        kit::tip("下了买单的只数 / 补得了的缺口只数");
        break;
      case 6: {
        std::string t = "要减但有融资负债: 自动换手不卖 (卖了回款先还负债, 被迫降杠杆), 手动卖";
        for (const std::string &code : p.frozen)
          t += "\n  " + name_text(hub, code);
        kit::tip("%s", t.c_str());
        break;
      }
      case 7:
        kit::tip("同票一因子买、一因子卖, 内部划转不必成交的额");
        break;
      case 8:
        kit::tip("滑点 + 手续费 [元]");
        break;
      default:
        break;
      }
    }
  } else
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c);
      right(gray(), "—");
    }
  end_fit(kHeads, st.plan_fit);
}

// 事务一行: 时刻 名称 · 状态 · 实时进度 结果
void task_line(app::LiveHub &hub) {
  const auto &t = hub.task();
  if (!t)
    return ImGui::TextDisabled("无事务");
  text_col(t->st == live::app::JobSt::Err ? kRed : t->st == app::JobSt::Run ? kHot
                                                                            : text(),
           strf("%s %s · %s%s%s %s", base::hms(t->sec).c_str(), t->name.c_str(), app::job_name(t->st), t->live.empty() ? "" : " · ", t->live.c_str(), t->msg.c_str()));
}

// 账户对照: 现 / 调仓后 / 变动%, 调仓后与现不同的格标色; 变动按该列好坏着色 (好红坏绿);
//   变动 = 相对现值, 现值近 0 (如现金几乎用光) 时比例无意义: 超 kChgClip 只写 >+1000% / <-1000%
constexpr double kChgClip = 1000; // [%]
void sheet(const live::rebal::Sheet *n, const live::rebal::Sheet *e, bool priv, kit::Fit &fit) {
  // 列序如 T 型账: 净资产 + 负债 = 总资产 = 现金 + 持仓市值, 持仓市值 = 融资持仓 + 自有持仓; 其后保证金与比率
  constexpr int kN = 10;
  constexpr const char *kHeads[kN + 1] = {"", "净资产", "负债", "总资产", "现金", "持仓|市值", "融资|持仓", "自有|持仓", "可用|保证金", "杠杆", "维持|担保"};
  constexpr int kGroup[kN + 1] = {0, 1, 1, 0, 2, 2, 3, 3, 0, 0, 0};
  constexpr int kGood[kN] = {1, -1, 1, 1, 1, 1, 1, 1, -1, 1}; // 涨为好 1 / 跌为好 -1
  using Vals = std::array<std::optional<double>, kN>;
  const auto vals = [](const live::rebal::Sheet &s) { return Vals{s.net, s.debt, s.assets, s.cash, s.mv, s.fin, s.mv - s.fin, s.X, s.lev, s.maint}; };
  const auto txt = [](int c, double v) { return c == 8 ? strf("%.2f", v) : c == 9 ? strf("%.0f%%", v * 100)
                                                                                  : live::app::wan(v); };
  if (!kit::begin_fit("##sheet", kHeads, kFlags, fit))
    return;
  fit_heads(kHeads, fit, kGroup);
  const Vals now = n ? vals(*n) : Vals{}, exp = e ? vals(*e) : Vals{};
  for (int r = 0; r < 2; ++r) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::TextUnformatted(r ? "调仓后" : "现");
    for (int c = 0; c < kN; ++c) {
      ImGui::TableSetColumnIndex(c + 1);
      const std::optional<double> &v = (r ? exp : now)[c];
      if (!v)
        right(gray(), "—");
      else if (priv)
        masked_num();
      else if (r && now[c] && txt(c, *v) != txt(c, *now[c]))
        right(kHot, txt(c, *v));
      else
        right(txt(c, *v));
    }
  }
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(0);
  ImGui::TextUnformatted("变动");
  for (int c = 0; c < kN; ++c) {
    ImGui::TableSetColumnIndex(c + 1);
    if (!now[c] || !exp[c] || *now[c] == 0) {
      right(gray(), "—");
      continue;
    }
    const double d = (*exp[c] - *now[c]) / std::abs(*now[c]) * 100;
    const std::string s = std::abs(d) > kChgClip ? (d > 0 ? ">+1000%" : "<-1000%") : strf("%+.1f%%", d);
    if (s == "+0.0%" || s == "-0.0%")
      right(gray(), "0");
    else
      right(kit::tint(d * kGood[c], 0), s);
  }
  end_fit(kHeads, fit);
}

// 已清仓仍负债 (快照的, 欠款升序; 可空) 与其合计
std::vector<const live::Debt *> orphans_of(const live::Snapshot *s, double &owe) {
  std::vector<const live::Debt *> os = s ? live::orphans(*s) : std::vector<const live::Debt *>{};
  owe = 0;
  for (const live::Debt *d : os)
    owe += d->amount;
  return os;
}
// 还款比例 (全长 = 已清仓仍负债合计): top = 现金够还到的 [%]; pct = 拖过的 (截到 top), 否则 top;
//   pct 到 100% = 全部还清 (cap = ∞: 各合约还到应还, 含其后计的利息, 不留尾巴), 否则 cap = pct × 合计 [元]
struct Pay {
  float top = 0, pct = 0;
  double cap = 0;
  bool full() const { return pct >= 100; }
  double amount(double owe) const { return full() ? owe : cap; } // 显示的额
};
Pay pay_of(const TabBoardState &st, const live::Snapshot *s, double owe) {
  Pay p;
  if (!s || owe <= 0)
    return p;
  p.top = static_cast<float>(std::min(s->account.cash / owe, 1.0) * 100);
  p.pct = st.pay ? std::min(*st.pay, p.top) : p.top;
  p.cap = p.full() ? HUGE_VAL : p.pct / 100 * owe;
  return p;
}

// 现金还款一行: 已清仓仍负债 只数 · 合计 (悬停列各只) · 还款比例 bar · 现金还款 (点了先确认)
void repay_ctl(app::LiveHub &hub, TabBoardState &st) {
  const live::Snapshot *s = hub.snapshot().get();
  double owe = 0;
  const std::vector<const live::Debt *> os = orphans_of(s, owe);
  const bool priv = hub.priv();
  ImGui::TextUnformatted("已清仓仍负债");
  ImGui::SameLine();
  if (os.empty())
    ImGui::TextDisabled("无");
  else
    text_col(kHot, strf("%zu 只 %s", os.size(), priv ? app::kMask : live::app::wan(owe).c_str()));
  if (ImGui::IsItemHovered()) {
    std::string t = "持仓里已无、融资负债还在的 (卖出回款没还清的融资合约); 持仓着的负债不在此列, 归调仓管\n"
                    "现金还它们: 省利息, 可用保证金也随之增";
    for (const live::Debt *d : os)
      t += strf("\n  %s 负债 %s", sec_text(hub, *d).c_str(), priv ? app::kMask : live::app::wan(d->amount).c_str());
    kit::tip("%s", t.c_str());
  }
  ImGui::SameLine(0, ImGui::GetFontSize());
  const Pay pay = pay_of(st, s, owe);
  ImGui::BeginDisabled(os.empty() || hub.busy());
  float pct = pay.pct;
  const std::string txt = os.empty() ? std::string("—") : strf("%.0f%% · %s", pct, priv ? app::kMask : live::app::wan(pay.amount(owe)).c_str());
  if (cap_slider("##pay", pct, pay.top, pay.top, ImGui::GetFontSize() * 9, txt, text()))
    st.pay = pct;
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("还款比例: 全长 = 已清仓仍负债合计, 默认 = 现金够还到的; 灰 = 现金不够还的\n"
             "欠款少的先还 (逐只还清再下一只, 只内按开仓日期), 少点几笔; 拖到 100%% = 全部还清 (各合约还到应还, 含利息, 不留尾巴)");
  ImGui::SameLine();
  ImGui::BeginDisabled(pay.amount(owe) < 0.01);
  if (ImGui::SmallButton("现金还款"))
    st.pay_ask = true;
  ImGui::EndDisabled();
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("客户端「融资业务 › 现金还款」页逐笔指定合约还 (已清仓仍负债的各只, 欠款少的先还), 做完刷新一轮; 点了先确认");
}

void confirm_repay(app::LiveHub &hub, TabBoardState &st) {
  if (st.pay_ask) {
    ImGui::OpenPopup("确认现金还款");
    st.pay_ask = false;
  }
  if (!ImGui::BeginPopupModal("确认现金还款", nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return;
  const live::Snapshot *s = hub.snapshot().get();
  double owe = 0;
  const std::vector<const live::Debt *> os = orphans_of(s, owe);
  const Pay pay = pay_of(st, s, owe);
  const bool priv = hub.priv();
  if (pay.full())
    ImGui::Text("用现金把已清仓仍负债的融资合约全部还清 (指定合约, 欠款少的先还; 各合约还到应还, 含利息), 约 %s?", priv ? app::kMask : live::app::wan(owe).c_str());
  else
    ImGui::Text("用现金还已清仓仍负债的融资合约 (指定合约, 欠款少的先还), 共至多 %s (%.0f%%)?", priv ? app::kMask : live::app::wan(pay.cap).c_str(), pay.pct);
  for (const live::Debt *d : os)
    ImGui::Text("  %s 负债 %s", sec_text(hub, *d).c_str(), priv ? app::kMask : live::app::wan(d->amount).c_str());
  ImGui::TextDisabled("持仓着的负债不动; 额度另以现金封顶 (现金 %s)", priv || !s ? app::kMask : live::app::wan(s->account.cash).c_str());
  ImGui::BeginDisabled(os.empty() || pay.amount(owe) < 0.01 || hub.busy());
  if (kit::primary("还款")) {
    hub.repay(pay.cap);
    st.pay.reset();
    ImGui::CloseCurrentPopup();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消"))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
}

// 控件分组: 一行一组, 左格组名, 右格控件行与定高的状态行
void groups(app::LiveHub &hub, TabBoardState &st, const View &v) {
  if (!ImGui::BeginTable("##groups", 2, ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH))
    return;
  ImGui::TableSetupColumn("", ImGuiTableColumnFlags_WidthFixed);
  ImGui::TableSetupColumn("", ImGuiTableColumnFlags_WidthStretch);
  const auto row = [](const char *name) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::TextDisabled("%s", name);
    ImGui::TableSetColumnIndex(1);
  };
  row("选中");
  sel_ctl(hub, st, v);
  row("数据");
  data_ctl(hub, st);
  progress(hub);
  row("下单");
  order_ctl(hub, st);
  for (size_t i = 0; i < kOrderLines; ++i)
    if (i < hub.orders().size())
      order_line(hub.orders()[i], hub.steps(), hub.priv());
    else if (i == 0)
      ImGui::TextDisabled("还没下过单");
    else
      ImGui::TextUnformatted("");
  row("调仓");
  rebal_ctl(hub, st, v);
  plan_sheet(hub, st);
  task_line(hub);
  row("账户");
  const app::PlanView &pv = hub.plan();
  sheet(pv.now ? &*pv.now : nullptr, pv.plan ? &pv.plan->exp : nullptr, hub.priv(), st.account_fit);
  repay_ctl(hub, st);
  ImGui::EndTable();
}

} // namespace live::gui::detail
