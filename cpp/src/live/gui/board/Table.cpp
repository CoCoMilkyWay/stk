// Live 持仓 · 调仓页: 持仓表 + 事务日志 + 行情图
#include "live/gui/board/Common.hpp"

#include "beta/app/hub/RiskHub.hpp"
#include "beta/gui/RiskBadge.hpp"
#include "features/store/Lib.hpp" // kAllPoolName
#include "lib/kit/table/Sheet.hpp"
#include "lib/kit/widget/Widget.hpp"

namespace live::gui::detail {

// ---- 持仓表 ----

// 持仓表上方的提示行 (定高): 帧没出的原因、无持仓、持仓表里没有的代码的挂单
void info_line(app::LiveHub &hub, const std::set<std::string> &held) {
  const app::BoardView &v = hub.board();
  if (!v.err.empty())
    return text_col(kRed, "✗ " + v.err);
  if (!v.wait.empty())
    return ImGui::TextDisabled("%s%s", v.wait.c_str(), v.frame ? " · 表为上一份" : "");
  if (v.frame->rows.empty())
    return ImGui::TextDisabled("无持仓");
  const auto &pendings = v.snap->pendings;
  std::string s;
  int n = 0;
  for (const live::Pending &o : pendings.list)
    if (!held.count(o.code)) {
      ++n;
      s += strf("%s%s %s %lld股 @%.3f %s", s.empty() ? "" : "、", live::side_name(o.side), sec_text(hub, o).c_str(),
                static_cast<long long>(o.qty - o.filled), o.price, o.status.c_str());
    }
  if (!n)
    return ImGui::TextUnformatted("");
  ImGui::Text("表外挂单 %d 笔: %s", n, s.c_str());
  if (ImGui::IsItemHovered())
    kit::tip("%s", s.c_str());
}

// 状态列: 今日成交 ●、挂单 ○, 按方向着色
struct Flows {
  std::map<std::string, std::vector<const live::Fill *>> fills;
  std::map<std::string, std::vector<const live::Pending *>> pendings;
};
Flows flows_of(const live::Snapshot &s) {
  Flows f;
  for (const live::Fill &x : s.fills.rows)
    f.fills[x.code].push_back(&x);
  for (const live::Pending &x : s.pendings.list)
    f.pendings[x.code].push_back(&x);
  return f;
}
void flow_cell(const Flows &f, const std::string &code, bool priv) {
  const auto fi = f.fills.find(code);
  const auto oi = f.pendings.find(code);
  if (priv) {
    if (fi != f.fills.end() || oi != f.pendings.end())
      masked();
    return;
  }
  std::string tips;
  bool any = false;
  const auto mark_side = [&](const char *m, auto &xs) {
    for (const int s : live::kSides)
      if (std::any_of(xs.begin(), xs.end(), [&](auto *x) { return x->side == s; })) {
        if (any)
          ImGui::SameLine(0, 0);
        text_col(side_col(s), m);
        any = true;
      }
  };
  if (fi != f.fills.end()) {
    mark_side("●", fi->second);
    tips += strf("成交 %zu 笔\n", fi->second.size());
    for (const live::Fill *x : fi->second)
      tips += strf("  %s %s %lld股 @%.3f\n", live::side_name(x->side), base::hms(x->sec).c_str(), static_cast<long long>(x->qty), x->price);
  }
  if (oi != f.pendings.end()) {
    mark_side("○", oi->second);
    tips += strf("挂单 %zu 笔\n", oi->second.size());
    for (const live::Pending *x : oi->second)
      tips += strf("  %s %s %lld%s股 @%.3f %s\n", live::side_name(x->side), base::hms(x->sec).c_str(), static_cast<long long>(x->qty - x->filled),
                   x->filled ? strf("/%lld", static_cast<long long>(x->qty)).c_str() : "", x->price, x->status.c_str());
  }
  if (any && ImGui::IsItemHovered())
    kit::tip("%s", tips.c_str());
}

// 下单按钮: 买卖镜像各几额一个 (买侧额由大到小 ⇄ 卖侧由小到大, 两侧额大的在外), 填充 = 该额的滑点色;
// 未持有的卖不了; 点了直接下 (解锁与否由 can 管)
struct OrderBtn {
  int side;
  size_t idx;
};
constexpr std::array<OrderBtn, 6> kOrderBtns = {{{live::kBuy, 2}, {live::kBuy, 1}, {live::kBuy, 0}, {live::kSell, 0}, {live::kSell, 1}, {live::kSell, 2}}};

void order_cell(app::LiveHub &hub, TabBoardState &st, const live::board::Row &r, bool can) {
  if (r.closed)
    return ImGui::TextDisabled("今日清仓");
  assert(r.quote);
  // 悬停: 价格 (micro price) / 预期成交价 / 滑点 / 成本; 5 档吃不满的标 > (成交价买标 >、卖标 <, 实际更差)
  const auto btn_tip = [&](const live::Slip &x, int s) {
    if (!live::ref(*r.quote))
      return std::string("无行情");
    std::string t = strf("价格 %.3f (micro price)", r.quote->price);
    if (r.auction)
      return t + "\n竞价中";
    if (!x.price)
      return t + "\n对手盘空";
    const char *worse = x.full ? "" : ">";
    return t + strf("\n预期成交价 %s%.3f\n滑点 %s%.1fbp\n成本 %s%.1f 元", x.full ? "" : s > 0 ? ">"
                                                                                              : "<",
                    *x.price, worse, *x.pct, worse, *x.cost);
  };
  ImGui::BeginDisabled(!can);
  ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(ImGui::GetFontSize() * 0.12f, ImGui::GetStyle().FramePadding.y));
  for (size_t i = 0; i < kOrderBtns.size(); ++i) {
    const auto [s, k] = kOrderBtns[i];
    const double n = live::kNotionals[k];
    if (i)
      ImGui::SameLine(0, i == kOrderBtns.size() / 2 ? ImGui::GetFontSize() * 0.3f : 1);
    const live::Slip x = r.slips ? (*r.slips)[s][k] : live::Slip{};
    const std::optional<ImVec4> fill = slip_col(x.pct);
    ImGui::PushStyleColor(ImGuiCol_Text, side_col(s));
    if (fill)
      ImGui::PushStyleColor(ImGuiCol_Button, ImVec4(fill->x, fill->y, fill->z, 0.45f));
    ImGui::BeginDisabled(s < 0 && !r.market_value);
    const bool hit = ImGui::SmallButton(strf("%s##o%zu", size_text(n).c_str(), i).c_str());
    ImGui::EndDisabled();
    ImGui::PopStyleColor(fill ? 2 : 1);
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("%s", btn_tip(x, s).c_str());
    if (hit)
      hub.submit(r.code, s, n, s > 0 && st.fin ? live::Credit::Margin : live::Credit::Plain);
  }
  ImGui::PopStyleVar();
  ImGui::EndDisabled();
}

void confirm_run(app::LiveHub &hub, TabBoardState &st) {
  if (st.run) {
    ImGui::OpenPopup("确认调仓");
    st.run = false;
  }
  if (!ImGui::BeginPopupModal("确认调仓", nullptr, ImGuiWindowFlags_AlwaysAutoResize))
    return;
  const app::PlanView &pv = hub.plan();
  const live::rebal::Plan *p = pv.plan && pv.wait.empty() ? &*pv.plan : nullptr;
  if (!p) {
    ImGui::TextDisabled("试算已失效");
  } else {
    int sell = 0, buy = 0;
    for (const live::rebal::Order &o : p->orders)
      (o.side < 0 ? sell : buy)++;
    ImGui::Text("范围 %s: 卖 %d 单、现金买 %d 单, 买入 %s, 成本约 %.0f 元?", focus_name(hub, st).c_str(), sell, buy, money(hub, p->use).c_str(), p->cost);
    ImGui::TextDisabled("先卖后买, 一单没下成只记下、接着下; 末了刷新一轮, 按持仓变动回写范围内的因子, 范围外的不动");
  }
  ImGui::BeginDisabled(!p || hub.busy() || !hub.doubt().empty() || !hub.wipe().empty());
  if (kit::primary("执行")) {
    hub.run();
    ImGui::CloseCurrentPopup();
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消"))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
}

enum Column {
  kColLock,
  kColCode,
  kColName,
  kColPosPct,
  kColFlow,
  kColFin,
  kColOrder,
  kColDayPct,
  kColDay,
  kColPnlPct,
  kColMv,
  kColTgt,
  kColOwn,
  kColBars,
  kColSell,
  kColAmt,
  kColCount
};
constexpr const char *kHeads[kColCount] = {"锁", "代码", "名称", "仓位%", "状态", "融", "买 / 卖", "当日%", "当日", "盈亏%", "市值", "目标", "归属", "融资|可卖", "卖出", "金额"};

using Caps = std::unordered_map<std::string, double>;           // 代码 → 总市值 [亿元]
using Holds = std::map<std::string, const live::rebal::Hold *>; // 代码 → 试算的持仓行

// 代码 → 全局 id (资产轴, 账户一侧同一查法); 资产库没就绪或本地库没有 → 无
std::optional<uint32_t> id_of(const state::SharedData &data, const std::string &code) {
  if (!data.task_state.data.asset_info_ready)
    return std::nullopt;
  const data::fund::AssetAxis &ax = data::fund::asset_axis();
  const size_t id = ax.find(code_ex(code, rule::exch_of(code)));
  return id < ax.size() ? std::optional<uint32_t>(static_cast<uint32_t>(id)) : std::nullopt;
}

// 本地库最新收盘的总市值; 没有即不记
void add_cap(Caps &caps, const state::SharedData &data, const std::string &code) {
  const std::optional<uint32_t> id = id_of(data, code);
  if (!id || *id >= data.asset_info.stocks.size())
    return;
  if (const data::asset::StockInfo *s = data.asset_info.find(*id); s && std::isfinite(s->mcap))
    caps.emplace(code, s->mcap);
}

ImGuiTableColumnFlags col_flags(int c) {
  switch (c) {
  case kColCode:
  case kColName:
    return 0;
  case kColLock:
  case kColFlow:
  case kColFin:
  case kColOrder:
  case kColOwn:
  case kColSell:
  case kColAmt:
    return ImGuiTableColumnFlags_NoSort;
  default:
    return ImGuiTableColumnFlags_PreferSortDescending;
  }
}

// 账户目标股数 (动的 = 试算的, 否则 = 持仓)
int64_t want_of(const View &v, const std::string &code, int64_t bal) {
  if (!v.plan)
    return bal;
  const auto i = v.plan->want.find(code);
  return i == v.plan->want.end() ? bal : i->second;
}

// 排序键: 代码 / 名称按串, 其余按数值 (空值 = kNoKey); 融资·可卖按融资占市值; 目标按目标市值
kit::SheetKey sort_key(const live::board::Row &r, int c, const View &v, const app::LiveHub &hub, const live::Snapshot &s) {
  const auto num = [](const std::optional<double> &x) { return x.value_or(kit::kNoKey); };
  switch (c) {
  case kColCode:
    return r.code;
  case kColName:
    return r.name;
  case kColPosPct:
    return num(r.position_pct);
  case kColDayPct:
    return num(r.day_pnl_pct);
  case kColDay:
    return num(r.day_pnl);
  case kColPnlPct:
    return num(r.pnl_pct);
  case kColMv:
    return num(r.market_value);
  case kColTgt: {
    const live::Position *h = s.positions.find(r.code);
    return static_cast<double>(want_of(v, r.code, h ? h->balance : 0)) * v.price(r.code, hub);
  }
  case kColBars:
    return r.margin_value && r.market_value.value_or(0) > 0 ? *r.margin_value / *r.market_value : kit::kNoKey;
  default:
    assert(false);
    return kit::kNoKey;
  }
}

// 表头点选排序 (三态, 不排 = 帧序; sheet_order): 今日清仓恒在后 (组), 空值恒末
std::vector<const live::board::Row *> sorted(const live::board::Frame &f, const View &v, const app::LiveHub &hub, const live::Snapshot &s) {
  std::vector<const live::board::Row *> rows;
  for (const live::board::Row &r : f.rows)
    rows.push_back(&r);
  const kit::SheetSort so = kit::sheet_sort();
  sheet_order(rows, so, [&](const live::board::Row *r) { return sort_key(*r, so.col, v, hub, s); }, [](const live::board::Row *r) { return r->closed; });
  return rows;
}

void head_tip(int c, const live::board::Frame &f) {
  switch (c) {
  case kColLock:
    return kit::tip("小锁: 点 = 锁仓 / 解锁 (即时生效)\n锁仓 = 整只退出归属、调仓不动, 出各池的持有与理论持股; 解锁回池外未分配");
  case kColCode:
    return kit::tip("点代码 = 选中这只 (调仓范围 = 本只); 点行别处 = 看行情");
  case kColName:
    return kit::tip("名称: 青 = 在账户目标里, 灰 = 今日清仓 / 这次不入的\n名前 = 风控标志 (字 = 类别 · 边色 = 强度 · 红底 = 次日危险; 按持有它的池的标定, 无 = 全市场; 悬停牌 = 在挂各件)\n表末 = 账户目标里未持有的, 再接名单里未持有的; 悬停看总市值、归宿池、名单序与不补 / 不卖的原因");
  case kColFlow:
    return kit::tip("● 今日成交 · ○ 挂单, 买红卖绿; 悬停看逐笔");
  case kColFin:
    return kit::tip("R = 融资标的且融资状态正常 (两融条款缓存 ∧ 本地两融明细, 试算未出即空); 悬停看折算率 / 保证金比例");
  case kColOrder: {
    std::string s;
    for (const auto [side, k] : kOrderBtns)
      s += strf("%s%s%s %s", s.empty() ? "" : " · ", live::side_name(side), size_text(live::kNotionals[k]).c_str(), slip_text(f.slips[side][k]).c_str());
    return kit::tip("滑点 p = 万分之一, 正 = 成本; 按钮填充 绿 < %.0fp ≤ 黄 < %.0fp ≤ 红, 解锁后点了直接下单 (手动买入的进未分配)\n持仓按占比加权 %s", kSlipOk, kSlipHi, s.c_str());
  }
  case kColDayPct:
  case kColDay:
    return kit::tip("当日盈亏: 按成交价自算 (毛, 不扣费); 与持仓的今买 / 今卖对不上即空; 未持有的当日%% = 现价 / 昨收 − 1\n"
                    "合计行的当日%% = 当日盈亏 / 昨净资产 (现金 + 总市值 − 负债 − 当日盈亏, 信用账户未读即无)");
  case kColPnlPct:
    return kit::tip("持仓盈亏%%: 券商口径, 随现价平移; 悬停看金额");
  case kColPosPct:
  case kColMv:
    return kit::tip("仓位占比 · 总市值; 字色按仓位相对最重的一只, 越轻越灰淡");
  case kColTgt:
    return kit::tip("账户目标市值 (各因子目标 + 未分配) 与现市值之差; 红 = 单票封顶");
  case kColOwn:
    return kit::tip("持有 / 要持有它的因子: 色点 + 池内排名前 x%% (青 = 进线内, 灰 = 跌出出线), ▲▼ = 本次加减; 空心圈 + 金额 = 未分配 (调仓不动); 锁仓 = 锁仓");
  case kColBars:
    return kit::tip("上 = 融资部分, 下 = 可卖部分 (占市值); 悬停看金额");
  case kColSell:
    return kit::tip("调仓先卖的拖卖出\n只停在能成单的档: 够起买股数、够最小单元, 整手或连同零股 (零股只能一次卖完), 末档全卖 (按比例卖的卖满不管最小单元)\n"
                    "卖 = 按比例: 卖出总 bar 按同一比例分到范围内各只的所选部分, 可再逐只调, 总 bar 随之变\n"
                    "卖 = 按目标: 卖出由试算自定, 滑杆只显示\n"
                    "橙 = 本只有融资负债: 担保品卖出的回款先还本只负债 (券商自动), 余下才进现金, 卖后剩下的转为非融资");
  case kColAmt:
    return kit::tip("调仓金额: 买 / 卖 [万], 买红卖绿, 0 占位; 卖 = 拖到的股数 × 现价\n悬停看成本拆分与原因");
  default:
    return;
  }
}

// 卖出滑杆 (配置里的股数, 拖动即 snap 到能成单的); 本只有融资负债且在卖即标橙 (卖出回款先还它); 悬停看股数
void sell_slider(app::LiveHub &hub, const live::rebal::Hold &h, bool priv) {
  const live::rebal::Cfg &cfg = hub.in().cfg;
  int64_t n = live::rebal::selling(h, cfg);
  const bool owed = h.debt > 0 && n > 0;
  if (owed) {
    ImGui::PushStyleColor(ImGuiCol_SliderGrab, kHot);
    ImGui::PushStyleColor(ImGuiCol_SliderGrabActive, kHot);
  }
  const bool by_bar = cfg.how == live::rebal::How::Bar;
  ImGui::BeginDisabled(cfg.how == live::rebal::How::Target || cfg.lock.contains(h.code) || live::rebal::snap(h, cfg.unit, static_cast<double>(h.avail), false, by_bar) == 0 ||
                       hub.busy());
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 4);
  const int64_t lo = 0, hi = h.avail;
  if (ImGui::SliderScalar("##sell", ImGuiDataType_S64, &n, &lo, &hi, ""))
    hub.edit_cfg([&, m = live::rebal::snap(h, cfg.unit, static_cast<double>(n), false, by_bar)](live::rebal::Cfg &c) {
      if (m > 0)
        c.sells[h.code] = m;
      else
        c.sells.erase(h.code);
    });
  ImGui::EndDisabled();
  if (owed)
    ImGui::PopStyleColor(2);
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
    const auto w = [&](int64_t q) { return priv ? std::string(app::kMask) : live::app::wan(static_cast<double>(q) * h.price); };
    kit::Card c{.title = "卖 " + w(n)};
    c.row("可卖", w(h.avail)).row("持仓", w(h.bal)).row("其中非融资", w(h.own));
    if (h.debt > 0)
      c.row("融资负债", priv ? app::kMask : live::app::wan(h.debt)).note("担保品卖出的回款先还它 (券商自动), 余下才进现金; 卖后剩下的转为非融资");
    if (!h.stay.empty())
      c.note("不卖: " + h.stay);
    if (cfg.lock.contains(h.code))
      c.note("锁仓: 不卖");
    c.show();
  }
}

// 一行的调仓: 金额 (买 / 卖)、成本、悬停说明; 持仓行带卖 (h, 拖到 n 股), 要买的带一腿 (t)
struct Amount {
  double buy = 0, sell = 0;
};
struct RowPlan {
  Amount amount;
  double slip = 0, fee = 0;
  bool pending = false, failed = false; // 拖了卖出而试算还没回算 / 有单不成或不可买
  bool owed = false;                    // 卖的这只有融资负债 (回款先还它; 卖额标橙)
  std::string tip;
};
RowPlan row_plan(const live::rebal::Hold *h, int64_t n, const live::rebal::Target *t, bool priv) {
  RowPlan p;
  const auto line = [&](const std::string &s) { p.tip += (p.tip.empty() ? "" : "\n") + s; };
  const auto take = [&](const live::rebal::Order &o) { p.slip += o.slip, p.fee += o.fee; };
  std::vector<std::string> fails;
  if (t) {
    if (!t->why.empty())
      fails.push_back("不可买: " + t->why);
    else if (!t->skip.empty())
      line("不补: " + t->skip);
    if (t->leg.order) {
      p.amount.buy += t->leg.order->amount;
      take(*t->leg.order);
    } else if (!t->leg.skip.empty())
      fails.push_back(strf("买 %s 不成单: %s", priv ? app::kMask : live::app::wan(t->leg.want).c_str(), t->leg.skip.c_str()));
  }
  if (h && !h->stay.empty())
    line("不卖: " + h->stay);
  if (h && n) {
    p.amount.sell = static_cast<double>(n) * h->price;
    p.owed = h->debt > 0;
    if (n != std::min(h->sell, h->avail))
      p.pending = true;
    else if (const std::optional<live::rebal::Order> &o = h->leg.order) {
      take(*o);
      if (p.owed)
        line(strf("卖出回款先还本只融资负债 (券商自动): 预计还 %s / 负债 %s, 余下进现金", priv ? app::kMask : live::app::wan(o->fin).c_str(), priv ? app::kMask : live::app::wan(h->debt).c_str()));
    } else
      fails.push_back(strf("卖 %s 不成单: %s", priv ? app::kMask : live::app::wan(h->leg.want).c_str(), h->leg.skip.c_str()));
  }
  if (p.slip || p.fee)
    line(strf("成本 %.0f 元: 滑点 %.0f · 费 %.0f", p.slip + p.fee, p.slip, p.fee));
  for (const std::string &s : fails)
    line(s);
  p.failed = !fails.empty();
  return p;
}
// 金额格: 买/卖 W, 买红卖绿 (owed = 卖的这只有融资负债: 卖额橙), 0 占位不着色; 拖了还没回算 …, 有单不成 ✗; 悬停出说明; 计入合计
void amount_cell(const RowPlan &p, bool priv, Amount *sum) {
  if (sum)
    sum->buy += p.amount.buy, sum->sell += p.amount.sell;
  bool hover = false;
  if (p.amount.buy || p.amount.sell) {
    if (priv)
      masked_num(), hover = ImGui::IsItemHovered();
    else {
      const auto num = [](double v, const ImVec4 &c) { return v ? Seg{c, strf("%.1f", v / 1e4)} : Seg{gray(), "0"}; };
      hover = right_segs(std::array{num(p.amount.buy, side_col(live::kBuy)), Seg{gray(), "/"}, num(p.amount.sell, p.owed ? kHot : side_col(live::kSell)),
                                    Seg{gray(), p.pending ? "W…" : p.failed ? "W✗"
                                                                            : "W"}});
    }
  } else if (p.failed || !p.tip.empty()) {
    hover = right(gray(), p.failed ? "✗" : "·");
  }
  if (hover && !p.tip.empty())
    kit::tip("%s", p.tip.c_str());
}

// 归属格: 持有 / 要持有它的各因子 (色点 + 排名 + ▲▼) 与未分配 (空心圈 + 金额); 锁仓的只写「锁仓」; 只说金额, 不说股数
void own_cell(const app::LiveHub &hub, const View &v, const std::string &code) {
  if (hub.in().cfg.lock.contains(code))
    return text_col(kHot, "锁仓");
  bool first = true;
  const auto gap = [&] {
    if (!first)
      ImGui::SameLine(0, ImGui::GetFontSize() * 0.4f);
    first = false;
  };
  for (size_t k = 0; k < v.fs.size(); ++k) {
    const int64_t th = at(v.fs[k].factor->theo, code), tg = at(*v.tgt[k], code);
    if (!th && !tg)
      continue;
    gap();
    ImGui::BeginGroup();
    dot(factor_col(k));
    ImGui::SameLine(0, 0);
    const std::optional<float> p = hub.pct(v.fs[k], code);
    const live::app::Fund::Band b = p ? v.fs[k].factor->band(static_cast<uint16_t>(std::lround(*p * factor::stat::kRankMax))) : live::app::Fund::kOut;
    text_col(b == live::app::Fund::kIn ? kAcc : b == live::app::Fund::kOut ? gray()
                                                                           : text(),
             p ? strf("%.0f", std::max(1.0f, (1 - *p) * 100)) : std::string("—"));
    if (tg != th) {
      ImGui::SameLine(0, 0);
      text_col(side_col(tg > th ? live::kBuy : live::kSell), tg > th ? "▲" : "▼");
    }
    ImGui::EndGroup();
    if (ImGui::IsItemHovered())
      kit::Card{.title = v.fs[k].strat->name + " › " + hub.info(*v.fs[k].factor).name}
          .row("市值", tg != th ? money(hub, static_cast<double>(th) * v.price(code, hub)) + " → " + money(hub, static_cast<double>(tg) * v.price(code, hub))
                                : money(hub, static_cast<double>(th) * v.price(code, hub)))
          .row("排名", rank_text(p))
          .show();
  }
  if (const int64_t fr = v.free_at(code); fr > 0) {
    gap();
    ImGui::BeginGroup();
    const float h = ImGui::GetTextLineHeight();
    const ImVec2 p = ImGui::GetCursorScreenPos();
    ImGui::Dummy(ImVec2(h * 0.6f, h));
    ImGui::GetWindowDrawList()->AddCircle(ImVec2(p.x + h * 0.25f, p.y + h * 0.5f), h * 0.2f, ImGui::GetColorU32(gray()), 0, 1.2f);
    ImGui::SameLine(0, 0);
    text_col(gray(), money(hub, static_cast<double>(fr) * v.price(code, hub)));
    ImGui::EndGroup();
    if (ImGui::IsItemHovered()) {
      kit::Card{.title = "未分配 " + money(hub, static_cast<double>(fr) * v.price(code, hub)) + " · 调仓不动"}
          .note(v.home(code).empty() ? "不在任何池" : "池持有里没被本池因子认领的 (仍算池资金)")
          .show();
    }
  }
}

// 融资 / 可卖两根细条 (占市值); 悬停看金额与占比
void bars_cell(const app::LiveHub &hub, const std::optional<double> &margin, const std::optional<double> &sellable, double mv) {
  if (mv <= 0)
    return;
  const float h = ImGui::GetTextLineHeight(), w = ImGui::GetFontSize() * 2.5f;
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::Dummy(ImVec2(w, h));
  ImDrawList *dl = ImGui::GetWindowDrawList();
  const auto bar = [&](float y, double v, const ImVec4 &c) {
    const float f = static_cast<float>(std::clamp(v / mv, 0.0, 1.0));
    dl->AddRectFilled(ImVec2(p.x, y), ImVec2(p.x + w, y + h * 0.22f), ImGui::GetColorU32(ImGuiCol_FrameBg));
    dl->AddRectFilled(ImVec2(p.x, y), ImVec2(p.x + w * f, y + h * 0.22f), ImGui::GetColorU32(c));
  };
  bar(p.y + h * 0.2f, margin.value_or(0), kHot);
  bar(p.y + h * 0.58f, sellable.value_or(0), kAcc);
  if (ImGui::IsItemHovered())
    kit::Card{}.row("融资", money(hub, margin.value_or(0)) + " · " + pc(margin.value_or(0) / mv)).row("可卖", money(hub, sellable.value_or(0)) + " · " + pc(sellable.value_or(0) / mv)).show();
}

void table(const state::SharedData &data, app::LiveHub &hub, const beta::app::RiskHub &risk, TabBoardState &st, const View &v, const live::board::Frame &f, bool can) {
  const live::Snapshot &s = *hub.board().snap;
  const Flows flows = flows_of(s);
  const auto &plan = hub.plan().plan;
  const app::Focus &fo = hub.in().focus;
  const bool priv = hub.priv();
  Holds holds;
  std::map<std::string, const live::rebal::Target *> tgts;
  Caps caps;
  for (const live::board::Row &r : f.rows)
    add_cap(caps, data, r.code);
  if (plan) {
    for (const live::rebal::Hold &h : plan->holds)
      holds.emplace(h.code, &h);
    for (const live::rebal::Target &t : plan->targets) {
      tgts.emplace(t.code, &t);
      add_cap(caps, data, t.code);
    }
  }
  const auto lookup = [](const auto &m, const std::string &c) { const auto i = m.find(c); return i == m.end() ? nullptr : i->second; };
  // 在不在选中的里: 账户 = 全部; 一只 = 只它 (不滤, 只亮); 未分配 = 其中的; 池 = 池持有 + 其内因子要持有的; 策略 / 因子 = 其内因子持有 / 要持有的
  const bool sub = fo.kind != K::Account && fo.kind != K::Stock;
  const auto in_focus = [&](const std::string &code) {
    if (fo.kind == K::Free || (fo.kind == K::Pool && at(v.free_in(fo.id), code) > 0))
      return at(v.free_in(fo.id), code) > 0;
    if (fo.kind == K::Lock)
      return hub.in().cfg.lock.contains(code);
    for (size_t k = 0; k < v.fs.size(); ++k)
      if (app::in_scope(fo, U::Rebal, v.fs[k]) && (at(v.fs[k].factor->theo, code) > 0 || at(*v.tgt[k], code) > 0))
        return true;
    return false;
  };
  // 表上一行: 名单 · 只看选中的
  ImGui::SetNextItemWidth(ImGui::GetFontSize() * 8);
  const app::Inputs::List &list = hub.in().list;
  if (ImGui::BeginCombo("名单", list.name.empty() ? "(无)" : list.name.c_str())) {
    if (ImGui::Selectable("(无)", list.name.empty()))
      hub.set_list("");
    for (const std::string &n : hub.lists())
      if (ImGui::Selectable(n.c_str(), n == list.name))
        hub.set_list(n);
    ImGui::EndCombo();
  }
  if (ImGui::IsItemHovered())
    kit::tip("名单只供看与手动下单, 不进归属: 未持有的接在表末 (按名单序); 买了进未分配\noutput/config/live/lists/<名>.csv, 每行首列一个 6 位代码, 行序即排名; 新在前, 选中即重读");
  if (!list.err.empty()) {
    ImGui::SameLine();
    text_col(kRed, "✗ " + list.err);
  }
  if (sub) {
    ImGui::SameLine(0, ImGui::GetFontSize());
    ImGui::TextDisabled("选中");
    ImGui::SameLine();
    text_col(kAcc, focus_name(hub, st));
    ImGui::SameLine();
    ImGui::Checkbox("只看选中的", &st.only);
  }
  std::vector<const char *> heads(std::begin(kHeads), std::end(kHeads));
  if (!kit::begin_fit("##pos", heads, kFlags | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate, st.pos_fit))
    return;
  for (int c = 0; c < kColCount; ++c)
    ImGui::TableSetupColumn(kHeads[c], col_flags(c));
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  for (int c = 0; c < kColCount; ++c) {
    ImGui::TableSetColumnIndex(c);
    if (c != kColOrder) {
      kit::head_cell({kit::fit_name(kHeads[c], st.pos_fit.wrap).c_str()});
      if (ImGui::IsItemHovered())
        head_tip(c, f);
      continue;
    }
    // 表头只铺底与悬停, 列名与解锁框另画在上面 (TableHeader 之后不能 SameLine)
    const ImVec2 at0 = ImGui::GetCursorScreenPos();
    ImGui::TableHeader("##order");
    if (ImGui::IsItemHovered())
      head_tip(c, f);
    ImGui::SetCursorScreenPos(at0);
    ImGui::TextUnformatted(kHeads[c]);
    ImGui::SameLine();
    ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0, 0));
    ImGui::Checkbox("解锁", &st.armed);
    ImGui::PopStyleVar();
    ImGuiTableColumn &col = ImGui::GetCurrentTable()->Columns[c];
    col.ContentMaxXHeadersIdeal = std::max(col.ContentMaxXHeadersIdeal, ImGui::GetItemRectMax().x);
    if (ImGui::IsItemHovered())
      kit::tip("勾上才下得了单");
  }
  double top = 0;
  for (const live::board::Row &r : f.rows)
    top = std::max(top, r.position_pct.value_or(0));
  int held = 0, fin = 0;
  double pos_pct = 0, margin = 0, sellable = 0, tgt_sum = 0;
  Amount amount;
  // 一行的公共格: 代码 (点 = 选中这只) · 名称 (悬停 = 总市值 / 归宿池 / 名单序 / 原因) · 状态 · 融 · 目标 · 归属 · 金额
  const auto code_cell = [&](const std::string &code) {
    ImGui::TableSetColumnIndex(kColCode);
    const ImVec2 p = ImGui::GetCursorScreenPos();
    if (ImGui::Selectable("##row", st.sel == code, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      st.sel = code;
    if (st.sel == code)
      kit::accent();
    ImGui::SetCursorScreenPos(p);
    if (ImGui::TextLink(priv ? app::kMask : code.c_str()))
      focus(hub, st, K::Stock, code);
    const bool fade = sub && !in_focus(code);
    if (fade || (fo.kind == K::Stock && fo.id == code))
      ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg1, ImGui::GetColorU32(fade ? ImVec4(0, 0, 0, 0.35f) : ImVec4(kAcc.x, kAcc.y, kAcc.z, 0.18f)));
  };
  // 名前的风控标志按持有它的池的标定 (首个持有它的池; 无 = 全市场)
  const auto pool_of = [&](const std::string &code) -> std::string_view {
    for (const live::app::Fund::Pool &p : hub.fund().pools)
      if (p.held.contains(code))
        return p.name;
    return features::store::kAllPoolName;
  };
  const auto name_cell = [&](const ImVec4 &c, const std::string &code, const std::string &name, const RowPlan &rp) {
    ImGui::TableSetColumnIndex(kColName);
    const bool on_mark = beta::gui::risk_mark(risk.find(pool_of(code), code));
    if (priv)
      return masked();
    text_col(c, name);
    if (on_mark || !ImGui::IsItemHovered())
      return;
    kit::Card card{.title = name};
    if (const auto i = caps.find(code); i != caps.end())
      card.row("总市值", strf("%.0f 亿", i->second));
    std::string owner; // 持有它的池 (黏性) + 池外未分配
    for (const live::app::Fund::Pool &p : hub.fund().pools)
      if (p.held.contains(code))
        owner += (owner.empty() ? "" : " · ") + pool_name(st, p.name);
    if (at(v.free_in(""), code) > 0)
      owner += owner.empty() ? "池外" : " · 池外";
    if (!owner.empty())
      card.row("所属", owner);
    if (const auto i = std::ranges::find(list.codes, code); i != list.codes.end())
      card.row("名单", strf("%s #%td", list.name.c_str(), i - list.codes.begin() + 1));
    if (!rp.tip.empty())
      card.note(rp.tip);
    card.show();
  };
  const auto fin_cell = [&](bool financeable, const std::optional<double> &rate, const std::optional<double> &ratio) {
    ImGui::TableSetColumnIndex(kColFin);
    if (!financeable)
      return;
    text_col(kHot, "R");
    if (ImGui::IsItemHovered())
      kit::Card{}.row("折算率", rate ? strf("%.2f", *rate) : "—").row("保证金比例", ratio ? strf("%.2f", *ratio) : "—").show();
  };
  const auto tgt_cell = [&](const std::string &code, int64_t bal, double mv) {
    ImGui::TableSetColumnIndex(kColTgt);
    const int64_t w = want_of(v, code, bal);
    const double tv = static_cast<double>(w) * v.price(code, hub), d = tv - mv;
    tgt_sum += tv;
    if (!w && !bal)
      return;
    if (priv)
      return masked_num();
    const bool capped = plan && plan->capped.contains(code);
    if (std::abs(d) >= 100)
      right_segs(std::array{Seg{capped ? kRed : text(), live::app::wan(tv)}, Seg{kit::tint(d, 0), " " + live::app::wan(d, true)}});
    else
      right(capped ? kRed : text(), live::app::wan(tv));
    if (ImGui::IsItemHovered()) {
      kit::Card c{.title = "账户目标 " + live::app::wan(tv)};
      c.row("现", live::app::wan(mv));
      if (capped)
        c.note(strf("单票封顶 (%s 总资产)", pc(hub.in().cfg.cap).c_str()));
      c.show();
    }
  };
  const auto pnl_cell = [&](int c, const std::optional<double> &pct, const std::optional<double> &amount_v, const char *what) {
    ImGui::TableSetColumnIndex(c);
    if (!pct)
      return;
    if (priv)
      return masked_num();
    if (right(kit::tint(*pct, 0), strf("%+.2f", *pct)) && amount_v)
      kit::tip("%s %s", what, live::app::wan(*amount_v, true).c_str());
  };
  for (const live::board::Row *p : sorted(f, v, hub, s)) {
    const live::board::Row &r = *p;
    if (sub && st.only && !in_focus(r.code))
      continue;
    ImGui::TableNextRow();
    ImGui::PushID(r.code.c_str());
    held += !r.closed;
    pos_pct += r.position_pct.value_or(0);
    margin += r.margin_value.value_or(0);
    sellable += r.sellable_value.value_or(0);
    const double mv = r.market_value.value_or(0);
    const live::rebal::Hold *h = lookup(holds, r.code);
    const live::rebal::Target *t = lookup(tgts, r.code);
    const RowPlan rp = row_plan(h, h ? live::rebal::selling(*h, hub.in().cfg) : 0, t, priv);
    const live::Position *ps = s.positions.find(r.code);
    const int64_t bal = ps ? ps->balance : 0;

    code_cell(r.code);
    if (!r.closed) {
      ImGui::TableSetColumnIndex(kColLock);
      lock_btn(hub, r.code);
    }
    const ImVec4 wc = weight_col(r.position_pct, top);
    name_cell(r.closed ? gray() : want_of(v, r.code, bal) > 0 ? kAcc
                                                              : text(),
              r.code, r.name, rp);
    ImGui::TableSetColumnIndex(kColPosPct);
    if (r.position_pct)
      right(wc, strf("%.2f", *r.position_pct));
    ImGui::TableSetColumnIndex(kColFlow);
    flow_cell(flows, r.code, priv);
    if (h) {
      fin_cell(h->financeable, h->rate, h->ratio);
      fin += h->financeable;
    }
    ImGui::TableSetColumnIndex(kColOrder);
    order_cell(hub, st, r, can);
    pnl_cell(kColDayPct, r.day_pnl_pct, std::nullopt, "");
    ImGui::TableSetColumnIndex(kColDay);
    if (r.day_pnl && priv)
      masked_num();
    else if (r.day_pnl)
      right(kit::tint(*r.day_pnl, 0), live::app::wan(*r.day_pnl, true));
    pnl_cell(kColPnlPct, r.pnl_pct, r.pnl, "盈亏");
    ImGui::TableSetColumnIndex(kColMv);
    if (r.market_value && priv)
      masked_num();
    else if (r.market_value)
      right(wc, live::app::wan(mv));
    tgt_cell(r.code, bal, mv);
    ImGui::TableSetColumnIndex(kColOwn);
    own_cell(hub, v, r.code);
    ImGui::TableSetColumnIndex(kColBars);
    bars_cell(hub, r.margin_value, r.sellable_value, mv);
    if (h) {
      ImGui::TableSetColumnIndex(kColSell);
      sell_slider(hub, *h, priv);
    }
    ImGui::TableSetColumnIndex(kColAmt);
    amount_cell(rp, priv, &amount);
    ImGui::PopID();
  }
  // 表末: 账户目标里未持有的 (要买的), 再接名单里未持有的 (按名单序); 有行情的 (可买的) 照持仓出买入按钮与当日涨跌
  std::set<std::string> shown;
  for (const live::board::Row &r : f.rows)
    shown.insert(r.code);
  std::vector<std::string> tail;
  if (plan)
    for (const live::rebal::Target &t : plan->targets)
      if (!shown.contains(t.code) && shown.insert(t.code).second)
        tail.push_back(t.code);
  for (const std::string &c : list.codes)
    if (shown.insert(c).second)
      tail.push_back(c);
  const std::shared_ptr<const live::Quotes> &quotes = hub.board().quotes;
  assert(quotes && "帧出了即有行情");
  for (const std::string &code : tail) {
    if (sub && st.only && !in_focus(code))
      continue;
    ImGui::TableNextRow();
    ImGui::PushID(code.c_str());
    const live::rebal::Target *t = lookup(tgts, code);
    const RowPlan rp = row_plan(nullptr, 0, t, priv);
    const std::string name = hub.name_of(code, t ? t->name : code);
    code_cell(code);
    name_cell(rp.amount.buy ? kAcc : gray(), code, name, rp);
    ImGui::TableSetColumnIndex(kColFlow);
    flow_cell(flows, code, priv);
    const live::Term *term = hub.in().terms.merged ? hub.in().terms.merged->find(code) : nullptr;
    if (term)
      fin_cell(term->financeable && live::rebal::why(term).empty(), term->rate, term->ratio);
    if (const auto q = quotes->find(code); q != quotes->end() && live::rebal::why(term).empty()) {
      const live::board::Row r = live::board::quoted(code, name, q->second);
      ImGui::TableSetColumnIndex(kColOrder);
      order_cell(hub, st, r, can);
      pnl_cell(kColDayPct, r.day_pnl_pct, std::nullopt, "");
    }
    tgt_cell(code, 0, 0);
    ImGui::TableSetColumnIndex(kColOwn);
    own_cell(hub, v, code);
    ImGui::TableSetColumnIndex(kColAmt);
    amount_cell(rp, priv, &amount);
    ImGui::PopID();
  }
  ImGui::TableNextRow();
  ImGui::TableSetColumnIndex(kColCode);
  ImGui::TextUnformatted("合计");
  ImGui::Text("%d 只", held);
  ImGui::TableSetColumnIndex(kColPosPct);
  right(strf("%.2f", pos_pct));
  ImGui::TableSetColumnIndex(kColFlow);
  if (priv)
    masked();
  else {
    ImGui::Text("●%zu", s.fills.rows.size());
    ImGui::Text("○%zu", s.pendings.list.size());
  }
  ImGui::TableSetColumnIndex(kColFin);
  if (plan)
    text_col(kHot, std::to_string(fin));
  if (f.synced) {
    ImGui::TableSetColumnIndex(kColDayPct);
    const double ret = f.day_pnl / (s.account.cash + f.market_value - s.account.debt - f.day_pnl) * 100;
    right(kit::tint(ret, 0), strf("%+.2f", ret));
  }
  ImGui::TableSetColumnIndex(kColDay);
  if (f.synced)
    right(kit::tint(f.day_pnl, 0), priv ? std::string(app::kMask) : live::app::wan(f.day_pnl, true));
  else if (priv)
    masked_num();
  else {
    text_col(kRed, "不全");
    if (ImGui::IsItemHovered())
      kit::tip("成交与持仓今买 / 今卖对不上, 当日盈亏不全 (点刷新)");
  }
  ImGui::TableSetColumnIndex(kColPnlPct);
  if (priv)
    masked_num();
  else
    right(kit::tint(f.pnl, 0), live::app::wan(f.pnl, true));
  ImGui::TableSetColumnIndex(kColMv);
  if (priv)
    masked_num();
  else
    right(live::app::wan(f.market_value));
  ImGui::TableSetColumnIndex(kColTgt);
  if (priv)
    masked_num();
  else
    right(live::app::wan(tgt_sum));
  ImGui::TableSetColumnIndex(kColBars);
  bars_cell(hub, margin, sellable, f.market_value);
  ImGui::TableSetColumnIndex(kColAmt);
  RowPlan total;
  total.amount = amount;
  if (plan && plan->cost)
    total.tip = strf("成本 %.0f 元", plan->cost);
  amount_cell(total, priv, nullptr);
  end_fit(heads, st.pos_fit);
}

// 事务日志: 落盘文件 + 留给页面的尾巴, 跟到底
void journal(app::LiveHub &hub, bool priv) {
  const auto &t = hub.task();
  if (!t)
    return;
  if (!kit::fold("事务日志"))
    return;
  ImGui::TextDisabled("%s", t->file.c_str());
  begin_panel("##log", kit::Tone::Mid, ImVec2(0, ImGui::GetTextLineHeightWithSpacing() * 12));
  for (const app::LogLine &l : t->log)
    if (priv)
      ImGui::TextDisabled("%8.2f %s %s", l.t, l.kind.c_str(), app::kMask);
    else
      ImGui::Text("%8.2f %s %s", l.t, l.kind.c_str(), l.text.c_str());
  if (ImGui::GetScrollY() >= ImGui::GetScrollMaxY())
    ImGui::SetScrollHereY(1.0f);
  kit::end_panel();
}

// 右栏: 选中行 (持仓或表末) 的行情图
void chart(state::SharedData &data, market::app::MarketHub &quote, TabBoardState &st, bool priv) {
  if (!data.task_state.data.asset_info_ready)
    return ImGui::TextDisabled("行情图要本地资产库就绪 (见 Data)");
  const std::vector<std::string> &codes = data.asset_info.codes;
  const std::optional<uint32_t> id = st.sel.empty() ? std::nullopt : id_of(data, st.sel);
  market::gui::want(quote, st.stock, id ? *id : market::quote::Ref::kNone);
  std::string title;
  if (const uint32_t k = st.stock.shown; k != market::quote::Ref::kNone) {
    assert(k < codes.size());
    const data::asset::StockInfo *info = k < data.asset_info.stocks.size() ? data.asset_info.find(k) : nullptr;
    title = priv ? app::kMask : (info && !info->name.empty() ? info->name : std::string("-")) + "  " + codes[k];
  }
  market::gui::render_stock_panel(quote, st.stock, title, priv ? nullptr : &data.asset_info);
}

} // namespace live::gui::detail
