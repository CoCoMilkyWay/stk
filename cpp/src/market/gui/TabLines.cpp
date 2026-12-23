// Market 行情页 Lines: 头 / 布局 / 三级缓存 — 主图 / 区间条 = lines/Plot.cpp, 右图例 = lines/Sheet.cpp
#include "market/gui/TabLines.hpp"
#include "lib/disk/Json.hpp"

#include "imgui.h"
#include "lib/kit/task/Task.hpp"     // status_color
#include "lib/kit/widget/Widget.hpp" // 面板
#include "market/gui/lines/Common.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace market::gui {

using namespace detail;

namespace {

// ---- 头: [folio: 组合 / 成本] [log] Recompute / Cancel / 状态 / Clear (选择与图回默认) / 页说明 + [folio: 失效 / 失败条目原因].
//      返回 1 = Recompute, -1 = Cancel, 0 = 无.
//      组合只算各条目的缓冲多头 (缓冲本 m × n, 与因子表 / 实盘调仓名单同一本; 择时口径只在 peak 的调仓时刻开仓), 理想线不扣成本; 无组合时只少因子 / 策略两组; 组合增删因子自动只算新的 (Recompute 才弃缓存).
//      清空 = 选中 / 展开 / 区间 / 对数 / 切过的权重 全部回默认.
//      成本 (有冲击): 冲击 = 成本模型在设置页「成本金额段」的冲击 (篮子 / 个股账不付冲击). 每个开仓行开 1/h̄ 净值一批 (h̄ = 平均持有行数, 全日平均满仓),
//      换手按 Δw: 上一批平仓与本批建仓同一价格点时只交接差额 (留仓偏离目标权超过偏离带才调); 新进成交不了不建仓, 续持者封板照持也加不了仓, 平仓成交不了的顺延.
//      冲击 = 增仓 / 平仓量 × 该段的买 / 卖冲击 (按「盘口冲击封顶」封顶, 模型输入缺按封顶); 篮子可成交线同一账核 (持仓权, 买不进的成员剔除后按权归一) ----
int head(const LinesCtx &c, alpha::app::PortfolioService &service, const alpha::app::PortfolioState &pf, const alpha::app::PortfolioResult &res, const std::string &msg) {
  const PageDef &pd = c.pd;
  const rule::Fee &fee = c.fee;
  TabLinesState &ui = c.ui;
  int action = 0;
  size_t n_bad = 0;
  if (pd.folio()) {
    ImGui::TextColored(kit::theme::kAcc, "组合");
    ImGui::SameLine();
    if (pf.name.empty()) {
      ImGui::TextDisabled("无");
      if (ImGui::IsItemHovered())
        kit::tip("在 Alpha → Factors 页新建 / 选组合");
    } else {
      for (const alpha::portfolios::PortfolioItem &it : pf.items)
        n_bad += !it.missing.empty();
      ImGui::Text("%s  %zu 因子 (算成 %d", pf.name.c_str(), pf.entries.size(), c.d.n_ready);
      ImGui::SameLine(0, 0);
      if (c.d.n_err > 0) {
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), ", 失败 %d", c.d.n_err);
        ImGui::SameLine(0, 0);
      }
      if (n_bad > 0) {
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), ", 失效 %zu", n_bad);
        ImGui::SameLine(0, 0);
      }
      ImGui::Text(")");
    }
    ImGui::SameLine();
    ImGui::TextDisabled("·");
    ImGui::SameLine();
    ImGui::TextDisabled("有冲击");
    if (ImGui::IsItemHovered())
      kit::tip("净线扣成本 (设置页)\n"
               "• 佣金 %.1f bp, 印花税 %.1f bp",
               (fee.commission + fee.transfer) * 1e4, fee.stamp * 1e4);
    ImGui::SameLine();
  }
  if (pd.log()) {
    if (kit::toggle_btn("对数", ui.log_y))
      ui.log_y = !ui.log_y;
    ImGui::SameLine();
  }
  const bool busy = service.busy();
  ImGui::BeginDisabled(busy);
  if (ImGui::SmallButton("重算"))
    action = 1;
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    kit::tip("弃缓存全部重算 (特征库重算过后用)");
  ImGui::SameLine();
  ImGui::BeginDisabled(!busy);
  if (kit::tone("停止", kit::theme::kBad, ImVec2(0, 0), true))
    action = -1;
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (busy) { // 第几个作业 (因子 / 篮子) 接在阶段前
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Busy), "[%d/%d]", service.jobs_done.load(std::memory_order_relaxed) + 1,
                       service.jobs_total.load(std::memory_order_relaxed));
    ImGui::SameLine(0, 4);
  }
  kit::text_progress(service);
  if (!msg.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "· %s", msg.c_str());
  }
  ImGui::SameLine();
  if (ImGui::SmallButton("清空")) {
    ui.pick = LinesPick{.of = pf.name};
    ui.pick.save();
    for (int p = 0; p < kPages; ++p)
      ui.range[p] = default_lines_range(p, c.d.dates());
    ui.log_y = false;
    ui.flip.clear();
  }
  ImGui::SameLine();
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    kit::tip("%s", pd.tip);
  if (!pd.folio() || (!c.d.n_err && !n_bad))
    return action;
  for (const alpha::portfolios::PortfolioItem &it : pf.items) {
    const auto f = res.factors.find(it.e.key());
    const std::string &why = !it.missing.empty() ? it.missing : f != res.factors.end() ? f->second->error
                                                                                       : it.missing;
    if (!why.empty())
      ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "  %s  %s", alpha::app::entry_label(it.e, it.name_cn).c_str(), why.c_str());
  }
  return action;
}

// 首帧: 读选中文件 (读回的行回默认显隐) + 两份列表 (有自选 → 各页右表先停在自选; 外盘自选只收品种表有的, 去重; 有外盘自选 → 外盘组先停在它, 否则停在首个类型)
void load(TabLinesState &ui) {
  ui.pick.load();
  for (const auto &[id, ref] : ui.pick.rows[kPickMany])
    reveal(ui, id);
  for (LinesList *l : {&ui.watch, &ui.foreign_watch})
    l->load();
  if (!ui.watch.v.empty())
    for (int p = 0; p < kPages; ++p)
      if (kPageDefs[p].has(kGroupWatch))
        ui.cat[p] = kGroupWatch;
  std::vector<std::string> o;
  for (const std::string &c : ui.foreign_watch.v)
    if (row_ref(c).is(quote::kForeign) && std::ranges::find(o, c) == o.end())
      o.push_back(c);
  ui.foreign_watch.v = std::move(o);
  ui.fcat = ui.foreign_watch.v.empty() ? 1 : 0;
}

} // namespace

NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(PickFile, portfolio, nav)

void LinesPick::load() {
  PickFile f;
  if (!disk::load_json(disk::MarketUiFile, f))
    return;
  saved = f;
  of = f.portfolio;
  for (const std::string &id : f.nav)
    rows[kPickMany].emplace(id, row_ref(id));
}
void LinesPick::save() const {
  PickFile f{.portfolio = of};
  for (const auto &[id, ref] : rows[kPickMany])
    f.nav.push_back(id);
  disk::save_json(disk::MarketUiFile, f, saved);
}

void LinesList::load() {
  if (ListFile f{{field, v}}; disk::load_json(file, f, [&](const ListFile &x) { return x.size() == 1 && x.contains(field); })) {
    v = f.at(field);
    saved = std::move(f);
  }
}
void LinesList::save() const { disk::save_json(file, ListFile{{field, v}}, saved); }
void LinesList::flip(const std::string &k) {
  assert(!k.empty());
  if (const auto it = std::ranges::find(v, k); it != v.end())
    v.erase(it);
  else
    v.push_back(k);
  save();
}
void LinesList::move(const std::string &a, const std::string &b) {
  const auto at = [&](const std::string &k) { return static_cast<int>(std::ranges::find(v, k) - v.begin()); };
  base::apply_move(v, {at(a), at(b)});
  save();
}

const char *lines_page_name(int page) { return kPageDefs[page].name; }
PageWork lines_page_work(int page) { return kPageDefs[page].work(); }
PageWork lines_page_rest(int page) { return kPageDefs[page].rest(); }

int render_tab_lines(int page, alpha::app::PortfolioService &service, app::CtaService &cta, const alpha::app::PortfolioState &pf, TabLinesState &ui, const rule::Fee &fee,
                     app::MarketHub &mk, const data::asset::StockInfos &infos, const beta::app::RiskHub &risk) {
  assert(page >= 0 && page < kPages);
  const PageDef &pd = kPageDefs[page];
  std::string msg;
  {
    std::lock_guard<std::mutex> lock(service.mutex);
    ui.books.update(service.res_gen, [&](auto &res) { res = service.res; });
    msg = service.msg;
  }
  const auto &res = ui.books.val;
  const LinesDerived &d = ui.der.val;

  // ---- 各级缓存, 各级的键 = 它读的东西 = 入口的参数: 派生 (键含成分组: 展开行 / 选中的个股; 价格库发布 + 接得上的当日) → 当日尾 (派生 gen + 各行行情源的身份)
  //      / 滚动分位 (日轴 + 两侧账的身份 + 标的估值腿) / 末点分位 (同上 + 估值行的身份) → 视图 (区间与标的变重切, 行情变只接变动行) ----
  if (!std::exchange(ui.loaded, true))
    load(ui);
  if (ui.pick.of != pf.name) { // 换组合 → 选中清掉
    ui.pick = LinesPick{.of = pf.name};
    ui.pick.save();
  }
  const std::vector<uint32_t> stocks = ui.pick.stocks();
  for (const uint32_t id : stocks) // 选中的个股 → 全史; 有行情键的选中行 → 连分钟 (PageDef::minutes)
    mk.want({quote::kStock, id}, false);
  for (int m = 0; m < kPicks; ++m)
    if (pd.minutes(m))
      for (const auto &[id, ref] : ui.pick.rows[m])
        if (ref.ok())
          mk.want(ref, true);
  const quote::Frame &f = mk.now();
  const quote::AccountView *account = f.account.view.get();
  const std::shared_ptr<const quote::Holdings> hold = account ? account->hold : nullptr;
  const LinesDerKey dk{ui.books.key, pf.items_gen, pf.name, f.view, f.today(), fee, infos.size(), ui.pick.open, stocks, ui.watch.v,
                       ui.pick.open == row_id({quote::kAccount, 0}) ? hold : nullptr};
  ui.der.update(dk, [&](LinesDerived &dv) {
    const std::shared_ptr<const LinesAxis> was = dv.axis;
    make_lines_derived(dk, pf.items, res, infos, dv);
    if (was != dv.axis) { // 未打开的页也不持有上一批映射。保留 gen, 供 CTA 判换代。
      ui.roll.key = {};
      ui.pct.key = {};
    }
    if (!was || (was != dv.axis && was->dates != dv.dates())) // 日轴变 → 各页区间回默认
      for (int p = 0; p < kPages; ++p)
        ui.range[p] = default_lines_range(p, dv.dates());
  });
  const LinesLiveKey lk{ui.der.gen, f.stock ? f.stock->stocks : nullptr, f.stock ? f.stock->baskets : nullptr, f.account, f.foreign};
  const auto prior = ui.live.key;
  const bool live = ui.live.update(lk, [&](LinesLive &t) { make_lines_live(lk, prior, f, d, t); });
  if (const int a = d.account(); live && a >= 0)
    ui.der.val.rows[static_cast<size_t>(a)].hover = account ? account->note : std::string{};
  const std::map<std::string, quote::Ref> &one = ui.pick.rows[kPickOne];
  const int pin = one.empty() ? -1 : d.at(one.begin()->first); // VAL / MARGIN / CTA 标的
  const bool vals = pd.vals() != kSetNone;
  const ValSet set = vals ? kValSets[pd.vals()] : ValSet{};
  const bool pb_only = pd.layout == kLayoutCta;
  const LinesRollKey rk{d.axis, (vals || pb_only) && pin >= 0 ? val_leg(d.row(pin), ui.flip) : LinesLeg{}, ui.band_years,
                        pb_only ? kValBp : set.lo, pb_only ? kValBp + 1 : set.hi};
  if (vals || pb_only)
    ui.roll.update(rk, [&](LinesRolls &r) { make_lines_roll(rk, r); });
  LinesRange &rg = ui.range[page];
  settle_lines_range(rg, d.dates());
  rg.cover(static_cast<int>(d.dates().size()), lines_edge);
  if (vals) {
    const LinesPctKey pk{d.axis, d.vals, d.rows.size(), ui.band_years, rg.bar.d1, ui.flip, set.lo, set.hi};
    ui.pct.update(pk, [&](LinesPcts &p) { make_lines_pct(pk, d, p); });
  }
  LinesViewKey vk{ui.der.gen, vals ? ui.roll.gen : 0, vals ? ui.pct.gen : 0, vals ? pin : -1, rg.bar.d0, rg.bar.d1, vals ? ui.flip : WeighFlip{}, set.lo, set.hi, pd.nums()};
  if (pd.layout == kLayoutPlot)
    for (const auto &[id, ref] : ui.pick.rows[pd.pick])
      if (const int i = d.at(id); ref.ok() && i >= 0)
        vk.plot.push_back(i);
  const auto refresh = [&](LinesView &v, bool full) { make_lines_view(vk, d, ui.live.val, ui.roll.val, ui.pct.val, v, full); };
  if (!ui.view.update(vk, [&](LinesView &v) { refresh(v, true); }) && live)
    refresh(ui.view.val, false);

  const BandSrc pb = band_src(*d.axis, pb_only ? rk.leg : LinesLeg{}, kValBp, ui.roll.val);
  const OverlayAxis ax = overlay_axis_of(pd.spark(), mk, ui.overlay);
  const LinesCtx c{ui, page, pd, d, ui.view.val, ui.live.val.src, pin, pb, ax, mk, cta, infos, fee, account, risk};
  int action = 0;
  {
    kit::BarFont font; // 与日内栏首行同一号
    action = head(c, service, pf, res, msg);
  }

  // ---- 布局 (PageLayout): 左 = [日内栏 (开日内, 与主图各半)] / 主图 (NAV ↔ VAL / MARGIN) / 区间条 自上而下 | 只一张叠加图 | CTA 两图 + 区间条 + 中栏;
  //      最右 = 右图例 (各页同宽 sheet_width; CTA = 中栏与右表各半) ----
  const ImGuiStyle &st = ImGui::GetStyle();
  const ImVec2 av = ImGui::GetContentRegionAvail();
  const float lw = kit::sheet_width(av.x);
  const float left = av.x - lw - st.ItemSpacing.x;
  const float ph = av.y - kRangeH - st.ItemSpacing.y;
  const OverlayKind kind = pd.overlay();
  const float ih = kind != kOverlayNone && ui.intraday ? std::floor((ph - st.ItemSpacing.y) / 2.0f) : 0.0f;
  // 选中的有行情键的行 (篮子 / 成分 / 账户) 的行情叠加图 (日内栏 / FLOW 同一份选中, 线色 = 主图的), 贴边占满 size
  // 悬停联动 (ui.hover): 各图 (日内栏 / FLOW 图的条按行 id 对上) → 右表
  ui.hover.begin();
  const auto overlay_child = [&](const ImVec2 &size) {
    ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(0, 0));
    ImGui::BeginChild("##pf_overlay", size);
    ImGui::PopStyleVar();
    std::vector<OverlayPick> lines;
    std::vector<const std::string *> ids; // [lines] 行 id
    for (const int i : picks(ui, page, d))
      if (const LinesRow &h = d.row(i); h.ref.ok()) {
        const bool a = kind == kOverlayIntra && h.ref.is(quote::kAccount);
        lines.push_back({h.ref, ImGui::ColorConvertFloat4ToU32(row_color(d, i, kTrade)), h.tag, a && ui.trades && account ? account->trades[quote::kBinIntra] : nullptr,
                         a ? hold : nullptr});
        ids.push_back(&h.id);
      }
    const std::optional<std::string> &hot = ui.hover.hot();
    const auto at = std::ranges::find_if(ids, [&](const std::string *x) { return *x == hot; });
    const int hi = at != ids.end() ? static_cast<int>(at - ids.begin()) : -1;
    const int near = render_overlay(kind, mk, ui.overlay, lines, hi);
    if (near >= 0)
      ui.hover.plot = *ids[static_cast<size_t>(near)];
    ImGui::EndChild();
  };
  float sw = lw; // 右表宽
  switch (pd.layout) {
  case kLayoutPlot:
    ImGui::BeginGroup();
    if (ih > 0.0f)
      overlay_child(ImVec2(left, ih));
    render_lines_plot(c, ImVec2(left, ih > 0.0f ? ph - ih - st.ItemSpacing.y : ph));
    render_lines_range(c, ImVec2(left, kRangeH));
    ImGui::EndGroup();
    break;
  case kLayoutOverlay:
    overlay_child(ImVec2(left, av.y));
    break;
  case kLayoutCta: {
    const float pw = std::floor((lw - st.ItemSpacing.x) / 2.0f);
    render_lines_cta(c, ImVec2(left, av.y), ImVec2(pw, av.y));
    sw = lw - pw - st.ItemSpacing.x;
    break;
  }
  }
  ImGui::SameLine();
  kit::begin_panel("##pf_flegend", kit::Tone::Mid, ImVec2(sw, av.y));
  render_lines_sheet(c);
  kit::end_panel();
  return action;
}

} // namespace market::gui