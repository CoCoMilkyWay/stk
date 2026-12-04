// Market 行情页 Lines: 头 / 布局 / 三级缓存 — 见头文件; 主图 / 区间条 = LinesPlot.cpp, 右图例 = LinesSheet.cpp
#include "gui/task_market/ui/TabLines.hpp"
#include "disk/Disk.hpp"

#include "gui/Tasks.hpp" // StatusColor
#include "gui/task_market/ui/LinesCommon.hpp"
#include "gui/util/Tip.hpp"
#include "imgui.h"
#include "nlohmann/json.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace GUI::Market {

using json = nlohmann::json;

namespace {

// ---- 头: [folio: 组合 / 成本] [log] Recompute / Cancel / 状态 / Clear (选择与图回默认) / 页说明 + [folio: 失效 / 失败条目原因].
//      返回 1 = Recompute, -1 = Cancel, 0 = 无 ----
int head(const LinesCtx &c, PortfolioService &svc, const PortfolioUIState &pf, const PortfolioResult &res, const std::string &message) {
  const PageDef &pd = c.pd;
  const Fee &fee = c.fee;
  LinesState &ui = c.ui;
  int action = 0;
  if (pd.folio()) {
    ImGui::TextColored(kHead, "Portfolio:");
    ImGui::SameLine();
    if (pf.name.empty()) {
      ImGui::TextDisabled("无");
      if (ImGui::IsItemHovered())
        tip("在 Alpha → Factors 页 1. 区右侧新建 / 选组合; 无组合时只少因子 / 策略两组");
    } else {
      size_t n_bad = 0;
      for (const PortfolioItem &it : pf.items)
        n_bad += !it.missing.empty();
      ImGui::Text("%s  %zu 因子 (算成 %d", pf.name.c_str(), pf.entries.size(), c.d.n_ready);
      ImGui::SameLine(0, 0);
      if (c.d.n_error > 0) {
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), ", 失败 %d", c.d.n_error);
        ImGui::SameLine(0, 0);
      }
      if (n_bad > 0) {
        ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), ", 失效 %zu", n_bad);
        ImGui::SameLine(0, 0);
      }
      ImGui::Text(")");
    }
    ImGui::SameLine();
    ImGui::TextDisabled("|");
    ImGui::SameLine();
    ImGui::TextDisabled("有冲击");
    if (ImGui::IsItemHovered())
      tip("换手成本 = 设置页「成本金额段」(日层无盘口段 → 固定段); 篮子 / 个股账恒固定段\n"
          "• 每行开 1/h̄ 净值一批 (h̄ = 平均持有行数, 全日平均满仓), 换手按 Δw: 上一批平仓与本批建仓同一价格点时只交接差额 (留仓不成交);\n"
          "  新进成交不了不建仓、续持者封板照持也加不了仓, 平仓成交不了的顺延\n"
          "• 盘口段 (分钟层): 增仓 / 平仓量 × 该段的买 / 卖冲击 (按「盘口冲击封顶」封顶; 盘口缺按封顶), 固定冲击 %.1f bp 不用\n"
          "• 否则固定段: 增仓量 / 平仓量都按固定冲击 %.1f bp\n"
          "• 另扣税佣: 两侧佣金 %.1f bp, 卖出印花税 %.1f bp\n"
          "• 组合只算 G20 多头; 篮子可成交线同一账核 (持仓权, 买不进的成员剔除后按权归一); 无冲击 / 理想线不扣",
          fee.impact * 1e4, fee.impact * 1e4, (fee.commission + fee.transfer) * 1e4, fee.stamp * 1e4);
    ImGui::SameLine();
  }
  if (pd.log()) {
    if (toggle_button("log", ui.log_y))
      ui.log_y = !ui.log_y;
    if (ImGui::IsItemHovered())
      tip("y 轴 (净值) 切对数刻度");
    ImGui::SameLine();
  }
  const bool busy = svc.busy();
  ImGui::BeginDisabled(busy);
  if (ImGui::Button("Recompute", ImVec2(90, 0)))
    action = 1;
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("弃缓存重算全部因子 + 池指数 (特征库重算过之后用)\n"
        "• 平时不用: 组合加 / 删因子自动只算新的那个");
  ImGui::SameLine();
  ImGui::BeginDisabled(!busy);
  if (ImGui::Button("Cancel", ImVec2(60, 0)))
    action = -1;
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (busy) { // 第几个作业 (因子 / 篮子) 接在阶段前
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Busy), "[%d/%d]", svc.jobs_done.load(std::memory_order_relaxed) + 1,
                       svc.jobs_total.load(std::memory_order_relaxed));
    ImGui::SameLine(0, 4);
  }
  TextProgress(svc);
  if (!message.empty()) {
    ImGui::SameLine();
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "| %s", message.c_str());
  }
  ImGui::SameLine();
  if (ImGui::Button("Clear", ImVec2(60, 0))) {
    ui.pick = LinesPick{.of = pf.name};
    SavePick(ui.pick);
    for (int p = 0; p < kPages; ++p)
      ui.range[p] = DefaultLinesRange(p, c.d.dates);
    ui.log_y = false;
    ui.flip.clear();
  }
  if (ImGui::IsItemHovered())
    tip("清掉全部选择, 图回默认 (空): NAV / FLOW 选中行 / VAL / MARGIN / CTA 标的 / 展开的行 / 叠加的成分股 / 区间 (NAV 回近 1 月, VAL / MARGIN 回近 10 年) / log 关 / "
        "VAL / MARGIN 切过的权重");
  ImGui::SameLine();
  ImGui::TextDisabled("(?)");
  if (ImGui::IsItemHovered())
    tip("%s", pd.tip);
  if (!pd.folio())
    return action;
  for (const PortfolioItem &it : pf.items) {
    const auto f = res.factors.find(it.e.key());
    const std::string &why = !it.missing.empty() ? it.missing : f != res.factors.end() ? f->second->error
                                                                                       : it.missing;
    if (!why.empty())
      ImGui::TextColored(StatusColor(TaskStatus::Kind::Error), "  %s  %s", EntryLabel(it.e).c_str(), why.c_str());
  }
  return action;
}

} // namespace

std::vector<std::string> LoadList(disk::Node file, const char *field) {
  if (!disk::exists(file))
    return {};
  const json j = json::parse(disk::read(file), nullptr, /*allow_exceptions=*/false);
  assert(!j.is_discarded() && j.is_object() && j.contains(field) && j[field].is_array() && "右表序文件: 顶层须是 {<field>: [...]}");
  std::vector<std::string> w;
  for (const json &o : j[field]) {
    assert(o.is_string() && "右表序文件: 条目须是字符串");
    w.push_back(o.get<std::string>());
  }
  return w;
}

// 一条目一行 (人能直接读 / diff)
void SaveList(disk::Node file, const char *field, const std::vector<std::string> &list) {
  std::ostringstream f;
  f << "{\n  " << json(field).dump() << ": [";
  for (size_t i = 0; i < list.size(); ++i)
    f << (i ? ",\n    " : "\n    ") << json(list[i]).dump();
  f << (list.empty() ? "]\n}\n" : "\n  ]\n}\n");
  disk::write(file, {}, f.str());
}

LinesPick LoadPick() {
  if (!disk::exists(disk::MarketUiFile))
    return {};
  const json j = json::parse(disk::read(disk::MarketUiFile), nullptr, /*allow_exceptions=*/false);
  assert(!j.is_discarded() && j.is_object() && j.contains("portfolio") && j["portfolio"].is_string() && j.contains("nav") && j["nav"].is_array() &&
         "选中文件: 顶层须是 {portfolio: \"\", nav: [...]}");
  LinesPick p{.of = j["portfolio"].get<std::string>()};
  for (const json &o : j["nav"]) {
    assert(o.is_string() && "选中文件: 条目须是字符串");
    const std::string id = o.get<std::string>();
    p.rows[kPickMany].emplace(id, RowRef(id));
  }
  return p;
}

// 一条目一行 (同自选文件)
void SavePick(const LinesPick &pick) {
  std::ostringstream f;
  f << "{\n  \"portfolio\": " << json(pick.of).dump() << ",\n  \"nav\": [";
  const std::map<std::string, Quote::Ref> &rows = pick.rows[kPickMany];
  for (auto it = rows.begin(); it != rows.end(); ++it)
    f << (it == rows.begin() ? "\n    " : ",\n    ") << json(it->first).dump();
  f << (rows.empty() ? "]\n}\n" : "\n  ]\n}\n");
  disk::write(disk::MarketUiFile, {}, f.str());
}

void SyncLinesLists(LinesState &ui) {
  if (ui.lists_loaded)
    return;
  ui.lists_loaded = true;
  ui.watch = LoadList(disk::WatchFile, "watch");
  if (!ui.watch.empty()) // 有自选: 各页右表先停在自选
    for (int p = 0; p < kPages; ++p)
      if (kPageDefs[p].has(kGroupWatch))
        ui.cat[p] = kGroupWatch;
  // 外盘组行序: 文件里品种表有的 (文件序), 再接品种表里文件没有的 (表序)
  const auto known = [](const std::string &c) { return std::ranges::any_of(Quote::kForeignDefs, [&](const Quote::ForeignDef &d) { return c == d.code; }); };
  for (const std::string &c : LoadList(disk::ForeignFile, "foreign"))
    if (known(c) && std::ranges::find(ui.foreign, c) == ui.foreign.end())
      ui.foreign.push_back(c);
  for (const Quote::ForeignDef &d : Quote::kForeignDefs)
    if (std::ranges::find(ui.foreign, d.code) == ui.foreign.end())
      ui.foreign.emplace_back(d.code);
}

int RenderTabLines(int page, PortfolioService &svc, CtaService *cta, const PortfolioUIState &pf, LinesState &ui, const Fee &fee,
                   Quote::QuoteHub *mk, const StockInfos &infos) {
  assert(page >= 0 && page < kPages);
  const PageDef &pd = kPageDefs[page];
  PortfolioResult res;
  uint64_t gen = 0;
  std::string message;
  {
    std::lock_guard<std::mutex> lock(svc.mutex);
    res = svc.result; // shared_ptr 拷贝, 不拷序列
    gen = svc.result_gen;
    message = svc.message;
  }
  const LinesDerived &d = ui.der.val;

  // ---- 各级缓存, 各级的键 = 它读的东西 = 入口的参数: 派生 (键含成分组: 展开行 / 选中的个股; 价格库发布 + 接得上的当日) → 当日尾 (派生 gen + 各行行情源的身份)
  //      / 滚动分位 (日轴代 + 标的估值腿) / 末点分位 (估值代) → 视图 (派生 gen + 当日尾 gen + 二级两份 gen + 标的): 上级重算 → 下级自动重算 ----
  if (!ui.pick_loaded) { // 首帧: 读选中文件, 读回的行回默认显隐
    ui.pick_loaded = true;
    ui.pick = LoadPick();
    for (const auto &[id, ref] : ui.pick.rows[kPickMany])
      for (const char *suf : kPairId)
        ui.reveal.insert(id + suf);
  }
  if (ui.pick.of != pf.name) { // 换组合 → 选中清掉
    ui.pick = LinesPick{.of = pf.name};
    SavePick(ui.pick);
  }
  const std::vector<uint32_t> stocks = ui.pick.stocks();
  if (mk) { // 选中的个股 → 全史; 有行情键的选中行 → 连分钟: 分钟线页 = NAV 多选 ∪ VAL / MARGIN 标的 (各页同一份), CTA 页 = 其标的
    for (const uint32_t id : stocks)
      mk->want({Quote::kStock, id}, false);
    for (int m = 0; m < kPicks; ++m)
      if (pd.work == kWorkPrice || (pd.work == kWorkCta && m == kPickOne))
        for (const auto &[id, ref] : ui.pick.rows[m])
          if (ref.ok())
            mk->want(ref, true);
  }
  const Quote::Frame f = mk ? mk->now() : Quote::Frame{};
  const Quote::AccountView *acct = f.account.get();
  const std::shared_ptr<const Quote::Holdings> hold = acct ? acct->hold : nullptr;
  const LinesDerKey dk{gen, pf.items_gen, pf.name, f.view, f.today(), fee, infos.size(), ui.pick.open, stocks, ui.watch, ui.foreign, acct ? acct->note : std::string{}, hold};
  ui.der.update(dk, [&](LinesDerived &dv) {
    const std::vector<misc::Ymd> old = dv.dates;
    MakeLinesDerived(dk, pf.items, res, infos, dv);
    if (dv.dates != old) // 日轴变 → 各页区间回默认
      for (int p = 0; p < kPages; ++p)
        ui.range[p] = DefaultLinesRange(p, dv.dates);
  });
  LinesLiveKey lk{ui.der.gen};
  for (const LinesRow &w : d.rows)
    lk.src.push_back(w.ref.ok() ? f.of(w.ref).key() : Quote::SourceKey{});
  ui.live.update(lk, [&](LinesLive &t) { MakeLinesLive(lk, f, d, t); });
  const std::map<std::string, Quote::Ref> &one = ui.pick.rows[kPickOne];
  const int pin = one.empty() ? -1 : d.at(one.begin()->first); // VAL / MARGIN / CTA 标的
  const LinesRollKey rk{d.axis_gen, pin >= 0 ? val_leg(d.row(pin), ui.flip) : LinesLeg{}, ui.band_years};
  ui.roll.update(rk, [&](LinesRolls &r) { MakeLinesRoll(rk, d, r); });
  const LinesRange &rg = ui.range[page];
  const LinesPctKey pk{d.val_gen, ui.band_years, rg.d1, ui.flip};
  ui.pct.update(pk, [&](LinesPcts &p) { MakeLinesPct(pk, d, p); });
  const LinesViewKey vk{ui.der.gen, ui.live.gen, ui.roll.gen, ui.pct.gen, pin, rg.d0, rg.d1, ui.flip};
  ui.view.update(vk, [&](LinesView &v) { MakeLinesView(vk, d, ui.live.val, ui.roll.val, ui.pct.val, v); });

  const LinesCtx c{ui, page, pd, d, ui.view.val, pin, mk, cta, infos, fee, acct};
  const int action = head(c, svc, pf, res, message);

  // ---- 布局 (PageLayout): 左 = [日内栏 (开日内, 切 1/3 高)] / 主图 (NAV ↔ VAL / MARGIN) / 区间条 自上而下 | 只一张叠加图 | CTA 两图 + 区间条 + 中栏;
  //      最右 = 右图例 (各页同宽 sheet_width; CTA = 中栏与右表各半) ----
  const ImGuiStyle &st = ImGui::GetStyle();
  const ImVec2 av = ImGui::GetContentRegionAvail();
  const float lw = sheet_width(av.x);
  const float left = av.x - lw - st.ItemSpacing.x;
  const float ph = av.y - kRangeH - st.ItemSpacing.y;
  const OverlayKind kind = pd.overlay();
  const float ih = kind != kOverlayNone && ui.intraday ? std::floor((ph - st.ItemSpacing.y) / 3.0f) : 0.0f;
  // 选中的有行情键的行 (篮子 / 成分 / 账户) 的行情叠加图 (日内栏 / FLOW 同一份选中, 线色 = 主图的), 贴边占满 size
  // 悬停联动 (ui.hover): 各图 (日内栏 / FLOW 图的条按行 id 对上) → 右表
  ui.hover.begin();
  const auto overlay_child = [&](const ImVec2 &size) {
    ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, ImVec2(0, 0));
    ImGui::BeginChild("##pf_overlay", size);
    ImGui::PopStyleVar();
    if (mk) {
      std::vector<OverlayPick> picks;
      std::vector<const std::string *> ids; // [picks] 行 id
      for_each_layer([&](int g) {
        for (const int i : d.group[g])
          if (const LinesRow &h = d.row(i); h.ref.ok() && picked(ui, page, h)) {
            const bool a = kind == kOverlayIntra && h.ref.is(Quote::kAccount);
            picks.push_back({h.ref, ImGui::ColorConvertFloat4ToU32(row_color(d, i, kTrade)), h.tag, a && ui.trades && acct ? acct->trades[Quote::kBinIntra] : nullptr,
                             a ? hold : nullptr});
            ids.push_back(&h.id);
          }
      });
      const std::optional<std::string> &hot = ui.hover.hot();
      const auto at = std::ranges::find_if(ids, [&](const std::string *x) { return *x == hot; });
      const int hi = at != ids.end() ? static_cast<int>(at - ids.begin()) : -1;
      const int near = RenderOverlay(kind, *mk, ui.overlay, picks, hi);
      if (near >= 0)
        ui.hover.plot = *ids[static_cast<size_t>(near)];
    } else {
      ImGui::TextDisabled("行情等基本面就绪…");
    }
    ImGui::EndChild();
  };
  float sw = lw; // 右表宽
  switch (pd.layout) {
  case kLayoutPlot:
    ImGui::BeginGroup();
    if (ih > 0.0f)
      overlay_child(ImVec2(left, ih));
    RenderLinesPlot(c, ImVec2(left, ih > 0.0f ? ph - ih - st.ItemSpacing.y : ph)); // fit 只作用于紧接的 BeginPlot: 须在日内栏之后
    RenderLinesRange(c, ImVec2(left, kRangeH));
    ImGui::EndGroup();
    break;
  case kLayoutOverlay:
    overlay_child(ImVec2(left, av.y));
    break;
  case kLayoutCta: {
    const float pw = std::floor((lw - st.ItemSpacing.x) / 2.0f);
    if (cta)
      RenderLinesCta(c, ImVec2(left, av.y), ImVec2(pw, av.y));
    else {
      ImGui::BeginChild("##cta_wait", ImVec2(left, av.y));
      ImGui::TextDisabled("行情等基本面就绪…");
      ImGui::EndChild();
    }
    sw = lw - pw - st.ItemSpacing.x;
    break;
  }
  }
  ImGui::SameLine();
  ImGui::BeginChild("##pf_flegend", ImVec2(sw, av.y), ImGuiChildFlags_Borders);
  RenderLinesSheet(c);
  ImGui::EndChild();
  return action;
}

} // namespace GUI::Market