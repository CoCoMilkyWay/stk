#include "beta/gui/tab/risk/Common.hpp"
#include "lib/base/time/Date.hpp"
#include <algorithm>
#include <span>

namespace beta::gui::detail {

namespace {

constexpr size_t kCardDocs = 12; // 事件悬停卡至多列几篇

// ---- 事件表 ----
enum EvCol : int { kEDate,
                   kECode,
                   kEName,
                   kERet,
                   kESell,
                   kETitle, // 末列吃余宽, 长的截断 (表无横滚)
                   kECols };

void event_card(const risk::Events &ev, uint32_t e, const data::asset::Info &info) {
  const risk::Event &x = ev.events[e];
  const std::span<const uint32_t> ds = ev.of[e];
  kit::Card card{.title = name_of(info, x.id) + "  " + code_of(info, x.id) + "  ·  " + kConds[x.cond].name};
  for (size_t i = 0; i < std::min(ds.size(), kCardDocs); ++i) {
    const risk::Doc &d = ev.docs[ds[i]];
    card.row(base::dash(d.d) + (d.minute ? " " + base::hm(d.minute) : std::string()), d.title);
  }
  if (ds.size() > kCardDocs)
    card.note(base::strf("… 另 %zu 篇", ds.size() - kCardDocs));
  card.note(ev.docs[ds[0]].url.empty() ? "首篇无附件" : "双击 = 浏览器打开首篇附件");
  card.show();
  if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !ev.docs[ds[0]].url.empty())
    open_url(ev.docs[ds[0]].url);
}

} // namespace

void event_sheet(TabRiskState &ui, const app::RiskResult &r, const data::asset::Info &info) {
  const risk::Events &ev = *r.win->events;
  const risk::Windows &win = *r.win;
  const risk::Study &st = r.study;
  const size_t c = static_cast<size_t>(ui.cond);
  const int nl = net_line(st.conds[c]); // 净线 = 本条件最优卖出方案的卖法
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings |
                                     kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_events", kECols, kFlags))
    return;
  ImGui::TableSetupScrollFreeze(0, 1);
  for (int k = 0; k < kECols; ++k) // ▼ = 最新 / 最难卖的在前
    ImGui::TableSetupColumn("##e", k == kETitle ? ImGuiTableColumnFlags_WidthStretch : k == kERet               ? ImGuiTableColumnFlags_WidthFixed | ImGuiTableColumnFlags_NoSort
                                                                                   : k == kEDate || k == kESell ? ImGuiTableColumnFlags_PreferSortDescending
                                                                                                                : ImGuiTableColumnFlags_None,
                            k == kERet ? spark_size().x : 0.0f);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadFont); // 表头小一号
  kit::head_row(kECols, [&](int k) -> kit::Head {
    switch (k) {
    case kEDate:
      return {"事件日", "首篇发布日"};
    case kECode:
      return {"代码"};
    case kEName:
      return {"名称", "当前简称"};
    case kETitle:
      return {"首篇标题", "悬停 = 所并各篇; 双击 = 浏览器打开首篇附件"};
    case kERet:
      return {.name = "收益", .tip = "本事件的超额收益 × 持有期 (画法同条件表, 净 = 本条件最优卖出方案的卖法, 不平滑); 纵轴本图铺满; 悬停 = 放大图 + 读数 + 名义价点的成交", .keys = kRetKeys};
    default:
      return {"首可卖", "首个可卖日 (第几个交易日; >25 = 窗内都不可卖, — = 窗被库末截断)", 0, true};
    }
  });
  ImGui::PopFont();
  const kit::SheetSort so = kit::sheet_sort();
  ui.event_rows.update({r.req.gen, ui.cond, so}, [&](TabRiskState::Rows &rows) {
    rows.clear();
    for (uint32_t i = st.lo[c + 1]; i-- > st.lo[c];)
      rows.push_back(i);
    kit::sheet_order(rows, so, [&](uint32_t i) {
      const uint32_t e = st.rows[i];
      const risk::Path &w = st.path_of(win, e);
      const risk::Event &x = ev.events[e];
      switch (so.col) {
      case kECode:
        return kit::SheetKey(code_of(info, x.id));
      case kEName:
        return kit::SheetKey(name_of(info, x.id));
      case kETitle:
        return kit::SheetKey(ev.docs[ev.of[e][0]].title);
      case kESell:
        return kit::SheetKey(w.sell < 0 ? kit::kNoKey : w.sell == 0 ? 99.0
                                                                    : static_cast<double>(w.sell));
      default:
        return kit::SheetKey(static_cast<double>(x.d));
      }
    });
  });
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(ui.event_rows.val.size()), ImGui::GetTextLineHeight() + ImGui::GetStyle().CellPadding.y * 2.0f);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const uint32_t e = st.rows[ui.event_rows.val[static_cast<size_t>(k)]];
      const risk::Path &w = st.path_of(win, e);
      const risk::Event &x = ev.events[e];
      ImGui::TableNextRow();
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(kEDate);
      ImGui::TextUnformatted(base::dash(x.d).c_str());
      ImGui::TableSetColumnIndex(kECode);
      ImGui::TextDisabled("%s", code_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kEName);
      ImGui::TextUnformatted(name_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kETitle);
      const std::span<const uint32_t> ds = ev.of[e];
      ImGui::Selectable(ds.size() > 1 ? base::strf("%s  (+%zu)", ev.docs[ds[0]].title.c_str(), ds.size() - 1).c_str() : ev.docs[ds[0]].title.c_str(), false,
                        ImGuiSelectableFlags_AllowDoubleClick);
      if (ImGui::IsItemHovered())
        event_card(ev, e, info);
      ImGui::TableSetColumnIndex(kERet);
      event_terms(w, nl, x, info);
      ImGui::TableSetColumnIndex(kESell);
      if (w.sell < 0)
        ImGui::TextDisabled("%s", base::kNa);
      else if (w.sell == 0)
        ImGui::TextColored(kit::kDn, ">%d", risk::kPost);
      else
        ImGui::Text("%d", w.sell);
      ImGui::PopID();
    }
  ImGui::EndTable();
}

} // namespace beta::gui::detail
