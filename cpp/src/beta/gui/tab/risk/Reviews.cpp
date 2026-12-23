#include "beta/gui/tab/risk/Common.hpp"
#include "lib/base/text/Keys.hpp" // first_key (审阅清单的词)
#include "lib/base/time/Date.hpp"
#include "shared/gui/theme/Theme.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <iterator>
#include <span>

namespace beta::gui::detail {

namespace {

// ---- 审阅清单 (调关键词; 不受池筛, 不去重): 命中 = 看误报 / 被挡 = 看误杀 / 同组他中 = 看漏召 ----
enum RvCol : int { kRDate,
                   kRCode,
                   kRName,
                   kRKey,
                   kRTitle, // 末列吃余宽, 长的截断 (表无横滚)
                   kRCols };
constexpr const char *kViewNames[] = {"事件", "命中", "被挡", "同组他中"};
constexpr const char *kViewTips[] = {
    "本条件计入的事件 (受池筛, 同股 20 个交易日内去重)",
    "标题命中本条件的全部公告 (不受池筛, 不去重): 看误报; 词 = 命中的进入词",
    "进入词中了但被排除词或联合条件挡下的公告: 看误杀; 词 = 进入词 · 排除原因",
    "同组别的条件命中而本条件没中的公告: 看漏召; 词 = 命中的同组条件"};
static_assert(std::size(kViewNames) == size_t{risk::kReviews} + 1 && std::size(kViewTips) == size_t{risk::kReviews} + 1);

// 条件下标表 → 名 (" · " 连)
std::string cond_names(std::span<const risk::CondId> cs) {
  std::string out;
  for (const risk::CondId c : cs)
    out += (out.empty() ? "" : " · ") + std::string(kConds[c].name);
  return out.empty() ? std::string(base::kNa) : out;
}
void doc_card(const risk::Doc &d, const data::asset::Info &info) {
  kit::Card card{.title = name_of(info, d.id) + "  " + code_of(info, d.id) + "  ·  " + base::dash(d.d) + (d.minute ? " " + base::hm(d.minute) : std::string())};
  card.row("标题", d.title).row("命中", cond_names(d.conds)).row("被挡", cond_names(d.blocked));
  card.note(d.url.empty() ? "无附件" : "双击 = 浏览器打开附件");
  card.show();
  if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && !d.url.empty())
    open_url(d.url);
}

} // namespace

// 右下的档位条: 事件表 ⇄ 三张审阅清单 (各带条数) + 审阅清单的检索框
void review_bar(TabRiskState &ui, const app::RiskResult &r) {
  const risk::Events &ev = *r.win->events;
  const size_t c = static_cast<size_t>(ui.cond);
  for (int k = 0; k <= risk::kReviews; ++k) {
    if (k)
      ImGui::SameLine(0, 2);
    const size_t n = k == 0 ? r.study.lo[c + 1] - r.study.lo[c] : ev.review[k - 1][c].size();
    if (kit::toggle_btn(base::strf("%s %zu###risk_view%d", kViewNames[k], n, k).c_str(), ui.view == k))
      ui.view = k;
    if (ImGui::IsItemHovered())
      kit::tip("%s", kViewTips[k]);
  }
  if (ui.view == 0)
    return;
  ImGui::SameLine(0, 16);
  ImGui::SetNextItemWidth(kit::em(16.0f));
  kit::input_text("##risk_rv_search", ui.review_search, "检索标题");
}

void review_sheet(TabRiskState &ui, const app::RiskResult &r, const data::asset::Info &info) {
  const risk::Events &ev = *r.win->events;
  const size_t c = static_cast<size_t>(ui.cond);
  const int kind = ui.view - 1;
  ui.review_rows.update({r.req.gen, ui.cond, ui.view, ui.review_search}, [&](TabRiskState::Rows &rows) {
    rows.clear();
    const std::span<const uint32_t> ds = ev.review[kind][c];
    for (size_t i = ds.size(); i-- > 0;)
      if (ui.review_search.empty() || ev.docs[ds[i]].title.find(ui.review_search) != std::string::npos)
        rows.push_back(ds[i]);
  });
  constexpr ImGuiTableFlags kFlags = ImGuiTableFlags_ScrollY | ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_NoSavedSettings | kit::kSheetFlags;
  if (!ImGui::BeginTable("##risk_review", kRCols, kFlags))
    return;
  ImGui::TableSetupScrollFreeze(0, 1);
  for (int k = 0; k < kRCols; ++k)
    ImGui::TableSetupColumn("##r", k == kRTitle ? ImGuiTableColumnFlags_WidthStretch : ImGuiTableColumnFlags_None);
  ImGui::PushFont(nullptr, ImGui::GetStyle().FontSizeBase * kHeadFont); // 表头小一号
  kit::head_row(kRCols, [&](int k) -> kit::Head {
    switch (k) {
    case kRDate:
      return {"发布日", "降序"};
    case kRCode:
      return {"代码"};
    case kRName:
      return {"名称", "当前简称"};
    case kRTitle:
      return {"标题", "悬停 = 该篇命中 / 被挡的各条件; 双击 = 浏览器打开附件"};
    default:
      return {"词", kViewTips[ui.view]};
    }
  });
  ImGui::PopFont();
  const risk::CondDef &d = kConds[c];
  ImGuiListClipper clip;
  clip.Begin(static_cast<int>(ui.review_rows.val.size()), ImGui::GetTextLineHeight() + ImGui::GetStyle().CellPadding.y * 2.0f);
  while (clip.Step())
    for (int k = clip.DisplayStart; k < clip.DisplayEnd; ++k) {
      const risk::Doc &x = ev.docs[ui.review_rows.val[static_cast<size_t>(k)]];
      ImGui::TableNextRow();
      ImGui::PushID(k);
      ImGui::TableSetColumnIndex(kRDate);
      ImGui::TextUnformatted(base::dash(x.d).c_str());
      ImGui::TableSetColumnIndex(kRCode);
      ImGui::TextDisabled("%s", code_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kRName);
      ImGui::TextUnformatted(name_of(info, x.id).c_str());
      ImGui::TableSetColumnIndex(kRTitle);
      ImGui::Selectable(x.title.c_str(), false, ImGuiSelectableFlags_AllowDoubleClick);
      if (ImGui::IsItemHovered())
        doc_card(x, info);
      ImGui::TableSetColumnIndex(kRKey);
      if (kind == risk::kReviewHit)
        ImGui::TextUnformatted(std::string(base::keys::first_key(x.title, d.any)).c_str());
      else if (kind == risk::kReviewBlocked) {
        ImGui::TextUnformatted(std::string(base::keys::first_key(x.title, d.any)).c_str());
        ImGui::SameLine();
        const std::string why(base::keys::first_key(x.title, d.none));
        ImGui::TextColored(kit::theme::kBad, "· %s", why.empty() ? "联合条件未满足" : why.c_str());
      } else {
        std::vector<risk::CondId> peer;
        for (const risk::CondId o : x.conds)
          if (risk::kGroupOf[o] == risk::kGroupOf[c])
            peer.push_back(o);
        ImGui::TextUnformatted(cond_names(peer).c_str());
      }
      ImGui::PopID();
    }
  ImGui::EndTable();
}

} // namespace beta::gui::detail
