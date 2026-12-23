// Agent → Mine 页: 候选表 / 全局记录表 / 插话栏 / 回退确认
#include "agent/gui/tab/mine/Common.hpp"
#include "lib/base/text/Str.hpp"
#include "lib/factor/stat/model/Roll.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "shared/gui/table/Columns.hpp"
#include "shared/gui/table/Sort.hpp"

namespace agent::gui::detail {

View view_of(const state::SharedData &data, app::Mine &m, const agent::Scope &sc, const Frame &fr) {
  if (!m.held() && !m.lab.busy() && m.desk.scope() != sc && !app::catalog::holds(sc.level).empty())
    m.bind(app::ground_of(data), sc, false);
  if (!m.notes.loaded(m.desk.test()))
    m.notes.load(m.desk.test());
  static const agent::Context kNoCtx;
  static const std::vector<agent::Result> kNoResults;
  static const Names kNoNames;
  if (m.desk.scope() != sc)
    return {kNoCtx, kNoResults, kNoNames, kNoNames, m.desk.test(), m.notes, m.desk};
  const bool mine = m.held() && m.setup.sc == sc;
  return {*m.desk.ctx(), m.desk.results(), mine ? fr.all.adopted_names : kNoNames, mine ? fr.all.staged_files : kNoNames, m.desk.test(), m.notes, m.desk};
}

// 候选表 (等高行): 列头点了排序 (默认 = 本持有期 score (中位窗目标) 降序); 本会话落的标 ●; 点一行在下面看详情与 Search 日志
void results_table(TabMineState &s, const View &v) {
  const std::vector<agent::Result> &results = v.results;
  filter_bar(s.cand_filter, "cand");
  ImGui::SameLine();
  ImGui::TextDisabled("候选 %zu (%s; ● = 本会话落的; 列头点了排序, 点一行看详情, 悬浮看全文)", results.size(), v.test ? "自检的 agent/test 目录" : "会话目录");
  const auto picked = std::find_if(results.begin(), results.end(), [&](const agent::Result &r) { return r.file == s.pick; });
  const float detail_h = picked == results.end() ? 0.0f : ImGui::GetTextLineHeightWithSpacing() * 16.0f;
  constexpr ImGuiTableFlags kFlags = kTableFlags | ImGuiTableFlags_Sortable;
  if (!ImGui::BeginTable("##results", 10, kFlags, ImVec2(-1, -detail_h)))
    return;
  ImGui::TableSetupScrollFreeze(0, 1);
  constexpr ImGuiTableColumnFlags kDesc = ImGuiTableColumnFlags_PreferSortDescending;
  ImGui::TableSetupColumn("", ImGuiTableColumnFlags_NoSort);
  ImGui::TableSetupColumn("名");
  ImGui::TableSetupColumn("中文");
  ImGui::TableSetupColumn("结局");
  ImGui::TableSetupColumn(factor::stat::kScoreName, kDesc);
  ImGui::TableSetupColumn("每期毛多空 bp", kDesc);
  ImGui::TableSetupColumn("每期净多空 bp", kDesc);
  ImGui::TableSetupColumn("年换手");
  ImGui::TableSetupColumn("思路");
  ImGui::TableSetupColumn("模板", ImGuiTableColumnFlags_WidthStretch | ImGuiTableColumnFlags_NoSort);
  kit::head_row();
  // 统计列: 最佳权重 (score + 每期毛 / 净多空 + 年换手)
  std::vector<size_t> order;
  for (size_t i = 0; i < results.size(); ++i)
    if (const agent::Result &r = results[i]; passes(s.cand_filter, [&] { return r.name + ' ' + r.name_cn + ' ' + r.tmpl + ' ' + r.note; }))
      order.push_back(i);
  const kit::SheetSort so = kit::sheet_sort();
  sheet_order(order, so, [&](size_t i) -> kit::SheetKey {
    const agent::Result &r = results[i];
    const agent::Weight *w = r.best();
    switch (so.col) {
    case 1:
      return r.name;
    case 2:
      return r.name_cn;
    case 3:
      return r.verdict;
    case 4:
      return w ? w->score : kit::kNoKey;
    case 5:
      return w ? w->gross : kit::kNoKey;
    case 6:
      return w ? w->net : kit::kNoKey;
    case 7:
      return w ? w->turn : kit::kNoKey;
    default:
      assert(so.col == 8);
      return r.note;
    }
  });
  rows(order.size(), [&](size_t k) {
    const agent::Result &r = results[order[k]];
    ImGui::TableNextColumn();
    if (v.staged.contains(r.file))
      ImGui::TextColored(kit::theme::kAcc, "●");
    ImGui::TableNextColumn();
    ImGui::PushID(r.file.c_str());
    if (ImGui::Selectable(r.name.c_str(), s.pick == r.file, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap))
      s.pick = s.pick == r.file ? std::string() : r.file;
    ImGui::PopID();
    if (!r.note.empty())
      tip_long(r.note);
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(r.name_cn.c_str());
    ImGui::TableNextColumn();
    ImGui::TextColored(color(kind_of(v.adopted, r)), "%s", v.adopted.count(r.name) ? "入库" : agent::def(r.verdict).cn);
    tip_long([&] { return detail_text(r); });
    const agent::Weight *w = r.best();
    ImGui::TableNextColumn();
    if (w)
      ImGui::Text("%.4f", w->score);
    ImGui::TableNextColumn();
    if (w)
      ImGui::Text("%+.2f", w->gross * 1e4);
    ImGui::TableNextColumn();
    if (w)
      ImGui::Text("%+.2f", w->net * 1e4);
    ImGui::TableNextColumn();
    if (w)
      ImGui::Text("%.0f", w->turn);
    ImGui::TableNextColumn();
    if (!r.note.empty()) {
      ImGui::TextUnformatted(base::str::head(base::str::first_line(r.note), 16).c_str());
      tip_long(r.note);
    }
    ImGui::TableNextColumn();
    one_line(r.tmpl);
  });
  ImGui::EndTable();
  // 选中的 (本帧可能刚换): 模板 / 思路 / 结局全文 + Search 日志 (换了选中才重读)
  const auto now_picked = std::find_if(results.begin(), results.end(), [&](const agent::Result &r) { return r.file == s.pick; });
  if (picked == results.end() || now_picked == results.end())
    return;
  const agent::Result &r = *now_picked;
  if (s.pick_log_of != s.pick)
    s.pick_log = v.desk.search_log(r.file), s.pick_log_of = s.pick;
  begin_panel("##pick", kit::Tone::Mid, ImVec2(-1, -1));
  ImGui::TextColored(kit::theme::kAcc, "%s  %s", r.name.c_str(), r.name_cn.c_str());
  ImGui::SameLine();
  if (ImGui::SmallButton("复制模板"))
    ImGui::SetClipboardText(r.tmpl.c_str());
  ImGui::SameLine();
  if (ImGui::SmallButton("重读日志"))
    s.pick_log_of.clear();
  wrapped(kColExpr, r.tmpl);
  if (!r.note.empty())
    wrapped_dim(r.note);
  wrapped(color(kind_of(v.adopted, r)), detail_text(r));
  fold("log", ImGuiTreeNodeFlags_None, "Search 日志 " + chars(s.pick_log), s.pick_log.empty() ? std::string("(没有)") : s.pick_log, true, kBoxLines, false);
  kit::end_panel();
}

// 一类全局记录 (等高行), 新到旧; 看过的可删 (确认后改写文件, 附议它的改为独立一条); 编号悬浮看出处, 内容悬浮看全文
void notes_table(TabMineState &s, const View &v, agent::NoteKind k) {
  const std::vector<agent::Note> &all = v.notes.of(k);
  filter_bar(s.note_filter, "note");
  ImGui::SameLine();
  ImGui::TextDisabled("%zu 条 (%s, 新到旧; 内容悬浮看全文)", all.size(), v.test ? "自检的 agent/test 目录" : "agent/main 目录");
  std::vector<const agent::Note *> shown;
  for (auto it = all.rbegin(); it != all.rend(); ++it)
    if (passes(s.note_filter, [&] { return it->id + ' ' + it->scope + ' ' + it->title() + ' ' + it->body(); }))
      shown.push_back(&*it);
  if (!begin_table("##notes", {"编号", "时间", "作用域", "附议", "", "内容"}))
    return;
  std::optional<std::string> ask; // 按了删除的 (表画完再开确认框)
  rows(shown.size(), [&](size_t i) {
    const agent::Note &x = *shown[i];
    ImGui::PushID(x.id.c_str());
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(x.id.c_str());
    if (ImGui::IsItemHovered())
      kit::tip("%s · %s", x.session.c_str(), agent::step_tag(x.step).c_str());
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(x.time.c_str());
    ImGui::TableNextColumn();
    ImGui::TextUnformatted(x.scope.c_str());
    ImGui::TableNextColumn();
    if (!x.ref.empty())
      ImGui::Text("附议 %s", x.ref.c_str());
    if (const int b = v.notes.backers(x); b > 0) {
      if (!x.ref.empty())
        ImGui::SameLine();
      ImGui::TextColored(color(state::TaskStatus::Kind::Ready), "%d 条附议", b);
    }
    ImGui::TableNextColumn();
    if (ImGui::SmallButton("删除"))
      ask = x.id;
    ImGui::TableNextColumn();
    const std::string title = x.title();
    ImGui::BeginGroup();
    ImGui::TextColored(kit::theme::kAcc, "%s", base::str::flat(title).c_str());
    ImGui::SameLine();
    ImGui::TextDisabled("%s", base::str::flat(x.body()).c_str());
    ImGui::EndGroup();
    tip_long([&] { return title + "\n\n" + x.body(); });
    ImGui::PopID();
  });
  ImGui::EndTable();
  if (ask) {
    s.note_erase = std::move(*ask);
    ImGui::OpenPopup("##erase");
  }
  if (!ImGui::BeginPopup("##erase"))
    return;
  const agent::Note *x = v.notes.find(k, s.note_erase);
  if (!x) {
    ImGui::CloseCurrentPopup();
    ImGui::EndPopup();
    return;
  }
  ImGui::Text("删除 %s %s ?", x->id.c_str(), base::str::head(x->title(), 24).c_str());
  if (ImGui::Button("删除", btn_size())) {
    v.notes.erase(k, s.note_erase);
    ImGui::CloseCurrentPopup();
  }
  ImGui::SameLine();
  if (ImGui::Button("取消", btn_size()))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
}

// 插话栏 (过程页底): 草稿 → 排队, 随下一条发出的消息附上; 排着的可撤回. memo_height = 它占的高
float memo_height(const app::Mine &m) {
  return m.held() ? ImGui::GetTextLineHeightWithSpacing() * (m.memo.empty() ? 3.2f : 4.4f) + ImGui::GetStyle().ItemSpacing.y : 0.0f;
}
void memo_bar(TabMineState &s, app::Mine &m) {
  if (!m.held())
    return;
  if (!m.memo.empty()) {
    ImGui::TextColored(color(state::TaskStatus::Kind::Warn), "已排队的插话 · %s · 随下一条发出", chars(m.memo).c_str());
    tip_long(m.memo);
    ImGui::SameLine();
    if (ImGui::SmallButton("撤回")) {
      const std::string back = m.unqueue();
      s.memo = back + (s.memo.empty() ? "" : "\n\n" + s.memo);
    }
  }
  kit::input_multiline("##memo", s.memo, ImVec2(-(em(kit::kBtnEm) + ImGui::GetStyle().ItemSpacing.x), ImGui::GetTextLineHeightWithSpacing() * 2.6f));
  ImGui::SameLine();
  const std::string_view text = base::str::trim(s.memo);
  ImGui::BeginDisabled(text.empty());
  if (ImGui::Button("插话", btn_size())) {
    m.queue(std::string(text));
    s.memo.clear();
  }
  ImGui::EndDisabled();
  tip("给 agent 的意见: 排队, 随下一条发出的消息附上 (不打断在收的回复与在跑的调用; 停着时随继续发出)");
}

// 回退确认框: 写明会丢的步数 / 候选文件 / 全局记录
void rewind_modal(TabMineState &s, app::Mine &m) {
  TabMineState::Rewind &r = s.rewind;
  if (r.open)
    ImGui::OpenPopup("回退###rewind"), r.open = false;
  ImGui::SetNextWindowSize(ImVec2(ImGui::GetFontSize() * 48.0f, ImGui::GetFontSize() * 12.0f), ImGuiCond_Appearing);
  if (!ImGui::BeginPopupModal("回退###rewind"))
    return;
  if (m.phase() != Phase::Pause || r.k < 1 || r.k > m.step()) {
    ImGui::CloseCurrentPopup();
    ImGui::EndPopup();
    return;
  }
  const std::string k = std::to_string(r.k);
  const app::Mine::Loss &l = r.loss;
  ImGui::TextColored(kit::theme::kAcc, "%s", ("从 " + agent::step_tag(r.k) + " 重来").c_str());
  wrapped_dim("状态回到第 " + k + " 条消息发出时, 按 继续 重发它, agent 重答; 它随附的插话退回排队 (可撤回改写), 要改方向就再插话");
  wrapped(color(state::TaskStatus::Kind::Warn), "将丢弃: " + agent::step_tag(r.k) + " 起 " + std::to_string(l.steps) + " 步的回复与调用 · 候选文件 " + std::to_string(l.files) + " 个 (连同 Search 日志) · 本会话的全局记录 " +
                                                    std::to_string(l.notes) + " 条; 已入正式库的不动; 不可撤销");
  ImGui::BeginDisabled(!m.idle());
  if (kit::primary("确定", btn_size())) {
    m.rewind(r.k);
    ImGui::CloseCurrentPopup();
    s.raw.clear(), s.pinned = true;
  }
  ImGui::EndDisabled();
  ImGui::SameLine();
  if (ImGui::Button("取消", btn_size()))
    ImGui::CloseCurrentPopup();
  ImGui::EndPopup();
}

} // namespace agent::gui::detail
