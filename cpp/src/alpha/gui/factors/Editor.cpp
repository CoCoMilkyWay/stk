// Alpha → Factors 页: 因子编辑器的插入捷径 (算子 / 特征)
#include "alpha/gui/factors/Common.hpp"

namespace alpha::gui::detail {

// ============================================================================
// 编辑器: 源串手写, 插入 ▾ 只是打字的捷径 (算子带齐元位与裸键参数, 有选区则包住选区); 合法性全交给每帧 parse
// ============================================================================

bool contains_ci(std::string_view hay, std::string_view needle) {
  if (needle.empty())
    return true;
  const auto lower = [](char c) { return static_cast<char>((c >= 'A' && c <= 'Z') ? c + 32 : c); };
  for (size_t i = 0; i + needle.size() <= hay.size(); ++i) {
    bool ok = true;
    for (size_t j = 0; j < needle.size() && ok; ++j)
      ok = lower(hay[i + j]) == lower(needle[j]);
    if (ok)
      return true;
  }
  return false;
}

// 文本框活动时每帧: 记选区; 插入后的那次聚焦把光标放到 set_cursor
int expr_input_cb(ImGuiInputTextCallbackData *d) {
  TabFactorsState &ui = *static_cast<TabFactorsState *>(d->UserData);
  if (ui.set_cursor >= 0) {
    d->CursorPos = d->SelectionStart = d->SelectionEnd = std::min(ui.set_cursor, d->BufTextLen);
    ui.set_cursor = -1;
  }
  ui.sel_a = std::min(d->SelectionStart, d->SelectionEnd);
  ui.sel_b = std::max(d->SelectionStart, d->SelectionEnd);
  return 0;
}

// 源串的选区 [sel_a, sel_b) 换成 head + 选区原文 + tail, 光标落在选区原文之后
void splice(TabFactorsState &ui, std::string_view head, std::string_view tail, bool keep_sel) {
  std::string s = ui.expr_buf;
  const size_t b = std::min(static_cast<size_t>(ui.sel_b), s.size()), a = std::min(static_cast<size_t>(ui.sel_a), b);
  const std::string sel = keep_sel ? s.substr(a, b - a) : std::string();
  s.replace(a, b - a, std::string(head) + sel + std::string(tail));
  assert(s.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
  std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", s.c_str());
  ui.sel_a = ui.sel_b = ui.set_cursor = static_cast<int>(a + head.size() + sel.size());
}

// 插入算子: "名(" + [选区] + 余下元位 + 声明的参数 (裸键 = 自由参数, 由 Search 搜; TsConst 的 k 要改成 k=值) + ")". 0 元算子不包选区
void insert_op(TabFactorsState &ui, const fx::OpInfo &o) {
  std::string tail;
  for (int a = 1; a < (fx::nary(o) ? 2 : o.arity); ++a)
    tail += ", ";
  for (std::string_view ps = o.params; !ps.empty();) {
    const size_t e = std::min(ps.find(','), ps.size());
    tail.append(o.arity || !tail.empty() ? ", " : "").append(ps.substr(0, e));
    ps.remove_prefix(std::min(e + 1, ps.size()));
  }
  if (o.arity == 0)
    ui.sel_a = ui.sel_b;
  splice(ui, std::string(o.name) + "(", tail + ")", o.arity > 0);
}

// 插入 ▾ 的弹出列表: 过滤框 + 算子 (本层退化的不列) + 特征
void insert_picker(TabFactorsState &ui, const FeatureTable &ft) {
  if (ImGui::IsWindowAppearing()) {
    ui.pick_buf[0] = '\0';
    ImGui::SetKeyboardFocusHere();
  }
  ImGui::SetNextItemWidth(-FLT_MIN);
  ImGui::InputTextWithHint("##pick", "过滤: 算子名 / 中文名 / 特征 code", ui.pick_buf, sizeof(ui.pick_buf));
  const std::string_view f(ui.pick_buf);
  ImGui::Separator();
  ImGui::TextDisabled("算子");
  for (int i = 0; i < fx::kOpCount; ++i) {
    const fx::OpInfo &o = fx::kOps[i];
    if (fx::layer_ok(o, ft.seg) || (!contains_ci(o.name, f) && !contains_ci(o.c_name, f)))
      continue;
    char label[96];
    std::snprintf(label, sizeof(label), "%s  %s", o.name, o.c_name);
    if (ImGui::Selectable(label)) {
      insert_op(ui, o);
      ImGui::CloseCurrentPopup();
    }
    if (ImGui::IsItemHovered())
      kit::tip("%s\n• 参数 %s", o.note, o.params[0] ? o.params : "无");
  }
  ImGui::TextDisabled("特征");
  for (const FeatureCol &c : ft.x.leaves) {
    if (!c.allowed || !contains_ci(c.code, f))
      continue;
    if (ImGui::Selectable(c.code.c_str())) {
      splice(ui, c.code, {}, false);
      ImGui::CloseCurrentPopup();
    }
  }
}

} // namespace alpha::gui::detail
