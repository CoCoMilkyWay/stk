// Alpha → Factors 页: 3. 表 (显示序 = v.order, sync_factors 已按上帧的排序 / 展开排好; 本帧点了排序当帧重排) + 表头行 (计数 / 编辑器开关 / 过滤气泡)
#include "alpha/gui/tab/factors/Common.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "alpha/app/hub/PortfolioState.hpp"
#include "shared/gui/widget/Widget.hpp"

#include <cstdio>

namespace alpha::gui::detail {

void table(FactorView &v, TabFactorsState &ui, const app::PortfolioState &pui, const FactorViewContext &ctx, const Batch &b) {
  const std::vector<FactorRow> &rows = v.rows;
  const int n_weights = static_cast<int>(std::count_if(rows.begin(), rows.end(), [](const FactorRow &r) { return r.hold_src >= 0; }));
  ImGui::AlignTextToFramePadding(); // 同行有过滤的下拉 / 输入框
  ImGui::TextColored(kit::theme::kAcc, "3. 因子");
  ImGui::SameLine();
  ImGui::Text("%d 因子 / %d 权重 (%d BROKEN)", b.n_files, n_weights, b.broken);
  if (ImGui::IsItemHovered())
    kit::tip("一行一权重; 多权重因子折成一行 (= 在自身 *h 下最好的权重), ▸ 展开\n"
             "• 点行选中 → 选中批量 / Inspect 的对象; Ctrl 点 = 多选, Shift 点 = 片选\n"
             "• 双击行 = 编辑该因子基; 右键 = 编辑 / 复制为新因子 / 删除\n"
             "• 悬停名字 = 表达式卡片; 名字紫 = 在当前组合里 (父行 = 有权重在)\n"
             "• cover%% 后的 … 按钮看全部持有期; Stat 列字色 = 本页截面最差红 → 最好绿");
  ImGui::SameLine();
  if (ImGui::SmallButton(ui.editor_open ? "关编辑器" : "编辑器"))
    ui.editor_open = !ui.editor_open;
  if (ImGui::IsItemHovered())
    kit::tip("因子编辑器 (浮动窗口; 关了即清空): 写新因子基; 编辑已有的 = 双击表格行 / 右键");

  // ---- 过滤 (同一行): [字段 ▾] [≥ / ≤] [值] [+] 气泡… (点气泡 = 删; 改了当帧重排, 任务落盘) ----
  {
    FactorFilter &d = ui.filter_draft;
    bool changed = false;
    ImGui::SameLine();
    ImGui::TextDisabled("| 过滤");
    if (ImGui::IsItemHovered())
      kit::tip("全部条件都过的权重行在前, 其余暗灰排在后面 (值取当前 Hold, 无值的行不过; 两段各自按排序); 一条一个气泡, 点气泡删掉\n"
               "• 多权重因子: 过的权重和过滤掉的权重各在一段折一行, 展开只列本段的\n"
               "• Run / Search / 删除 全部 只对过了的; 选中 照选中, 不看过滤; 都按表的显示序做");
    ImGui::SameLine();
    ImGui::SetNextItemWidth(kit::em(5.0f));
    if (ImGui::BeginCombo("##filter_field", d.field.c_str())) {
      for (const FilterField &f : kFilterFields) {
        if (ImGui::Selectable(f.name, d.field == f.name))
          d.field = f.name;
        if (ImGui::IsItemHovered())
          kit::tip("%s", filter_desc(f));
      }
      ImGui::EndCombo();
    }
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button(d.ge ? "≥##filter_op" : "≤##filter_op", ImVec2(ImGui::GetFrameHeight(), 0)))
      d.ge = !d.ge;
    ImGui::SameLine(0.f, 2.f);
    ImGui::SetNextItemWidth(kit::em(4.5f));
    ImGui::InputDouble("##filter_v", &d.v, 0.0, 0.0, "%g"); // InputScalar 不收 EnterReturnsTrue: 回车 = 本帧因回车失活
    const bool enter = ImGui::IsItemDeactivated() && (ImGui::IsKeyPressed(ImGuiKey_Enter) || ImGui::IsKeyPressed(ImGuiKey_KeypadEnter));
    ImGui::SameLine(0.f, 2.f);
    if (ImGui::Button("+##filter_add") || enter) {
      ui.filters.push_back(d);
      changed = true;
    }
    if (ImGui::IsItemHovered())
      kit::tip("加这一条 (值框里回车同)");
    ImGui::PushStyleVar(ImGuiStyleVar_FrameRounding, ImGui::GetFrameHeight() * 0.5f);
    ImGui::PushStyleColor(ImGuiCol_Button, kit::theme::fade(kit::theme::kGrab, 0.35f));
    for (size_t i = 0; i < ui.filters.size(); ++i) {
      const FactorFilter &x = ui.filters[i];
      char label[64];
      std::snprintf(label, sizeof(label), "%s %s %g  ×##chip%zu", x.field.c_str(), x.ge ? "≥" : "≤", x.v, i);
      ImGui::SameLine();
      if (ImGui::SmallButton(label)) {
        ui.filters.erase(ui.filters.begin() + static_cast<std::ptrdiff_t>(i));
        changed = true;
        break;
      }
      if (ImGui::IsItemHovered())
        kit::tip("点击删掉这一条");
    }
    ImGui::PopStyleColor();
    ImGui::PopStyleVar();
    if (!ui.filters.empty()) {
      ImGui::SameLine();
      ImGui::TextDisabled("过 %zu / %d 因子", b.all_files.size(), b.n_files);
    }
    if (changed) {
      ui.filters_dirty = true;
      build_order(v, ui, ctx);
    }
  }

  // 行号跟随快照, 不跟随启动后的重排、展开或折叠。
  std::vector<const app::OosBatch::Entry *> oos;
  if (ui.oos) {
    oos.resize(rows.size());
    const size_t done = ui.oos->done.load(std::memory_order_acquire);
    for (size_t i = 0; i < done; ++i) {
      const auto &entry = ui.oos->order[i];
      oos[entry.idx] = &entry;
    }
  }
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, ImVec2(4.0f, 2.0f));
  if (ImGui::BeginTable("FactorTable", kColN,
                        ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_BordersInnerH | ImGuiTableFlags_BordersOuterH | ImGuiTableFlags_ScrollY | ImGuiTableFlags_ScrollX |
                            ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings,
                        ImVec2(0, 0))) {
    for (const ColInfo &c : kCols) // 列宽不可调, 每帧贴合内容; 默认排序 = mono 降序 (= TabFactorsState 初值)
      ImGui::TableSetupColumn(c.name, ImGuiTableColumnFlags_WidthFixed | (c.sortable ? 0 : ImGuiTableColumnFlags_NoSort) |
                                          (c.id == kColOos && !ui.oos ? ImGuiTableColumnFlags_Disabled : 0) |
                                          (c.id == kColMono ? ImGuiTableColumnFlags_DefaultSort | ImGuiTableColumnFlags_PreferSortDescending : 0));
    ImGui::TableSetupScrollFreeze(0, 1);
    kit::head_row(static_cast<int>(std::size(kCols)), [&](int i) {
      const ColInfo &c = kCols[i];
      if (c.id == kColOos && !ui.oos)
        return kit::Head{""};
      return kit::Head{c.name, col_tip(c.id).c_str(), c.stat() ? group_bg(metric(c.metric).group) : 0, c.fmt != nullptr};
    });
    if (const kit::SheetSort so = kit::sheet_sort(); so != ui.sort) {
      ui.sort = so;
      build_order(v, ui, ctx);
    }
    const auto is_picked = [&](const std::string &key) { return contains(v.picked, key); };
    // 当前组合里本池本层的权重: 父行看文件, 其余看 (文件, 具体串)
    const auto in_folio = [&](const FactorRow &r, RowKind kind) {
      return std::ranges::any_of(pui.entries, [&](const portfolios::PortfolioEntry &e) {
        return e.pool == ctx.pool && e.lv == ctx.lv && e.file == r.file && (kind == RowKind::Parent || e.expr == r.expr);
      });
    };
    // Stat 列的本页截面值域: 过了过滤的行在当前 Hold 下的值 (过滤掉的 / ≠scope 的灰行不计); 数值列本帧最宽: 全部显示行 + 表头
    std::array<Spread, kColN> spread;
    std::array<float, kColN> cw{};
    for (const ColInfo &c : kCols)
      if (c.fmt)
        cw[c.id] = ImGui::CalcTextSize(c.name).x;
    for (const Shown &s : v.order) {
      const FactorRow &r = rows[static_cast<size_t>(s.idx)];
      const HS *h = hold_of(r, b.hold);
      for (const ColInfo &c : kCols)
        if (c.fmt)
          cw[c.id] = std::max(cw[c.id], ImGui::CalcTextSize(num_text(c.id, r, h).s).x);
      if (s.out || !h || !scope_matches(r, ctx))
        continue;
      for (const ColInfo &c : kCols)
        if (c.stat() && has_value(*h, metric(c.metric)))
          spread[c.id].add(metric(c.metric).get(*h, r));
    }

    const int scroll_at = ui.scroll_anchor ? v.at(v.anchor) : -1; // 藏在折叠父行里 → 滚到父行
    ui.scroll_anchor = false;
    for (size_t oi = 0; oi < v.order.size(); ++oi) {
      const auto [idx, kind, out] = v.order[oi];
      const FactorRow &r = rows[static_cast<size_t>(idx)];
      const HS *h = hold_of(r, b.hold);
      const bool editing = kind != RowKind::Child && ui.edit_file == r.file;
      const bool folio = in_folio(r, kind);
      const bool anchored = v.anchor == r.key;
      // 折叠的父行: 选中的权重藏在里面 → 父行也亮 (点它 = 换成选中代表权重)
      const bool lit = kind == RowKind::Parent ? contains(b.picked_files, r.file) : is_picked(r.key);
      ImGui::TableNextRow();
      ImGui::TableSetColumnIndex(0);
      if (static_cast<int>(oi) == scroll_at)
        ImGui::SetScrollHereY(0.5f);
      ImGui::PushID(static_cast<int>(oi));
      // 整行可点 (先提交, AllowOverlap 让格内按钮盖在上面): 单击 = 只选本行 (成为锚点 → Inspect 页的对象, Hold 随之切到它搜出来的持有期),
      // 再点唯一选中的行 → 取消; Ctrl = 本行进出 (进 = 成为锚点; 出的是锚点 → 锚点退到最后选的); Shift = 锚点到本行片选, 锚点不动 (同按 Ctrl = 并进已选);
      // 双击 = 编辑该因子基 (选中留在首击的结果); 右键 = 编辑 / 复制为新因子 / 删除
      const ImVec2 cell_pos = ImGui::GetCursorPos();
      if (ImGui::Selectable("##row", lit, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowOverlap | ImGuiSelectableFlags_AllowDoubleClick)) {
        const ImGuiIO &io = ImGui::GetIO();
        if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left)) {
          load_factor(ui, r, true);
        } else if (const int from = io.KeyShift ? v.at(v.anchor) : -1; from >= 0) {
          if (!io.KeyCtrl)
            v.picked = {v.anchor};
          for (size_t i = std::min(static_cast<size_t>(from), oi); i <= std::max(static_cast<size_t>(from), oi); ++i)
            if (const std::string &k = rows[static_cast<size_t>(v.order[i].idx)].key; !is_picked(k))
              v.picked.push_back(k);
        } else if (io.KeyCtrl) {
          if (const auto it = std::find(v.picked.begin(), v.picked.end(), r.key); it == v.picked.end()) {
            v.picked.push_back(r.key);
            v.anchor = r.key;
          } else {
            v.picked.erase(it);
            if (anchored)
              v.anchor = v.picked.empty() ? std::string{} : v.picked.back();
          }
        } else {
          const bool only = anchored && v.picked.size() == 1;
          v.anchor = only ? std::string{} : r.key;
          v.picked = only ? std::vector<std::string>{} : std::vector<std::string>{r.key};
        }
      }
      if (ImGui::BeginPopupContextItem("##row_menu")) {
        ImGui::TextDisabled("%s", r.file.c_str());
        ImGui::Separator();
        if (ImGui::MenuItem("编辑"))
          load_factor(ui, r, true);
        if (ImGui::MenuItem("复制为新因子"))
          load_factor(ui, r, false);
        if (ImGui::MenuItem("删除", nullptr, false, !b.busy)) {
          ui.del_files = {r.file};
          ui.popup = Popup::Delete;
        }
        ImGui::EndPopup();
      }
      ImGui::SetCursorPos(cell_pos);
      // 整行标灰: 过滤掉的 / 统计不是当前池算的
      const bool stale = out || (r.has_stat && !scope_matches(r, ctx));
      if (stale)
        ImGui::PushStyleVar(ImGuiStyleVar_Alpha, ImGui::GetStyle().Alpha * 0.4f);
      for (int c = 0; c < kColN; ++c) {
        ImGui::TableSetColumnIndex(c);
        if (c == kColOos) {
          if (ui.oos)
            oos_cell(oos[static_cast<size_t>(idx)], *ui.oos);
          continue;
        }
        if (const ColInfo &ci = kCols[c]; ci.fmt) {
          std::optional<ImVec4> color;
          if (ci.stat()) {
            const Metric &m = metric(ci.metric);
            ImGui::TableSetBgColor(ImGuiTableBgTarget_CellBg, group_bg(m.group));
            color = spread[c].color(m, h, r);
          }
          num_cell(num_text(ci.id, r, h), cw[c], color);
          if (ci.id == kColTime && r.has_stat && ImGui::IsItemHovered())
            time_tip(r);
          continue;
        }
        if (c == kColNameEn && kind == RowKind::Parent) { // 展开 / 折叠箭头 (多权重文件)
          const auto it = std::find(ui.expanded.begin(), ui.expanded.end(), r.file);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(0.0f, 0.0f));
          if (ImGui::ArrowButton("##exp", it != ui.expanded.end() ? ImGuiDir_Down : ImGuiDir_Right)) {
            if (it != ui.expanded.end())
              ui.expanded.erase(it);
            else
              ui.expanded.push_back(r.file);
          }
          ImGui::PopStyleVar();
          ImGui::SameLine(0, 2);
        }
        if (c == kColType && kind != RowKind::Child && !r.tmpl.empty()) { // 收益口径按钮: 点 → 确认弹窗 (EndTable 后开)
          ImGui::BeginDisabled(b.busy);
          ImGui::PushStyleVar(ImGuiStyleVar_FramePadding, ImVec2(2.0f, 0.0f));
          if (ImGui::SmallButton(factor::stat::ret_name(r.ret))) {
            ui.popup = Popup::Ret;
            ui.ret_file = r.file;
            ui.ret_from = r.ret;
          }
          ImGui::PopStyleVar();
          ImGui::EndDisabled();
          continue;
        }
        fixed_cell(static_cast<Col>(c), r, ctx, editing, folio, kind, b.hold);
      }
      if (stale)
        ImGui::PopStyleVar();
      ImGui::PopID();
    }
    ImGui::EndTable();
  }
  ImGui::PopStyleVar();
}

} // namespace alpha::gui::detail
