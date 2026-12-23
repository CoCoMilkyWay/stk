// Alpha → Factors 页: 2. 因子编辑器 (浮动窗口; 表头行的 编辑器 开关, 关了即清空): 源串手写 → 每帧解析 (规范串 / 口径 / 是否模板) → 着色树卡片
//   添加模式: Add 新文件 (名 / 规范串查重, 重了弹窗不加); 编辑模式 (双击行 / 右键 编辑): Save 覆盖 (弹窗确认) / 删除 (弹窗确认); 插入 ▾ = 打字的捷径 (算子 / 特征)
#include "alpha/engine/factors/model/Table.hpp"
#include "alpha/gui/tab/factors/Common.hpp"
#include "alpha/gui/widget/ExprCard.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "shared/gui/widget/Widget.hpp"

#include <cstdio>

namespace alpha::gui::detail {

Parsed parse_expr(const TabFactorsState &ui, const FeatureTable &ft) {
  Parsed ps;
  const std::string_view src(ui.expr_buf);
  ps.blank = std::all_of(src.begin(), src.end(), fx::is_space);
  if (!ps.blank && !ft.parse_template(src, ps.expr, ps.frame, ps.err))
    ps.expr = {};
  return ps;
}

void load_factor(TabFactorsState &ui, const FactorRow &r, bool edit) {
  const std::string e = !r.tmpl.empty() ? expr_pretty(r.tmpl) : r.expr_raw;
  assert(e.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
  std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", e.c_str());
  std::snprintf(ui.name_buf, sizeof(ui.name_buf), "%s%s", r.name_en.c_str(), edit ? "" : "_copy");
  std::snprintf(ui.name_cn_buf, sizeof(ui.name_cn_buf), "%s", r.name_cn.c_str());
  std::snprintf(ui.note_buf, sizeof(ui.note_buf), "%s", r.note.c_str());
  ui.edit_file = edit ? r.file : std::string();
  ui.sel_a = ui.sel_b = static_cast<int>(e.size());
  ui.editor_open = true;
  ui.add_msg.clear();
}

void clear_inputs(TabFactorsState &ui) {
  ui.expr_buf[0] = ui.name_buf[0] = ui.name_cn_buf[0] = ui.note_buf[0] = '\0';
  ui.sel_a = ui.sel_b = 0;
}

void editor(TabFactorsState &ui, const std::vector<FactorRow> &rows, const FactorViewContext &ctx, const Batch &b, const Parsed &ps, std::optional<app::FactorsSpec> &act) {
  const FeatureTable &ft = *ctx.ft;
  const std::string &canon = ps.expr.canon;
  // 编辑中文件的首行 (模板 / 名字 / note 文件级, 任一行都一样); 重扫完没了 (外部删了) → 自动回添加模式 (忙时 rows 可能还是旧的, 不判)
  const auto file_it = std::find_if(rows.begin(), rows.end(), [&](const FactorRow &r) { return !ui.edit_file.empty() && r.file == ui.edit_file; });
  const FactorRow *edit_row = file_it == rows.end() ? nullptr : &*file_it;
  if (!edit_row && !b.busy)
    ui.edit_file.clear();
  if (ui.editor_open) {
    const float em = ImGui::GetFontSize();
    ImGui::SetNextWindowSize(ImVec2(em * 52, em * 36), ImGuiCond_FirstUseEver);
    if (ImGui::Begin("因子编辑###factor_editor", &ui.editor_open)) {
      // 两个名字: 非空且不合法 → 红字 (InputText 会改 buf, push/pop 必须用同一个判断结果)
      const auto name_input = [](const char *id, const char *hint, char *buf, size_t size, bool (*valid)(std::string_view), float width, ImGuiInputTextFlags flags) {
        const bool red = buf[0] != '\0' && !valid(buf);
        if (red)
          ImGui::PushStyleColor(ImGuiCol_Text, kit::status_color(state::TaskStatus::Kind::Error));
        ImGui::SetNextItemWidth(width);
        ImGui::InputTextWithHint(id, hint, buf, size, flags);
        if (red)
          ImGui::PopStyleColor();
      };
      name_input("##name", "name_en (必填, 文件名)", ui.name_buf, sizeof(ui.name_buf), valid_factor_name, em * 12, ImGuiInputTextFlags_CharsNoBlank);
      if (ImGui::IsItemHovered())
        kit::tip("文件名: 仅 [A-Za-z0-9_], ≤63 字符");
      ImGui::SameLine();
      name_input("##name_cn", "name_cn (必填)", ui.name_cn_buf, sizeof(ui.name_cn_buf), valid_factor_name_cn, em * 9, ImGuiInputTextFlags_None);
      if (ImGui::IsItemHovered())
        kit::tip("中文名: 汉字 / ASCII 字母数字 / #, 1..10 字");
      ImGui::SameLine();
      ImGui::SetNextItemWidth(-FLT_MIN);
      ImGui::InputTextWithHint("##note", "note (可选: 一句话说明, 落文件 note 键)", ui.note_buf, sizeof(ui.note_buf));

      ImGui::AlignTextToFramePadding();
      ImGui::TextDisabled("表达式");
      if (ImGui::IsItemHovered())
        kit::tip("前缀函数式, 空白随意 (可换行缩进, Tab 输入缩进)\n"
                 "• 根须是归一算子: CsRank / CsNormRank / CsZ (截面) 或 TsRankRoll (时序)\n"
                 "• 特征写全名 档.层.列; 参数在序列元之后: d=30, k=0.1, h=t1, w=[1, -0.5]\n"
                 "• 参数一律写裸键 d / k / k2 / w, 全部交给 Search (例外: TS 根的 d / h / TsConst 的 k 写数字); d:名 = 同名各处同一个搜索维\n"
                 "• 同一写法出现多处须复用: $名 = 子式; … ; 根式 (先定义后引用, 名引用 ≥ 2 处; 各处的裸键各自搜, 要同值写 键:名)\n"
                 "• 算子至多 %d 个 (复用的只计一次)\n"
                 "• 改已有因子基的模板会丢掉它在各池的权重",
                 factor::kMaxOps);
      ImGui::SameLine();
      if (ImGui::Button("插入 ▾"))
        ImGui::OpenPopup("##insert");
      if (ImGui::IsItemHovered())
        kit::tip("选算子 / 特征插到光标处; 有选区时算子包住选区 (选区成为第一元)\n算子带齐元位与参数 (裸键 = 自由参数)");
      ImGui::SetNextWindowSizeConstraints(ImVec2(em * 20, 0.f), ImVec2(std::numeric_limits<float>::max(), em * 24));
      if (ImGui::BeginPopup("##insert")) {
        insert_picker(ui, ft);
        ImGui::EndPopup();
      }
      ImGui::SameLine();
      ImGui::BeginDisabled(canon.empty());
      if (ImGui::Button("整理")) {
        const std::string pretty = expr_pretty(canon);
        assert(pretty.size() < sizeof(ui.expr_buf) && "表达式源串超出编辑框容量");
        std::snprintf(ui.expr_buf, sizeof(ui.expr_buf), "%s", pretty.c_str());
        ui.sel_a = ui.sel_b = static_cast<int>(pretty.size());
      }
      ImGui::EndDisabled();
      if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
        kit::tip("按结构换行缩进 (解析通过才可用; 载入已有因子时同样排好)");
      ImGui::SameLine();
      if (ImGui::Button("新因子")) {
        clear_inputs(ui);
        ui.edit_file.clear();
        ui.add_msg.clear();
      }
      if (ImGui::IsItemHovered())
        kit::tip("清空, 写一个新因子基 (编辑已有的: 双击表格行 / 右键)");
      if (ui.set_cursor >= 0) // 插入后回到文本框, 光标落在插入处 (expr_input_cb)
        ImGui::SetKeyboardFocusHere();
      ImGui::InputTextMultiline("##expr", ui.expr_buf, sizeof(ui.expr_buf), ImVec2(-FLT_MIN, ImGui::GetTextLineHeight() * 10),
                                ImGuiInputTextFlags_AllowTabInput | ImGuiInputTextFlags_WordWrap | ImGuiInputTextFlags_CallbackAlways, expr_input_cb, &ui);
      if (ps.blank) {
        ImGui::TextDisabled("(空) 例: CsRank(TsMeanRoll(bar.1d.amount_day, d))");
      } else if (!ps.err.empty()) {
        ImGui::PushTextWrapPos(0.f);
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Error), "%s", ps.err.c_str());
        ImGui::PopTextWrapPos();
      } else {
        ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Ready), "ok");
        ImGui::SameLine();
        ImGui::TextDisabled("[%s%s]", factor::stat::frame_name(ps.frame), ps.expr.is_template() ? ", 模板" : "");
        if (ImGui::IsItemHovered())
          kit::tip("%s%s", ps.frame == factor::stat::Frame::Cs ? "截面口径: 每期截面排序分 20 组" : "时序口径: 按自身时序分位分 20 组",
                   ps.expr.is_template() ? "\n模板含自由参数: 写入后先 Search" : "");
      }
      kit::begin_panel("##card", kit::Tone::Mid, ImVec2(0.f, -ImGui::GetFrameHeightWithSpacing()), ImGuiWindowFlags_HorizontalScrollbar);
      if (!canon.empty())
        expr_card(canon, true);
      else
        ImGui::TextDisabled("解析通过后这里显示着色树 (悬停算子 / 参数 / 编号看说明)");
      kit::end_panel();

      const std::string new_file = std::string(ui.name_buf) + ".json";
      // 查重: 同名文件 / 同模板规范串的另一文件 (编辑模式下排除自己); 冲突 → Refuse 弹窗, 返回 true
      const auto refused = [&] {
        for (const FactorRow &r : rows) {
          if (edit_row && r.file == edit_row->file)
            continue;
          if (r.file == new_file || (!r.tmpl.empty() && r.tmpl == canon)) {
            ui.popup = Popup::Refuse;
            ui.popup_msg = r.file == new_file ? "已存在同名文件 " + r.file : "与 " + r.file + " 同一模板规范串:\n" + canon;
            return true;
          }
        }
        return false;
      };
      ImGui::BeginDisabled(b.busy || canon.empty() || !valid_factor_name(ui.name_buf) || !valid_factor_name_cn(ui.name_cn_buf));
      if (edit_row) {
        if (kit::primary("保存", kit::btn_size()) && !refused()) {
          // 确认弹窗正文: 列出改动
          std::string &msg = ui.popup_msg;
          msg.clear();
          if (edit_row->tmpl.empty() || edit_row->tmpl != canon)
            msg += "expr: " + (!edit_row->tmpl.empty() ? edit_row->tmpl : edit_row->expr_raw) + "\n   → " + canon + "\n   (各池的权重 / stat 会被丢掉)" + "\n";
          if (edit_row->file != new_file)
            msg += "name_en: " + edit_row->name_en + " → " + ui.name_buf + "\n";
          if (edit_row->name_cn != ui.name_cn_buf)
            msg += "name_cn: " + edit_row->name_cn + " → " + ui.name_cn_buf + "\n";
          if (edit_row->note != ui.note_buf)
            msg += "note: " + edit_row->note + "\n   → " + ui.note_buf + "\n";
          if (msg.empty())
            ui.add_msg = "没有改动";
          else
            ui.popup = Popup::Save;
        }
      } else if (kit::primary("添加", kit::btn_size()) && !refused()) {
        std::string add_err;
        const std::string file = add_factor_file(ctx.dir, ui.name_buf, ui.name_cn_buf, ps.expr, ui.note_buf, add_err);
        if (file.empty()) { // 查重已过仍失败 = 目录被外部改了 (agent 加文件), 重扫即可
          ui.popup = Popup::Refuse;
          ui.popup_msg = add_err + " (目录有外部改动, 已重扫)";
        } else {
          ui.add_msg = "已加 " + file;
          clear_inputs(ui);
        }
        act = app::FactorsSpec{};
      }
      ImGui::EndDisabled();
      if (edit_row) {
        ImGui::SameLine();
        ImGui::BeginDisabled(b.busy);
        if (kit::tone("删除", kit::theme::kBad, kit::btn_size())) {
          ui.del_files = {ui.edit_file};
          ui.popup = Popup::Delete;
        }
        ImGui::EndDisabled();
      }
      if (!ui.add_msg.empty()) {
        ImGui::SameLine();
        ImGui::TextDisabled("%s", ui.add_msg.c_str());
      }
    }
    ImGui::End();
  }
  if (!ui.editor_open) { // 编辑器不留内容: 关了即清空
    clear_inputs(ui);
    ui.edit_file.clear();
    ui.add_msg.clear();
  }
}

// ============================================================================
// 插入捷径: 源串手写, 插入 ▾ 只是打字的捷径 (算子带齐元位与裸键参数, 有选区则包住选区); 合法性全交给每帧 parse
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
