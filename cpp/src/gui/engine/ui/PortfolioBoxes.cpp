// 组合小框 + 当前组合的载入 / 存盘 — 见头文件
#include "gui/engine/ui/PortfolioBoxes.hpp"
#include "gui/engine/Table.hpp" // hold_desc

#include "features/Storage/FeatureLib.hpp" // pool_def: 池显示名
#include "gui/Tasks.hpp"                   // StatusColor
#include "gui/util/Chart.hpp"              // kHead
#include "gui/util/Tip.hpp"
#include "imgui.h"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

namespace GUI::Engine {

namespace {

constexpr ImGuiTableFlags kTableFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_RowBg | ImGuiTableFlags_BordersInnerV | ImGuiTableFlags_ScrollY | ImGuiTableFlags_NoSavedSettings;

// 条目的池显示名: 去重 (首现序), "/" 连
std::string pools_of(const std::vector<PortfolioEntry> &es) {
  std::vector<std::string> seen;
  for (const PortfolioEntry &e : es)
    if (std::find(seen.begin(), seen.end(), e.pool) == seen.end())
      seen.push_back(e.pool);
  std::string s;
  for (const std::string &p : seen)
    s += (s.empty() ? "" : "/") + pool_def(p).name_cn;
  return s;
}
// 条目的因子名: 中文名; 空 (未解析 / 失效) → 文件名主干
std::string cn_or_stem(const PortfolioEntry &e, const std::string &name_cn) { return name_cn.empty() ? std::filesystem::path(e.file).stem().string() : name_cn; }
// 第 i 条的解析结果 (items 落后于 entries → nullptr)
const PortfolioItem *item_of(const PortfolioUIState &ui, size_t i) {
  return ui.items.size() == ui.entries.size() && ui.items[i].e.key() == ui.entries[i].key() ? &ui.items[i] : nullptr;
}
// 条目 e 是 (pool, lv) 下 Factors 表的行 r 那个权重
bool same_weight(const PortfolioEntry &e, const FactorRow &r, const std::string &pool, FactorLevelId lv) {
  return e.pool == pool && e.lv == lv && e.file == r.file && e.expr == r.expr;
}
// 小表表头行: 铺表头底色 (首格放按钮, 不走 TableHeader)
void header_row() {
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, ImGui::GetColorU32(ImGuiCol_TableHeaderBg));
}
void head_cell(int c, const char *name, const char *tip_text) {
  ImGui::TableSetColumnIndex(c);
  ImGui::TextUnformatted(name);
  if (ImGui::IsItemHovered())
    tip("%s", tip_text);
}

void load_current(PortfolioUIState &ui) {
  ui.entries = ui.name.empty() ? std::vector<PortfolioEntry>{} : LoadPortfolio(ui.name);
  ui.items.clear();
  ++ui.items_gen;
  ui.sel = -1;
  ui.view_key.clear(); // 条目选中重新跟 Factors 表高光行
  ++ui.content_gen;
}
// 重列目录, 选 want (不在 → 第一个 / 无) 并载入
void relist(PortfolioUIState &ui, const std::string &want) {
  ui.names = ListPortfolios();
  ui.pools.clear();
  ui.sizes.clear();
  for (const std::string &n : ui.names) {
    const std::vector<PortfolioEntry> es = LoadPortfolio(n);
    ui.pools.push_back(pools_of(es));
    ui.sizes.push_back(es.size());
  }
  ui.name = std::find(ui.names.begin(), ui.names.end(), want) != ui.names.end() ? want : ui.names.empty() ? std::string{}
                                                                                                          : ui.names.front();
  ui.edit = -1;
  load_current(ui);
}
void save_current(PortfolioUIState &ui) {
  assert(!ui.name.empty());
  SavePortfolio(ui.name, ui.entries);
  const auto at = std::find(ui.names.begin(), ui.names.end(), ui.name);
  assert(at != ui.names.end());
  const size_t i = static_cast<size_t>(at - ui.names.begin());
  ui.pools[i] = pools_of(ui.entries);
  ui.sizes[i] = ui.entries.size();
  ui.items.clear();
  ++ui.items_gen;
  ++ui.content_gen;
}

// ---- 小框 1: 组合小表 ----
void portfolio_box(PortfolioUIState &ui) {
  if (!ImGui::BeginTable("##pf_names", 3, kTableFlags))
    return;
  const float em = ImGui::GetFontSize();
  ImGui::TableSetupScrollFreeze(0, 1);
  ImGui::TableSetupColumn("组合", ImGuiTableColumnFlags_WidthStretch);
  ImGui::TableSetupColumn("池", ImGuiTableColumnFlags_WidthFixed, em * 5.0f);
  ImGui::TableSetupColumn("因子", ImGuiTableColumnFlags_WidthFixed, em * 2.0f);
  header_row();
  ImGui::TableSetColumnIndex(0);
  if (ui.confirm_delete) {
    ImGui::TextColored(StatusColor(TaskStatus::Kind::Warn), "删除 %s?", ui.name.c_str());
    ImGui::SameLine();
    if (ImGui::SmallButton("Yes")) {
      DeletePortfolio(ui.name);
      relist(ui, "");
      ui.confirm_delete = false;
    }
    ImGui::SameLine();
    if (ImGui::SmallButton("No"))
      ui.confirm_delete = false;
  } else {
    ImGui::TextColored(kHead, "Portfolio (%zu)", ui.names.size());
    if (ImGui::IsItemHovered()) // 组合内容 = output/market/portfolios/<name>.json, 改了即存; 选哪个只在内存
      tip("组合 (改动即存盘; Market → NAV 画当前组合的曲线)\n• 点行 = 选为当前组合\n• 双击名 = 改名");
    ImGui::SameLine();
    ImGui::BeginDisabled(ui.edit >= 0);
    if (ImGui::SmallButton("New")) {
      ui.edit = static_cast<int>(ui.names.size());
      ui.name_buf[0] = '\0';
      ui.edit_focus = true;
    }
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("新建空组合: 末行输入名字回车 (仅 [A-Za-z0-9_], 不与已有重名; Esc / 点开 = 弃)");
    ImGui::SameLine();
    ImGui::BeginDisabled(ui.name.empty());
    if (ImGui::SmallButton("Del"))
      ui.confirm_delete = true;
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      tip("删除当前组合 (表头确认)");
  }
  head_cell(1, "池", "条目的池显示名");
  head_cell(2, "因子", "条目数");

  std::optional<std::string> commit; // 就地编辑回车定的名字 (表画完再落: 落了要重列目录)
  const int n_names = static_cast<int>(ui.names.size());
  for (int i = 0; i < n_names + (ui.edit == n_names); ++i) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::PushID(i);
    if (i == ui.edit) {
      const std::string nm = ui.name_buf;
      const bool ok = ValidFactorName(nm) && (std::find(ui.names.begin(), ui.names.end(), nm) == ui.names.end() || (i < n_names && nm == ui.names[static_cast<size_t>(i)]));
      if (ui.edit_focus) {
        ImGui::SetKeyboardFocusHere();
        ui.edit_focus = false;
      }
      if (!ok)
        ImGui::PushStyleColor(ImGuiCol_Text, StatusColor(TaskStatus::Kind::Error));
      ImGui::SetNextItemWidth(-FLT_MIN);
      const bool enter = ImGui::InputTextWithHint("##pf_edit", i < n_names ? "新名" : "新组合名", ui.name_buf, sizeof(ui.name_buf),
                                                  ImGuiInputTextFlags_EnterReturnsTrue | ImGuiInputTextFlags_CharsNoBlank | ImGuiInputTextFlags_AutoSelectAll);
      if (!ok)
        ImGui::PopStyleColor();
      if (ImGui::IsItemHovered())
        tip("仅 [A-Za-z0-9_], 不与已有重名; 回车定, Esc / 点开 = 弃");
      if (enter && ok)
        commit = nm;
      else if (enter) // 名字不合: 留在框里
        ui.edit_focus = true;
      else if (ImGui::IsItemDeactivated())
        ui.edit = -1;
    } else {
      const std::string &nm = ui.names[static_cast<size_t>(i)];
      if (ImGui::Selectable(nm.c_str(), nm == ui.name, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowDoubleClick)) {
        if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && ui.edit < 0) {
          ui.edit = i;
          std::snprintf(ui.name_buf, sizeof(ui.name_buf), "%s", nm.c_str());
          ui.edit_focus = true;
        } else if (nm != ui.name) {
          ui.name = nm;
          load_current(ui);
          ui.confirm_delete = false;
        }
      }
      if (ImGui::IsItemHovered())
        tip("%s\n• 池 %s · %zu 条\n• 点 = 选为当前组合; 双击 = 改名", nm.c_str(), ui.pools[static_cast<size_t>(i)].empty() ? "-" : ui.pools[static_cast<size_t>(i)].c_str(),
            ui.sizes[static_cast<size_t>(i)]);
    }
    if (i < n_names) {
      ImGui::TableSetColumnIndex(1);
      if (const std::string &p = ui.pools[static_cast<size_t>(i)]; p.empty())
        ImGui::TextDisabled("-");
      else
        ImGui::TextUnformatted(p.c_str());
      ImGui::TableSetColumnIndex(2);
      ImGui::Text("%zu", ui.sizes[static_cast<size_t>(i)]);
    }
    ImGui::PopID();
  }
  ImGui::EndTable();

  if (!commit)
    return;
  std::string want = *commit;
  if (ui.edit == n_names) {
    SavePortfolio(*commit, {});
  } else {
    const std::string &old = ui.names[static_cast<size_t>(ui.edit)];
    if (old != ui.name) // 改的不是当前组合 → 当前不动
      want = ui.name;
    if (*commit != old) {
      [[maybe_unused]] const bool ok = RenamePortfolio(old, *commit);
      assert(ok && "重名已在输入处排除");
    }
  }
  relist(ui, want);
}

// ---- 小框 2: 当前组合的条目小表; 返回本帧点选的条目 (−1 = 无) ----
int factors_box(PortfolioUIState &ui, const FactorRow *view_row, const std::string &pool, FactorLevelId lv, HoldId hold, int m, int n) {
  // 选中跟 Factors 表高光行: 高光行变了 → 选它那个权重的条目 (已选的就是 → 不动; 不在组合里 → 不选)
  if (std::string vk = view_row ? pool + "|" + factor_level(lv).name + "|" + view_row->key : std::string(); vk != ui.view_key) {
    ui.view_key = std::move(vk);
    const int ne = static_cast<int>(ui.entries.size());
    const auto hit = [&](int i) { return view_row && same_weight(ui.entries[static_cast<size_t>(i)], *view_row, pool, lv); };
    if (!(ui.sel >= 0 && ui.sel < ne && hit(ui.sel))) {
      ui.sel = -1;
      for (int i = 0; i < ne && ui.sel < 0; ++i)
        if (hit(i))
          ui.sel = i;
    }
  }
  if (!ImGui::BeginTable("##pf_list", 4, kTableFlags))
    return -1;
  const float em = ImGui::GetFontSize(); // 数值三列定宽, 余下给名字
  ImGui::TableSetupScrollFreeze(0, 1);
  ImGui::TableSetupColumn("因子", ImGuiTableColumnFlags_WidthStretch);
  ImGui::TableSetupColumn("周期", ImGuiTableColumnFlags_WidthFixed, em * 3.0f);
  ImGui::TableSetupColumn("容量", ImGuiTableColumnFlags_WidthFixed, em * 4.5f);
  ImGui::TableSetupColumn("换手", ImGuiTableColumnFlags_WidthFixed, em * 3.0f);
  header_row();
  ImGui::TableSetColumnIndex(0);
  ImGui::TextColored(kHead, "Factors (%zu)", ui.entries.size());
  if (ImGui::IsItemHovered())
    tip("当前组合的条目: 中文名 (未解析 / 失效 = 文件名); 红 = 失效\n• 点条目 = Factors 表里选中该权重 (本池本层的)");
  ImGui::SameLine();
  const bool row_ok = view_row && view_row->error.empty() && !view_row->expr.empty();
  const PortfolioEntry add = row_ok ? PortfolioEntry{pool, lv, view_row->file, view_row->expr, hold, m, n} : PortfolioEntry{};
  const bool dup = row_ok && std::ranges::any_of(ui.entries, [&](const PortfolioEntry &x) { return x.key() == add.key(); });
  ImGui::BeginDisabled(ui.name.empty() || !row_ok || hold <= 0 || m < 0 || dup);
  if (ImGui::SmallButton("Add")) {
    ui.entries.push_back(add);
    save_current(ui);
    ui.sel = static_cast<int>(ui.entries.size()) - 1;
  }
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
    if (ui.name.empty())
      tip("先在左框新建 / 选一个组合");
    else if (!row_ok)
      tip("先在表格里点一行");
    else if (dup)
      tip("%s (Hold %s) 已在组合里", view_row->key.c_str(), hold_name(hold).c_str());
    else if (m < 0)
      tip("%s 在 Hold %s 下没有有效的缓冲本 (日均持仓 ≥ %.0f 只), 定不了实盘的进 / 出线", view_row->key.c_str(), hold_name(hold).c_str(), kBufMinHold);
    else
      tip("把 %s 加进组合 (持有期 = 当前 Hold %s; 实盘进 / 出线 = 缓冲热力图最优格: 前 %g%% · N %g)", view_row->key.c_str(), hold_name(hold).c_str(),
          factor::stat::kBufRatios[m] * 100, factor::stat::buf_n(n));
  }
  ImGui::SameLine();
  const bool sel_ok = ui.sel >= 0 && ui.sel < static_cast<int>(ui.entries.size());
  ImGui::BeginDisabled(!sel_ok);
  if (ImGui::SmallButton("Del##pf_item")) {
    ui.entries.erase(ui.entries.begin() + ui.sel);
    save_current(ui);
    ui.sel = -1;
  }
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
    tip("从组合里移除选中的条目");
  head_cell(1, "周期", "预测周期 = 加入时的持有期 (Hold)");
  ImGui::TableSetColumnIndex(2);
  {
    double cap = 0;
    size_t lack = 0;
    for (size_t i = 0; i < ui.entries.size(); ++i)
      if (const PortfolioItem *it = item_of(ui, i); it && it->cap)
        cap += *it->cap;
      else
        ++lack;
    ImGui::Text("容量 %.0f%s", cap, lack ? "+" : "");
    if (ImGui::IsItemHovered())
      tip("容量 = 缓冲本 (加入时的最优格) 的日均持仓只数; 表头 = 各条目之和 (只, 不去重)%s", lack ? "\n• + = 有条目没有统计 (失效 / 未 Run), 未计入" : "");
  }
  head_cell(3, "换手", "预期年换手 (倍, 单边) = 同一缓冲本");

  int picked = -1;
  for (size_t i = 0; i < ui.entries.size(); ++i) {
    const PortfolioEntry &e = ui.entries[i];
    const PortfolioItem *it = item_of(ui, i);
    const bool bad = it && !it->missing.empty();
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    if (bad)
      ImGui::PushStyleColor(ImGuiCol_Text, StatusColor(TaskStatus::Kind::Error));
    const std::string label = cn_or_stem(e, it ? it->name_cn : std::string()) + "##pfe" + std::to_string(i);
    if (ImGui::Selectable(label.c_str(), ui.sel == static_cast<int>(i), ImGuiSelectableFlags_SpanAllColumns)) {
      ui.sel = ui.sel == static_cast<int>(i) ? -1 : static_cast<int>(i);
      picked = ui.sel;
    }
    if (ImGui::IsItemHovered())
      tip("%s / %s  %s  %s\n"
          "• %s\n"
          "• 实盘进 / 出线: 前 %g%% · N %g\n"
          "• 规范串 %s%s%s",
          pool_def(e.pool).name_cn.c_str(), factor_level(e.lv).name, e.file.c_str(), it ? it->name_cn.c_str() : "", hold_desc(e.hold, e.lv).c_str(),
          factor::stat::kBufRatios[e.m] * 100, factor::stat::buf_n(e.n), e.expr.c_str(), bad ? "\n• 失效: " : "", bad ? it->missing.c_str() : "");
    ImGui::TableSetColumnIndex(1);
    ImGui::TextUnformatted(hold_name(e.hold).c_str());
    ImGui::TableSetColumnIndex(2);
    if (it && it->cap)
      ImGui::Text("%.0f", *it->cap);
    else
      ImGui::TextDisabled("-");
    ImGui::TableSetColumnIndex(3);
    if (it && it->turn)
      ImGui::Text("%.0fx", *it->turn);
    else
      ImGui::TextDisabled("-");
    if (bad)
      ImGui::PopStyleColor();
  }
  ImGui::EndTable();
  return picked;
}

} // namespace

std::string EntryLabel(const PortfolioEntry &e, const std::string &name_cn) { return cn_or_stem(e, name_cn) + " (" + hold_name(e.hold) + ")"; }

void SyncPortfolioList(PortfolioUIState &ui) {
  if (ui.listed)
    return;
  ui.listed = true;
  relist(ui, ui.name);
}

int RenderPortfolioBoxes(PortfolioUIState &ui, const FactorRow *view_row, const std::string &pool, FactorLevelId lv, HoldId hold, int m, int n) {
  constexpr ImVec2 kPad(4.0f, 2.0f); // 两框内边距 (紧凑)
  const float h = 3.0f * ImGui::GetFrameHeightWithSpacing() - ImGui::GetStyle().ItemSpacing.y + 2.0f * kPad.y;
  const auto box = [&](const char *id, float w) {
    ImGui::PushStyleVar(ImGuiStyleVar_WindowPadding, kPad);
    ImGui::BeginChild(id, ImVec2(w, h), ImGuiChildFlags_Borders, ImGuiWindowFlags_NoScrollbar);
    ImGui::PopStyleVar();
  };
  box("##pf_box", kPortfolioBoxW[0]);
  portfolio_box(ui);
  ImGui::EndChild();
  ImGui::SameLine();
  box("##pf_items", kPortfolioBoxW[1]);
  const int picked = factors_box(ui, view_row, pool, lv, hold, m, n);
  ImGui::EndChild();
  return picked;
}

} // namespace GUI::Engine
