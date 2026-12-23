#include "alpha/gui/widget/PortfolioBoxes.hpp"
#include "alpha/engine/factors/model/Result.hpp" // kBufMinHold
#include "features/engine/store/file/Pools.hpp"
#include "shared/gui/table/Columns.hpp"
#include "shared/gui/theme/Theme.hpp"

#include "imgui.h"
#include "lib/base/text/Format.hpp"
#include "shared/gui/chart/Palette.hpp" // kUp / kDn
#include "shared/gui/table/Sort.hpp"    // sheet_sort / sheet_order: 两表的表头排序
#include "shared/gui/task/Task.hpp"     // status_color
#include "shared/gui/widget/Widget.hpp"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <filesystem>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace alpha::gui {

namespace {

constexpr ImGuiTableFlags kTableFlags = ImGuiTableFlags_SizingFixedFit | ImGuiTableFlags_ScrollY |
                                        ImGuiTableFlags_Sortable | ImGuiTableFlags_SortTristate | ImGuiTableFlags_NoSavedSettings;
constexpr ImVec2 kCellPad(3.0f, 1.0f); // 两表格内边距 (紧凑)

// 池显示名以 "/" 连 (空 = 空)
std::string pools_cn(const std::vector<std::string> &pools) {
  std::string s;
  for (const std::string &p : pools)
    s += (s.empty() ? "" : "/") + features::store::pool_def(p).name_cn;
  return s;
}
// 条目 e 是 (pool, lv) 下 Factors 表的行 r 那个权重
bool same_weight(const portfolios::PortfolioEntry &e, const factors::FactorRow &r, const std::string &pool, factors::FactorLevelId lv) {
  return e.pool == pool && e.lv == lv && e.file == r.file && e.expr == r.expr;
}

// ---- 小表的表头 (排序 = sheet_sort / sheet_order) ----
// 表头行 (首格放标题 + 按钮)
void header_row() {
  ImGui::TableNextRow(ImGuiTableRowFlags_Headers);
  ImGui::TableSetBgColor(ImGuiTableBgTarget_RowBg0, ImGui::GetColorU32(ImGuiCol_TableHeaderBg));
}
// 表头首格: 标题 (可点排序) + 其后盖在表头上的按钮 (光标停在标题之后)
void head_title(const std::string &title, const char *tip_text) {
  ImGui::TableSetColumnIndex(0);
  const ImVec2 p = ImGui::GetCursorScreenPos();
  ImGui::PushStyleColor(ImGuiCol_Text, kit::theme::kAcc);
  ImGui::TableHeader((title + "###title").c_str());
  ImGui::PopStyleColor();
  if (ImGui::IsItemHovered())
    kit::tip("%s", tip_text);
  ImGui::SetCursorScreenPos(ImVec2(p.x + ImGui::CalcTextSize(title.c_str()).x + ImGui::GetStyle().ItemSpacing.x, p.y));
}
// 表头其余各格 (表列 1 起, Columns.hpp head_cell)
void head_rest(std::span<const kit::Head> hs) {
  for (size_t i = 0; i < hs.size(); ++i) {
    ImGui::TableSetColumnIndex(static_cast<int>(i) + 1);
    kit::head_cell(hs[i]);
  }
}
// ---- 小框 1: 组合小表 ----
void portfolio_box(app::PortfolioState &ui) {
  if (!ImGui::BeginTable("##pf_names", 4, kTableFlags))
    return;
  const float em = ImGui::GetFontSize();
  ImGui::TableSetupScrollFreeze(0, 1);
  ImGui::TableSetupColumn("组合", ImGuiTableColumnFlags_WidthStretch);
  ImGui::TableSetupColumn("池", ImGuiTableColumnFlags_WidthFixed, em * 3.8f);
  ImGui::TableSetupColumn("因子", ImGuiTableColumnFlags_WidthFixed, em * 2.25f);
  ImGui::TableSetupColumn("容量", ImGuiTableColumnFlags_WidthFixed, em * 2.25f);
  header_row();
  if (!ui.del_name.empty()) {
    ImGui::TableSetColumnIndex(0);
    ImGui::TextColored(kit::status_color(state::TaskStatus::Kind::Warn), "删除 %s?", ui.del_name.c_str());
    ImGui::SameLine();
    if (kit::tone("删除", kit::theme::kBad, ImVec2(0, 0), true)) {
      portfolios::delete_portfolio(ui.del_name);
      app::relist_portfolios(ui, ui.del_name == ui.name ? std::string{} : ui.name);
      ui.del_name.clear();
    }
    ImGui::SameLine();
    if (ImGui::SmallButton("取消"))
      ui.del_name.clear();
  } else {
    // 组合内容 = output/alpha/portfolios/<name>.json, 改了即存; 选哪个只在内存
    head_title("组合 (" + std::to_string(ui.list.size()) + ")",
               "组合 (改动即存盘; Market → NAV 画当前组合的曲线)\n• 点行 = 选为当前组合; 右键 = 改名 / 删除\n• 点表头排序");
    ImGui::BeginDisabled(ui.edit >= 0);
    if (ImGui::SmallButton("新建")) {
      ui.edit = static_cast<int>(ui.list.size());
      ui.name_buf[0] = '\0';
      ui.edit_focus = true;
    }
    ImGui::EndDisabled();
    if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled))
      kit::tip("新建空组合: 末行输入名字回车 (仅 [A-Za-z0-9_], 不与已有重名; Esc / 点开 = 弃)");
  }
  static constexpr kit::Head kRest[] = {{"池", "条目的池显示名"},
                                        {"因子", "条目数"},
                                        {"容量", "总容量 = 各条目容量 (缓冲本的日均持仓只数) 之和 (只, 不去重); + = 有条目没有统计 (失效 / 未 Run), 未计入"}};
  head_rest(kRest);

  // 组合的池显示名: 表格与排序同一份
  const int n_names = static_cast<int>(ui.list.size());
  std::vector<std::string> pools(ui.list.size());
  for (size_t i = 0; i < pools.size(); ++i)
    pools[i] = pools_cn(ui.list[i].pools);
  std::vector<int> order(ui.list.size());
  std::iota(order.begin(), order.end(), 0);
  const kit::SheetSort so = kit::sheet_sort();
  kit::sheet_order(order, so, [&](int i) -> kit::SheetKey {
    const app::PortfolioBrief &b = ui.list[static_cast<size_t>(i)];
    switch (so.col) {
    case 0:
      return b.name;
    case 1:
      return pools[static_cast<size_t>(i)];
    case 2:
      return b.n;
    default:
      return b.n ? b.cap : kit::kNoKey;
    }
  });
  if (ui.edit == n_names) // 新建行恒在末尾
    order.push_back(n_names);
  std::optional<std::string> commit; // 就地编辑回车定的名字 (表画完再落: 落了要重列目录)
  for (const int i : order) {
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::PushID(i);
    if (i == ui.edit) {
      const std::string nm = ui.name_buf;
      const int at = app::find_portfolio(ui, nm);
      const bool ok = factors::valid_factor_name(nm) && (at < 0 || at == i);
      if (ui.edit_focus) {
        ImGui::SetKeyboardFocusHere();
        ui.edit_focus = false;
      }
      if (!ok)
        ImGui::PushStyleColor(ImGuiCol_Text, kit::status_color(state::TaskStatus::Kind::Error));
      ImGui::SetNextItemWidth(-FLT_MIN);
      const bool enter = ImGui::InputTextWithHint("##pf_edit", i < n_names ? "新名" : "新组合名", ui.name_buf, sizeof(ui.name_buf),
                                                  ImGuiInputTextFlags_EnterReturnsTrue | ImGuiInputTextFlags_CharsNoBlank | ImGuiInputTextFlags_AutoSelectAll);
      if (!ok)
        ImGui::PopStyleColor();
      if (ImGui::IsItemHovered())
        kit::tip("仅 [A-Za-z0-9_], 不与已有重名; 回车定, Esc / 点开 = 弃");
      if (enter && ok)
        commit = nm;
      else if (enter) // 名字不合: 留在框里
        ui.edit_focus = true;
      else if (ImGui::IsItemDeactivated())
        ui.edit = -1;
    } else {
      const app::PortfolioBrief &b = ui.list[static_cast<size_t>(i)];
      const auto rename = [&] {
        ui.edit = i;
        std::snprintf(ui.name_buf, sizeof(ui.name_buf), "%s", b.name.c_str());
        ui.edit_focus = true;
      };
      if (ImGui::Selectable(b.name.c_str(), b.name == ui.name, ImGuiSelectableFlags_SpanAllColumns | ImGuiSelectableFlags_AllowDoubleClick)) {
        if (ImGui::IsMouseDoubleClicked(ImGuiMouseButton_Left) && ui.edit < 0)
          rename();
        else if (b.name != ui.name) {
          ui.name = b.name;
          app::load_cur(ui);
        }
      }
      if (ImGui::BeginPopupContextItem("##pf_menu")) {
        if (ImGui::MenuItem("改名", nullptr, false, ui.edit < 0))
          rename();
        if (ImGui::MenuItem("删除"))
          ui.del_name = b.name;
        ImGui::EndPopup();
      }
      if (ImGui::IsItemHovered() && !b.pools.empty()) {
        kit::Card card{.title = "池"};
        for (const std::string &p : b.pools)
          card.row(features::store::pool_def(p).name_cn, p);
        card.show();
      }
    }
    if (i < n_names) {
      const app::PortfolioBrief &b = ui.list[static_cast<size_t>(i)];
      ImGui::TableSetColumnIndex(1);
      if (b.pools.empty())
        ImGui::TextDisabled("%s", base::kNa);
      else
        ImGui::TextUnformatted(pools[static_cast<size_t>(i)].c_str());
      ImGui::TableSetColumnIndex(2);
      ImGui::Text("%zu", b.n);
      ImGui::TableSetColumnIndex(3);
      if (b.n == 0)
        ImGui::TextDisabled("%s", base::kNa);
      else
        ImGui::Text("%.0f%s", b.cap, b.lack ? "+" : "");
    }
    ImGui::PopID();
  }
  ImGui::EndTable();

  if (!commit)
    return;
  std::string want = *commit;
  if (ui.edit == n_names) {
    portfolios::save_portfolio(*commit, {});
  } else {
    const std::string old = ui.list[static_cast<size_t>(ui.edit)].name;
    if (old != ui.name) // 改的不是当前组合 → 当前不动
      want = ui.name;
    if (*commit != old) {
      [[maybe_unused]] const bool ok = portfolios::rename_portfolio(old, *commit);
      assert(ok && "重名已在输入处排除");
    }
  }
  app::relist_portfolios(ui, want);
}

// ---- 小框 2: 当前组合的条目小表; 返回本帧点选的条目 (−1 = 无) ----
int factors_box(app::PortfolioState &ui, const factors::FactorRow *view_row, const std::string &pool, factors::FactorLevelId lv, rule::HoldId hold, factors::BufAt book, const rule::Fee &fee, rule::AmountId amount) {
  // 选中跟 Factors 表高光行: 高光行变了 → 选它那个权重的条目 (已选的就是 → 不动; 不在组合里 → 不选)
  if (std::string vk = view_row ? pool + "|" + factors::factor_level(lv).name + "|" + view_row->key : std::string(); vk != ui.view_key) {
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
  if (!ImGui::BeginTable("##pf_list", 5, kTableFlags))
    return -1;
  const float em = ImGui::GetFontSize(); // 数值列定宽, 余下给名字
  ImGui::TableSetupScrollFreeze(0, 1);
  ImGui::TableSetupColumn("因子", ImGuiTableColumnFlags_WidthStretch);
  ImGui::TableSetupColumn("周期", ImGuiTableColumnFlags_WidthFixed, em * 2.25f);
  ImGui::TableSetupColumn("容量", ImGuiTableColumnFlags_WidthFixed, em * 2.25f);
  ImGui::TableSetupColumn("换手", ImGuiTableColumnFlags_WidthFixed, em * 2.25f);
  ImGui::TableSetupColumn("超额", ImGuiTableColumnFlags_WidthFixed, em * 3.0f);
  header_row();
  head_title("因子 (" + std::to_string(ui.entries.size()) + ")",
             "当前组合的条目: 中文名 (未解析 / 失效 = 文件名); 红 = 失效\n• 点条目 = Factors 表里选中该权重 (本池本层的); 右键 = 移除\n• 点表头排序");
  const bool row_ok = view_row && view_row->error.empty() && !view_row->expr.empty();
  const portfolios::PortfolioEntry add = row_ok ? portfolios::PortfolioEntry{pool, lv, view_row->file, view_row->expr, hold, book} : portfolios::PortfolioEntry{};
  const bool dup = row_ok && std::ranges::any_of(ui.entries, [&](const portfolios::PortfolioEntry &x) { return x.key() == add.key(); });
  ImGui::BeginDisabled(ui.name.empty() || !row_ok || hold <= 0 || !book.valid() || dup);
  if (ImGui::SmallButton("加入")) {
    ui.entries.push_back(add);
    app::save_cur(ui);
    ui.sel = static_cast<int>(ui.entries.size()) - 1;
  }
  ImGui::EndDisabled();
  if (ImGui::IsItemHovered(ImGuiHoveredFlags_AllowWhenDisabled)) {
    if (ui.name.empty())
      kit::tip("先在左框新建 / 选一个组合");
    else if (!row_ok)
      kit::tip("先在表格里点一行");
    else if (dup)
      kit::tip("%s (Hold %s) 已在组合里", view_row->key.c_str(), hold_name(hold).c_str());
    else if (!book.valid())
      kit::tip("%s 在 Hold %s 下没有有效的缓冲本 (日均持仓 ≥ %.0f 只), 定不了实盘的进 / 出线", view_row->key.c_str(), hold_name(hold).c_str(), factors::kBufMinHold);
    else
      kit::tip("把 %s 加进组合 (持有期 = 当前 Hold %s; 实盘进 / 出线 = 缓冲热力图最优格: 进前 %.3g%% · 出前 %.3g%%)", view_row->key.c_str(), hold_name(hold).c_str(),
               book.in() * 100, book.out() * 100);
  }
  static constexpr kit::Head kRest[] = {{"周期", "预测周期 = 加入时的持有期 (Hold)"},
                                        {"容量", "容量 = 缓冲本 (加入时的最优格) 的日均持仓只数"},
                                        {"换手", "预期年换手 (倍, 单边) = 同一缓冲本"},
                                        {"超额", "预期年化净超额 = 同一缓冲本的满仓净多头 (扣 Config 费率与成本口径段; 收益口径随因子 type: 超额 / 绝对)"}};
  head_rest(kRest);

  // 条目的名与三个数 (没统计 = 空): 表格与排序同一份
  struct Fig {
    std::string name;
    std::optional<float> cap;
    std::optional<factor::stat::Pnl> pnl;
  };
  std::vector<Fig> figs(ui.entries.size());
  for (size_t i = 0; i < ui.entries.size(); ++i) {
    const portfolios::PortfolioItem *it = app::item_of(ui, i);
    figs[i].name = app::entry_name(ui.entries[i], it ? it->name_cn : std::string());
    if (it)
      figs[i].cap = it->cap(), figs[i].pnl = it->pnl(fee, amount);
  }
  std::vector<int> order(ui.entries.size());
  std::iota(order.begin(), order.end(), 0);
  const kit::SheetSort so = kit::sheet_sort();
  kit::sheet_order(order, so, [&](int i) -> kit::SheetKey {
    const Fig &f = figs[static_cast<size_t>(i)];
    switch (so.col) {
    case 0:
      return f.name;
    case 1:
      return ui.entries[static_cast<size_t>(i)].hold;
    case 2:
      return f.cap ? *f.cap : kit::kNoKey;
    case 3:
      return f.pnl ? f.pnl->turn() : kit::kNoKey;
    default:
      return f.pnl ? f.pnl->ann() : kit::kNoKey;
    }
  });

  int picked = -1, drop = -1; // 本帧点选 / 右键移除的条目 (移除在表画完后落)
  for (const int ii : order) {
    const size_t i = static_cast<size_t>(ii);
    const portfolios::PortfolioEntry &e = ui.entries[i];
    const portfolios::PortfolioItem *it = app::item_of(ui, i);
    const Fig &f = figs[i];
    const bool bad = it && !it->missing.empty();
    const std::string &name = f.name;
    ImGui::TableNextRow();
    ImGui::TableSetColumnIndex(0);
    ImGui::PushID(ii);
    if (bad)
      ImGui::PushStyleColor(ImGuiCol_Text, kit::status_color(state::TaskStatus::Kind::Error));
    if (ImGui::Selectable(name.c_str(), ui.sel == ii, ImGuiSelectableFlags_SpanAllColumns)) {
      ui.sel = ui.sel == ii ? -1 : ii;
      picked = ui.sel;
    }
    ImGui::OpenPopupOnItemClick("##pfe_menu", ImGuiPopupFlags_MouseButtonRight);
    if (ImGui::IsItemHovered())
      kit::tip("%s\n%s  %s\n进前 %.3g%% · 出前 %.3g%%%s%s", (features::store::has_pool(e.pool) ? features::store::pool_def(e.pool).name_cn : e.pool).c_str(), name.c_str(), std::filesystem::path(e.file).stem().string().c_str(),
               e.book.in() * 100, e.book.out() * 100, bad ? "\n失效: " : "", bad ? it->missing.c_str() : "");
    ImGui::TableSetColumnIndex(1);
    ImGui::TextUnformatted(hold_name(e.hold).c_str());
    ImGui::TableSetColumnIndex(2);
    if (f.cap)
      ImGui::Text("%.0f", *f.cap);
    else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(3);
    if (f.pnl)
      ImGui::Text("%.0fx", f.pnl->turn());
    else
      ImGui::TextDisabled("%s", base::kNa);
    ImGui::TableSetColumnIndex(4);
    if (!f.pnl)
      ImGui::TextDisabled("%s", base::kNa);
    else if (bad)
      ImGui::Text("%+.1f%%", 100.0 * f.pnl->ann());
    else
      ImGui::TextColored(f.pnl->ann() >= 0 ? kit::kUp : kit::kDn, "%+.1f%%", 100.0 * f.pnl->ann());
    if (bad)
      ImGui::PopStyleColor();
    if (ImGui::BeginPopup("##pfe_menu")) {
      if (ImGui::MenuItem("移除"))
        drop = ii;
      ImGui::EndPopup();
    }
    ImGui::PopID();
  }
  ImGui::EndTable();
  if (drop >= 0) {
    ui.entries.erase(ui.entries.begin() + drop);
    app::save_cur(ui);
    ui.sel = ui.sel == drop ? -1 : ui.sel > drop ? ui.sel - 1
                                                 : ui.sel;
    picked = -1;
  }
  return picked;
}

} // namespace

float portfolio_box_w(int i) {
  assert(i == 0 || i == 1);
  return ImGui::GetFontSize() * (i == 0 ? 17.5f : 22.0f); // 两框合计 ≈ 40 字 (16px 下 630)
}

int render_portfolio_boxes(app::PortfolioState &ui, const factors::FactorRow *view_row, const std::string &pool, factors::FactorLevelId lv, rule::HoldId hold, factors::BufAt book, const rule::Fee &fee, rule::AmountId amount) {
  // 两框 = 面板 (紧凑内边距), 高 = 三行
  const float h = 3.0f * ImGui::GetFrameHeightWithSpacing() - ImGui::GetStyle().ItemSpacing.y + 2.0f * kit::kPanelPadTight.y * ImGui::GetFontSize();
  const auto box = [&](const char *id, int i) { kit::begin_panel(id, kit::Tone::Mid, ImVec2(portfolio_box_w(i), h), ImGuiWindowFlags_NoScrollbar, kit::kPanelPadTight); };
  ImGui::PushStyleVar(ImGuiStyleVar_CellPadding, kCellPad);
  box("##pf_box", 0);
  portfolio_box(ui);
  kit::end_panel();
  ImGui::SameLine();
  box("##pf_items", 1);
  const int picked = factors_box(ui, view_row, pool, lv, hold, book, fee, amount);
  kit::end_panel();
  ImGui::PopStyleVar();
  return picked;
}

} // namespace alpha::gui
